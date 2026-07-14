// Package wal implements a write-ahead log for durable storage of Raft log entries.
//
// The WAL stores log entries as binary records in segment files. Each record has
// a CRC32 checksum for corruption detection. Segment files are fixed-size and
// automatically roll over when full.
//
// WAL guarantees:
//   - All acknowledged writes are fsync'd to disk before returning
//   - Crash recovery replays all complete records, discarding partial writes
//   - CRC32 checksums detect on-disk corruption
package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
)

// RecordType identifies whether a record is complete or part of a multi-segment span.
type RecordType byte

const (
	RecordTypeFull   RecordType = 0 // Complete record within one segment
	RecordTypeFirst  RecordType = 1 // First chunk of a multi-segment record
	RecordTypeMiddle RecordType = 2 // Middle chunk of a multi-segment record
	RecordTypeLast   RecordType = 3 // Last chunk of a multi-segment record
)

// recordHeaderSize is the fixed overhead per record on disk:
// CRC32 (4 bytes) + length (4 bytes) + type (1 byte) = 9 bytes
const recordHeaderSize = 9

// Record represents a single record in the WAL.
type Record struct {
	Type    RecordType
	Payload []byte
}

// encodeRecord serializes a record into a byte slice: [CRC32][length][type][payload]
func encodeRecord(r *Record) []byte {
	payloadLen := len(r.Payload)
	buf := make([]byte, recordHeaderSize+payloadLen)

	// Write type + payload first, then compute CRC over them
	buf[8] = byte(r.Type)
	copy(buf[9:], r.Payload)

	// Length is the payload length (not including the header)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(payloadLen))

	// CRC32 covers: type byte + payload
	checksum := crc32.ChecksumIEEE(buf[8 : 9+payloadLen])
	binary.LittleEndian.PutUint32(buf[0:4], checksum)

	return buf
}

// decodeRecord reads a single record from a reader.
// Returns io.EOF if no more records are available.
// Returns ErrCorruptRecord if CRC check fails.
// Returns ErrIncompleteRecord if the record is truncated (partial write).
func decodeRecord(r io.Reader) (*Record, error) {
	header := make([]byte, recordHeaderSize)
	_, err := io.ReadFull(r, header)
	if err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, io.EOF
		}
		return nil, fmt.Errorf("reading record header: %w", err)
	}

	storedCRC := binary.LittleEndian.Uint32(header[0:4])
	payloadLen := binary.LittleEndian.Uint32(header[4:8])
	recType := RecordType(header[8])

	// Sanity check: reject absurdly large payloads (> 64MB)
	if payloadLen > 64*1024*1024 {
		return nil, ErrCorruptRecord
	}

	payload := make([]byte, payloadLen)
	_, err = io.ReadFull(r, payload)
	if err != nil {
		// Truncated payload means a partial write — discard this record
		return nil, ErrIncompleteRecord
	}

	// Verify CRC: checksum covers type byte + payload
	crcData := make([]byte, 1+payloadLen)
	crcData[0] = byte(recType)
	copy(crcData[1:], payload)
	computedCRC := crc32.ChecksumIEEE(crcData)

	if storedCRC != computedCRC {
		return nil, ErrCorruptRecord
	}

	return &Record{
		Type:    recType,
		Payload: payload,
	}, nil
}

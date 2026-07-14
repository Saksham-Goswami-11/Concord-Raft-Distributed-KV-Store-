package chaos

import (
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
)

// KVInput represents a client request to the KV store.
type KVInput struct {
	Op    string // "put" or "get"
	Key   string
	Value string // used only for "put"
}

// KVOutput represents the response from the KV store.
type KVOutput struct {
	Value string
	Found bool
	Ok    bool // whether the operation succeeded (no network error)
}

// kvModel defines a linearizability model for a key-value store mapping strings to strings.
var kvModel = porcupine.Model{
	Init: func() interface{} {
		// State is represented as a map[string]string.
		return make(map[string]string)
	},
	Step: func(state interface{}, input interface{}, output interface{}) (bool, interface{}) {
		st := state.(map[string]string)
		inp := input.(KVInput)
		out := output.(KVOutput)

		// If the operation entirely failed (e.g., timeout or network error), it might or might not have applied.
		// For strict checking, if we want to allow failure to apply, we return true with the unchanged state.
		// Wait, if it failed, it could have been applied (e.g. Put succeeded on server but response dropped).
		// Porcupine handles unknown outcomes if we don't include them in the history, but for recorded failures:
		if !out.Ok {
			// If it failed, it might have applied or not. But typically we only check successful operations
			// or we model failure differently. For our test, we'll only append successful operations to the history,
			// or operations where we aren't sure, but here we can just assume if !Ok, it's invalid unless it's a timeout.
			// To keep it simple, we'll only record operations that return successfully, or we use a separate model.
			// Actually, if a client request times out, it might have applied. In Porcupine, we can leave the Return time as 0 for incomplete ops.
			return false, state
		}

		if inp.Op == "put" {
			// Create a copy of the state
			newState := make(map[string]string)
			for k, v := range st {
				newState[k] = v
			}
			newState[inp.Key] = inp.Value
			return true, newState
		} else if inp.Op == "get" {
			val, ok := st[inp.Key]
			if out.Found == ok && out.Value == val {
				return true, state
			}
			return false, state
		}

		return false, state
	},
	Equal: func(state1, state2 interface{}) bool {
		return reflect.DeepEqual(state1, state2)
	},
}

// RunConcurrentClients spawns goroutines to execute random Put/Get operations against the cluster.
// It returns a slice of recorded porcupine.Operations.
func RunConcurrentClients(
	ctx context.Context, 
	numClients int, 
	putFunc func(ctx context.Context, k, v string) error,
	getFunc func(ctx context.Context, k string) (string, bool, error),
) []porcupine.Operation {
	
	var ops []porcupine.Operation
	var mu sync.Mutex

	var wg sync.WaitGroup
	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			reqID := 0
			keys := []string{"k1", "k2", "k3"}
			
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}

				reqID++
				key := keys[reqID%len(keys)]
				isPut := rand.Intn(2) == 0

				start := time.Now().UnixNano()
				var inp KVInput
				var out KVOutput

				if isPut {
					val := fmt.Sprintf("v-%d-%d", clientID, reqID)
					inp = KVInput{Op: "put", Key: key, Value: val}
					err := putFunc(ctx, key, val)
					if err == nil {
						out = KVOutput{Ok: true}
					}
				} else {
					inp = KVInput{Op: "get", Key: key}
					val, found, err := getFunc(ctx, key)
					if err == nil {
						out = KVOutput{Ok: true, Found: found, Value: val}
					}
				}
				end := time.Now().UnixNano()

				// Only record successful operations to strictly check linearizability of committed state
				if out.Ok {
					mu.Lock()
					ops = append(ops, porcupine.Operation{
						ClientId: clientID,
						Input:    inp,
						Call:     start,
						Output:   out,
						Return:   end,
					})
					mu.Unlock()
				}
				
				time.Sleep(10 * time.Millisecond) // small backoff
			}
		}(i)
	}

	wg.Wait()
	return ops
}

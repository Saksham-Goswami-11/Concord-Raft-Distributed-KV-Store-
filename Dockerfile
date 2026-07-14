FROM golang:alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN go build -o concord ./cmd/concord/main.go

FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/concord .

EXPOSE 50051

ENTRYPOINT ["./concord"]

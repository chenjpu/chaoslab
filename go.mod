module github.com/chenjpu/chaoslab

go 1.27.0

require (
	connectrpc.com/connect/v2 v2.2.0
	github.com/chenjpu/connectnats v0.0.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/klauspost/compress v1.21.0 // indirect
	github.com/nats-io/nats.go v1.56.0 // indirect
	github.com/nats-io/nkeys v0.5.1 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	golang.org/x/crypto v0.61.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
)

replace github.com/chenjpu/connectnats => ../connectnats-go

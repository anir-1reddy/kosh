.PHONY: test proto lint

test:
	go test ./... -race

proto:
	protoc --go_out=. --go_opt=module=github.com/anirvan/kosh --go-grpc_out=. --go-grpc_opt=module=github.com/anirvan/kosh proto/shard/v1/shard.proto

lint:
	golangci-lint run ./...

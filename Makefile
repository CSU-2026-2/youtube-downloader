SERVICES := gateway jobs downloader
PROTO    := api/proto/jobs/v1/jobs.proto

.PHONY: proto test vet build images up down

## proto: перегенерировать gRPC-код (нужны protoc, protoc-gen-go, protoc-gen-go-grpc)
proto:
	protoc -I api/proto \
		--go_out=gen --go_opt=paths=source_relative \
		--go-grpc_out=gen --go-grpc_opt=paths=source_relative \
		$(PROTO)

test:
	go test -race -count=1 ./...

vet:
	go vet ./...

build:
	@for s in $(SERVICES); do \
		if [ -d cmd/$$s ]; then go build -o bin/$$s ./cmd/$$s || exit 1; fi; \
	done

## up/down: локальная инфраструктура (Kafka, S3 на SeaweedFS) в Docker
up:
	docker compose -f deploy/local/docker-compose.yml up -d

down:
	docker compose -f deploy/local/docker-compose.yml down -v

## images: собрать Docker-образы всех сервисов локально
images:
	@for s in $(SERVICES); do docker build --target $$s -t ytmp3-$$s:local . || exit 1; done

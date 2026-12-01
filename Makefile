build:
	go build -o bin/prensio ./cmd/prensio/main.go

run:
	go run ./cmd/prensio/main.go $(args)

devenv:
	docker compose -f ./docker-compose-devenv.yaml down
	docker compose -f ./docker-compose-devenv.yaml up -d
	docker compose -f ./docker-compose-devenv.yaml ps

rundev:
	go run ./cmd/prensio/main.go run -c sample_configs/prensio_dev_default.toml

# Pure-Go unit tests. No Docker or external services required.
test:
	go test -race -count=1 ./...

# End-to-end suite. Requires Docker (testcontainers brings up MySQL and a
# Kafka cluster); the suite files are gated behind the `integration` tag.
test-integration:
	~/go/bin/ginkgo --fail-fast -vv -tags=integration run pipeline

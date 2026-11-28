SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: help verify build up down logs smoke clean

help:
	@echo "Targets:"
	@echo "  verify  Run the full verification pipeline (tests, coverage, static analysis, Javadoc)"
	@echo "  build   Build the container image"
	@echo "  up      Start the local Kafka, app and Prometheus stack"
	@echo "  smoke   Run the end-to-end smoke test against the running stack"
	@echo "  logs    Follow container logs"
	@echo "  down    Stop the stack and remove its containers"
	@echo "  clean   Remove Maven build output"

verify:
	./mvnw clean verify

build:
	docker build -t camel-kafka-publisher:local .

up:
	docker compose up -d --build

smoke:
	./scripts/smoke-test.sh

logs:
	docker compose logs -f --tail=100

down:
	docker compose down --remove-orphans

clean:
	./mvnw clean

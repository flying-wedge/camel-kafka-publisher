SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: help verify verify-java21 verify-java27 build up down logs smoke clean security-scan lint browser

help:
	@echo "Targets:"
	@echo "  verify        Run the full verification pipeline (tests, coverage, static analysis, Javadoc)"
	@echo "  verify-java21 Run verify with the Java 21 toolchain"
	@echo "  verify-java27 Run verify with the Java 27 toolchain"
	@echo "  build         Build the container image"
	@echo "  up            Start the local Kafka, app and Prometheus stack"
	@echo "  smoke         Run the end-to-end smoke test against the running stack"
	@echo "  logs          Follow container logs"
	@echo "  down          Stop the stack and remove containers, networks and volumes"
	@echo "  security-scan Run OWASP Dependency-Check (HIGH/CRITICAL gate)"
	@echo "  lint          Run shellcheck, hadolint, kubeconform and kube-linter"
	@echo "  browser       Run the opt-in Playwright dashboard test"
	@echo "  clean         Remove Maven build output"

verify:
	./mvnw clean verify

verify-java21:
	JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home ./mvnw clean verify

verify-java27:
	JAVA_HOME=/opt/homebrew/Cellar/openjdk/27.0.1.0.3/libexec/openjdk.jdk/Contents/Home ./mvnw clean verify

build:
	docker build -t camel-kafka-publisher:local .

up:
	docker compose up -d --build

smoke:
	./scripts/smoke-test.sh

logs:
	docker compose logs -f --tail=100

down:
	docker compose down -v --remove-orphans

security-scan:
	./mvnw -Psecurity-scan verify -DskipTests

lint:
	./scripts/lint-infra.sh

browser:
	./mvnw -q exec:java -Dexec.mainClass=com.microsoft.playwright.CLI -Dexec.args="install chromium"
	./mvnw -DexcludedGroups= -Dgroups=browser -Dtest=DashboardBrowserTest test

clean:
	./mvnw clean

SHELL := /bin/bash
.DEFAULT_GOAL := help

BROWSER ?= chromium
BROWSER_TESTS = $(if $(filter firefox,$(BROWSER)),DashboardBrowserTest,*BrowserTest)

.PHONY: help verify verify-java21 verify-java27 build up down logs smoke chaos clean security-scan lint release-check browser browser-engine browser-all browser-test mutation load

help:
	@echo "Targets:"
	@echo "  verify        Run the full verification pipeline (tests, coverage, static analysis, Javadoc)"
	@echo "  verify-java21 Run verify with a Java 21 JDK from JAVA_HOME"
	@echo "  verify-java27 Run verify with a Java 27 JDK from JAVA_HOME"
	@echo "  build         Build the container image"
	@echo "  up            Start the local Kafka, app and Prometheus stack"
	@echo "  smoke         Run the end-to-end smoke test against the running stack"
	@echo "  chaos         Stop Kafka and verify fail-fast publishing and recovery"
	@echo "  logs          Follow container logs"
	@echo "  down          Stop the stack and remove containers, networks and volumes"
	@echo "  security-scan Run OWASP Dependency-Check (CVSS >= 7 gate)"
	@echo "  lint          Run shellcheck, hadolint, kubeconform, kube-linter and placeholder checks"
	@echo "  release-check Verify release prerequisites (vulnerability reporting and ingress host)"
	@echo "  browser       Run the opt-in Playwright dashboard test (chromium)"
	@echo "  browser-engine Run browser tests with BROWSER=chromium|firefox|webkit"
	@echo "  browser-all   Install chromium/firefox/webkit and run tests on each"
	@echo "  mutation      Run opt-in PIT mutation testing for security/config code"
	@echo "  load          Run the optional k6 publish load test (requires k6)"
	@echo "  clean         Remove Maven build output"

# JAVA_HOME is inherited from the environment. On macOS you can set it with
# `export JAVA_HOME=$(/usr/libexec/java_home -v 21)`; elsewhere point it at the
# JDK installation directly. The version checks below prevent a silent build
# with the wrong toolchain.
verify:
	./mvnw clean verify

verify-java21:
	@test -n "$(JAVA_HOME)" || { echo "Set JAVA_HOME to a Java 21 JDK" >&2; exit 1; }
	@"$(JAVA_HOME)/bin/java" -version 2>&1 | grep -q 'version "21' || { echo "JAVA_HOME is not Java 21: $(JAVA_HOME)" >&2; exit 1; }
	./mvnw clean verify

verify-java27:
	@test -n "$(JAVA_HOME)" || { echo "Set JAVA_HOME to a Java 27 JDK" >&2; exit 1; }
	@"$(JAVA_HOME)/bin/java" -version 2>&1 | grep -q 'version "27' || { echo "JAVA_HOME is not Java 27: $(JAVA_HOME)" >&2; exit 1; }
	./mvnw clean verify

build:
	docker build -t camel-kafka-publisher:local .

up:
	docker compose up -d --build

smoke:
	./scripts/smoke-test.sh

chaos:
	./scripts/chaos-broker-outage.sh

logs:
	docker compose logs -f --tail=100

down:
	docker compose down -v --remove-orphans

security-scan:
	./mvnw -B -ntp -Psecurity-scan org.owasp:dependency-check-maven:check

lint:
	./scripts/lint-infra.sh

release-check:
	./scripts/lint-infra.sh --release-check

browser:
	./mvnw -q exec:java -Dexec.classpathScope=test -Dexec.mainClass=com.microsoft.playwright.CLI -Dexec.args="install chromium"
	./mvnw -DexcludedGroups= -Dgroups=browser -Dtest='*BrowserTest' -Dbrowser=chromium test

browser-engine:
	@case "$(BROWSER)" in \
		chromium|firefox|webkit) ;; \
		*) echo "Unsupported BROWSER=$(BROWSER); use chromium, firefox or webkit" >&2; exit 1 ;; \
	esac
	./mvnw -q exec:java -Dexec.classpathScope=test -Dexec.mainClass=com.microsoft.playwright.CLI -Dexec.args="install $(BROWSER)"
	$(MAKE) browser-test BROWSER=$(BROWSER)

browser-all:
	./mvnw -q exec:java -Dexec.classpathScope=test -Dexec.mainClass=com.microsoft.playwright.CLI -Dexec.args="install chromium firefox webkit"
	$(MAKE) browser-test BROWSER=chromium
	$(MAKE) browser-test BROWSER=webkit
	$(MAKE) browser-test BROWSER=firefox

browser-test:
	./mvnw -DexcludedGroups= -Dgroups=browser -Dtest='$(BROWSER_TESTS)' -Dbrowser=$(BROWSER) test

mutation:
	./mvnw -B -ntp -Pmutation-testing test-compile org.pitest:pitest-maven:mutationCoverage

load:
	k6 run -e BASE_URL=$${BASE_URL:-http://localhost:8080} scripts/load-test.js

clean:
	./mvnw clean

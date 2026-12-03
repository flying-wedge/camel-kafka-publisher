# Contributing

## Prerequisites

- Java 21 (CI-verified; Java 27 is a manual compatibility check)
- Docker (Testcontainers, Compose smoke test)
- GNU Make

## Workflow

1. Create a branch from the default branch.
2. Make a focused change with tests. Security and reliability behaviour needs a
   negative test as well as a happy-path test.
3. Run the full gate:

   ```bash
   ./mvnw clean verify
   ```

4. For infrastructure changes also run:

   ```bash
   ./scripts/lint-infra.sh
   ```

5. For the browser dashboard:

   ```bash
   ./mvnw -q exec:java -Dexec.mainClass=com.microsoft.playwright.CLI \
     -Dexec.args="install chromium"
   ./mvnw -DexcludedGroups= -Dgroups=browser -Dtest='*BrowserTest' test
   ```

6. Run the Compose smoke test when the image or runtime configuration changes:

   ```bash
   make up
   make smoke
   make down
   ```

## Code style

- Public types and methods require Javadoc; the build fails on warnings.
- No `System.out`/`printStackTrace`; use SLF4J and include the correlation ID.
- Do not disable a quality gate for a single change. Exclusions must name a
  specific class or method and carry a rationale.
- Never commit `.env`, secrets or generated reports.

## Commit messages

Use the imperative mood and reference the finding or issue, for example
`Harden correlation id validation (S1)`.

# Contributing

Thank you for your interest in contributing to **spring-boot-outbox-starter**.

## Before you start

* Read the [README](README.md) and the specification in [`docs/`](docs/).
* Check [open issues](https://github.com/KHolodilin/spring-boot-outbox-starter/issues) to avoid duplicate work.
* For large changes, open an issue first to discuss the approach.

## Development setup

### Prerequisites

* Java 21+
* Maven 3.9+
* Docker (Testcontainers starts PostgreSQL for integration tests; starter smoke tests also start Redis, and the Kafka demo starts Kafka)

The Maven Enforcer plugin requires Java 21 or newer and Maven 3.9 or newer.

### Build and test

```bash
# Full build with unit tests, integration tests, and quality checks
mvn clean verify

# Extra Spring Boot 3 compatibility checks (CI also runs these)
mvn verify -pl outbox-spring-boot-starter-boot3 -am -P boot3-34
mvn verify -pl outbox-spring-boot-starter-boot3 -am -P boot3-latest

# Fix Palantir Java Format violations
mvn spotless:apply
```

`mvn clean verify` runs integration tests that need a Docker daemon. It also
enforces Spotless, Maven Enforcer, Javadoc, Checkstyle, PMD, CPD, and a minimum
of 95% line coverage on each library module. Demo modules skip JaCoCo.
HTML coverage reports are written to `<module>/target/site/jacoco/index.html`.

Mutation testing is optional and is documented in the
[README](README.md#mutation-testing-optional). PIT is independent of pull
request checks, JaCoCo, and releases.

### Demo applications

The demo apps use Spring Boot 4.x. Their default configuration expects
PostgreSQL at `jdbc:postgresql://localhost:5432/outbox` with user `outbox`.
There is no Compose file in this repository; start the services the demo needs
before running it.

```bash
# Build reactor dependencies, then start a demo
mvn -pl outbox-demo-kafka,outbox-demo-rest -am package -DskipTests

# Single-channel Kafka demo (HTTP port 8080). Needs PostgreSQL and Kafka.
mvn -pl outbox-demo-kafka spring-boot:run

# Dual-channel demo: payments stub sink and webhooks REST sink (HTTP port 8081).
# Needs PostgreSQL and a webhook receiver at http://localhost:8089/hooks/payments.
mvn -pl outbox-demo-rest spring-boot:run
```

`outbox-demo-kafka` publishes to Kafka topic `payments.events`. `outbox-demo-rest`
posts webhooks to `http://localhost:8089/hooks/payments`. Integration tests for
the demos start the required services with Testcontainers.

## Continuous integration and Codecov

Every push to `main` and every pull request runs [GitHub Actions CI](.github/workflows/ci.yml):

1. JDK 21 (Temurin) and a Maven cache
2. Spotless, then module builds with `mvn -B -ntp install` (or `verify` for the Boot 3 profiles)
3. Upload of library JaCoCo XML reports to [Codecov](https://codecov.io/gh/KHolodilin/spring-boot-outbox-starter)

Pushing a tag `v*` (for example `v0.2.6`) runs [Release](.github/workflows/release.yml): Maven Central publication and a GitHub Release.

## Project structure

| Module | Purpose |
|--------|---------|
| `outbox-core` | Model, SPI (`OutboxService` / `OutboxSink` / `OutboxJson`), fluent API, workers |
| `outbox-persistence-jdbc` | JDBC `OutboxStore`, partitioned DDL, schema create/validate |
| `outbox-queue-memory` | In-process dispatch queue (default) |
| `outbox-queue-redis` | Shared Redis wake-up queue |
| `outbox-spring-boot-starter` | Boot 4.x auto-configuration, Jackson 3, Micrometer, health |
| `outbox-spring-boot-starter-boot3` | Boot 3.2+ auto-configuration, Jackson 2 |
| `outbox-demo-kafka` | Single-channel demo that publishes to Kafka (Boot 4) |
| `outbox-demo-rest` | Dual-channel demo (`payments` + `webhooks`) (Boot 4) |

Package base: `com.kholodilin.outbox`.

## Coding guidelines

* Match existing code style and naming conventions.
* Keep changes focused — one logical change per pull request.
* Prefer clear, self-explanatory code over excessive comments.
* Add or update tests when behavior changes.
* Run `mvn spotless:apply` before submitting Java changes.
* Keep public SPI compatible across both starters unless the change is an intentional break documented in the README.

## Pull requests

1. Fork the repository and create a branch from `main`.
2. Make your changes with clear commit messages.
3. Ensure `mvn clean verify` passes (or explain why tests were skipped).
4. Open a pull request using the [PR template](.github/pull_request_template.md).
5. Link related issues (e.g. `Fixes #123`).

## Reporting bugs

Open a [GitHub issue](https://github.com/KHolodilin/spring-boot-outbox-starter/issues/new/choose). Prefer the Bug report form when it is offered, and include:

* Steps to reproduce
* Expected vs actual behavior
* Outbox artifact and version or commit SHA
* Spring Boot, Java, and PostgreSQL versions, plus Redis or Kafka if relevant
* Relevant logs or stack traces with secrets removed

## Feature requests

Open a [GitHub issue](https://github.com/KHolodilin/spring-boot-outbox-starter/issues/new/choose). Prefer the Feature request form when it is offered.
Describe the problem, the behavior you want, and the affected modules.

## Security issues

Do **not** open public issues for security vulnerabilities. See [SECURITY.md](SECURITY.md).

## Code of conduct

This project follows the [Contributor Covenant](CODE_OF_CONDUCT.md). Please be respectful and constructive.

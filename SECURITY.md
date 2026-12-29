# Security Policy

## Supported Versions

Security fixes are prepared for the latest published release.

| Version | Supported |
| ------- | --------- |
| latest published release | :white_check_mark: |
| older tags / forks | :x: |

The current published release is listed on
[GitHub Releases](https://github.com/KHolodilin/spring-boot-outbox-starter/releases)
and on Maven Central
([Boot 4](https://central.sonatype.com/artifact/com.kholodilin/spring-boot-outbox-starter),
[Boot 3](https://central.sonatype.com/artifact/com.kholodilin/spring-boot-outbox-starter-boot3)).

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues.**

Report the issue privately by email to
[kholodilin.valerii@gmail.com](mailto:kholodilin.valerii@gmail.com).
That address is the maintainer contact published in this repository's `pom.xml`.

If you cannot use email, open a public issue that only asks for a private
security contact channel. Do not include vulnerability details in that issue.

### What to include

* Description of the vulnerability and potential impact
* Steps to reproduce (proof of concept if possible)
* Affected artifact (`outbox-core`, `outbox-persistence-jdbc`, `outbox-queue-memory`, `outbox-queue-redis`, `spring-boot-outbox-starter`, `spring-boot-outbox-starter-boot3`)
* Your environment (Java version, Spring Boot version, PostgreSQL version, Redis if used)

### What to expect

The maintainer will review the report, confirm whether the issue is in scope,
and coordinate disclosure before any public advisory or release notes.

## Scope

In scope:

* Injection, deserialization, or similar flaws in library code
* Incorrect isolation between outbox channels that can leak or mix event data
* Default configuration documented by this project that leaves stored payloads or credentials exposed
* Dependency vulnerabilities introduced by this project's published artifacts

Out of scope:

* Denial-of-service against a local demo without a realistic production impact
* Issues in third-party services (PostgreSQL, Kafka, Redis, Docker) unless introduced by this project's configuration
* Social engineering or physical attacks
* Applications that embed the starter but supply their own `OutboxSink`, schema, or credentials handling

## Secure development

Contributors should:

* Never commit secrets, credentials, or production connection strings
* Run `mvn clean verify` before submitting changes
* Follow [CONTRIBUTING.md](CONTRIBUTING.md) for dependency and configuration updates

Thank you for helping keep this project secure.

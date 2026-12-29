# Spring Boot Outbox Starter

[![codecov](https://codecov.io/gh/KHolodilin/spring-boot-outbox-starter/branch/main/graph/badge.svg)](https://codecov.io/gh/KHolodilin/spring-boot-outbox-starter) [![Java](https://img.shields.io/badge/Java-21-orange.svg)](https://openjdk.org/projects/jdk/21/) [![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.1-brightgreen.svg)](https://spring.io/projects/spring-boot) [![Spring Boot 3](https://img.shields.io/badge/Spring%20Boot-3.2%2B-brightgreen.svg)](https://spring.io/projects/spring-boot) [![Maven Central](https://img.shields.io/maven-central/v/com.kholodilin/spring-boot-outbox-starter.svg?label=boot4)](https://central.sonatype.com/artifact/com.kholodilin/spring-boot-outbox-starter) [![Scarf: Users boot4](https://img.shields.io/static/v1?label=Scarf%3A%20Users%20boot4&message=25%2Fmonth&style=flat&color=0572F1&labelColor=374151)](https://scarf.sh) [![Maven Central Boot 3](https://img.shields.io/maven-central/v/com.kholodilin/spring-boot-outbox-starter-boot3.svg?label=boot3)](https://central.sonatype.com/artifact/com.kholodilin/spring-boot-outbox-starter-boot3) [![Scarf: Users boot3](https://img.shields.io/static/v1?label=Scarf%3A%20Users%20boot3&message=14%2Fmonth&style=flat&color=0572F1&labelColor=374151)](https://scarf.sh)

Transactional Outbox for Java 21 with **multi-channel** pipelines, PostgreSQL as source of truth, and memory or Redis wake-up queues. One SPI, two Spring Boot wrappers — pick **one** starter.

| artifactId | Boot | JSON |
|---|---|---|
| `outbox-core`, `outbox-persistence-jdbc`, queues | — | no Jackson |
| `spring-boot-outbox-starter` | 4.1.x | Jackson 3 |
| `spring-boot-outbox-starter-boot3` | 3.2.x (min) | Jackson 2 |

## Modules

| Module | Description |
|--------|-------------|
| `outbox-core` | Model, SPI (`OutboxService` / `OutboxSink` / `OutboxJson`), fluent API, workers |
| `outbox-persistence-jdbc` | JDBC `OutboxStore`, partitioned DDL, schema create/validate |
| `outbox-queue-memory` | In-process dispatch queue (default) |
| `outbox-queue-redis` | Shared Redis wake-up queue (fail-open) |
| `spring-boot-outbox-starter` | Boot 4.x auto-configuration, Jackson 3, Micrometer, health |
| `spring-boot-outbox-starter-boot3` | Boot 3.2+ auto-configuration, Jackson 2 (same properties / channels / `schema.mode`) |
| `outbox-demo-kafka` | Single-channel demo → Kafka (Boot 4) |
| `outbox-demo-rest` | Dual-channel demo (`payments` + `webhooks`) (Boot 4) |

Boot 3.2+ has no demo module. Smoke ITs in **both** starters cover no cache, Redis cache, Caffeine cache, and Caffeine+Redis.

## Architecture

```mermaid
flowchart LR
    subgraph ms [Microservice]
      TX["@Transactional service"]
      OS[OutboxService]
      subgraph chOrders [channel orders]
        S1[OutboxStore]
        Q1[DispatchQueue]
        W1[PublisherWorker]
        R1[RecoveryWorker]
        K[OutboxSink]
      end
    end
    PG[(PostgreSQL)]
    TX --> OS --> S1 --> PG
    S1 --> Q1 --> W1 --> K
    R1 --> S1
    R1 --> Q1
```

Each **channel** is an isolated pipeline: `table → queue → publisher worker → OutboxSink`.  
If `outbox.channels` is empty, an implicit channel `default` (table `outbox_events`) is used.

## Quick start

**Spring Boot 4.x**

```xml
<dependency>
  <groupId>com.kholodilin</groupId>
  <artifactId>spring-boot-outbox-starter</artifactId>
  <version>0.2.4</version>
</dependency>
```

**Spring Boot 3.2+** (do not add both starters)

```xml
<dependency>
  <groupId>com.kholodilin</groupId>
  <artifactId>spring-boot-outbox-starter-boot3</artifactId>
  <version>0.2.4</version>
</dependency>
```

```java
@Component
public class KafkaOrdersSink implements OutboxSink {
    @Override
    public OutboxPublishResult publish(List<OutboxRecord> batch) {
        // deliver batch; do not update outbox tables
        return new OutboxPublishResult.AllSucceeded();
    }
}
```

```java
@Transactional
public void createOrder(Order order) {
    // business writes...
    outboxService
            .eventType("ORDER_CREATED")
            .aggregateId(String.valueOf(order.id()))
            .partitionKey(order.customerId())
            .payload(order)
            .append();
}
```

## Fluent API (multi-channel)

```java
outboxService
    .channel("orders")
    .eventType("ORDER_CREATED")
    .aggregateId(String.valueOf(orderId))
    .partitionKey(customerId)
    .payload(payload)
    .append();

outboxService
    .channel("notifications")
    .eventType("ORDER_EMAIL_REQUESTED")
    .aggregateId(String.valueOf(orderId))
    .partitionKey(customerId)
    .payload(emailPayload)
    .append();
```

Bind sinks with `@OutboxChannelSink("orders")`. A single unqualified `OutboxSink` bean maps to channel `default`.

## Configuration

```yaml
outbox:
  enabled: true
  instance-id: ${HOSTNAME:local}
  defaults:
    persistence:
      schema:
        # create  — run DDL at startup (dev/demo)
        # validate — fail fast if the table is missing/incompatible (production)
        # none — do nothing; you own migrations
        mode: create
    queue:
      # memory — in-process queue (default; one JVM only)
      # redis  — shared wake-up queue (requires StringRedisTemplate)
      # auto   — redis if StringRedisTemplate is present, otherwise memory
      type: memory
      capacity: 10000
      batch-size: 250
      batch-wait: 50ms
      usage-threshold: 0.8
      redis:
        key-prefix: "outbox:"   # used when type is redis (or auto→redis)
    publisher:
      enabled: true
      lease-duration: 30s
      max-retries: 5
    recovery:
      enabled: true
      interval: 10s
      batch-size: 500
  channels:
    orders:
      persistence:
        table-name: outbox_events_orders
    notifications:
      persistence:
        table-name: outbox_events_notifications
      queue:
        type: redis
```

### Queue type: `auto`

When `outbox.*.queue.type` is `auto`, the starter picks the implementation at startup:

| Condition | Resolved type |
|-----------|----------------|
| `StringRedisTemplate` bean is in the context | `redis` |
| otherwise | `memory` |

Use `auto` when the same app sometimes runs with Redis and sometimes without. Prefer an explicit `memory` or `redis` in production so misconfiguration fails loudly (`redis` without `StringRedisTemplate` → startup failure).

## Schema

Table-per-channel, partitioned by `status` (ACTIVE `< 100`, ARCHIVE `≥ 100`). Canonical DDL: `outbox-persistence-jdbc` resource `outbox-schema.sql`.

## Metrics & health

Event-level metrics carry tags `channel` and `eventType`:

- `outbox_enqueue_total`, `outbox_dequeue_total`
- `outbox_publish_total{result}`, `outbox_publish_seconds`
- `outbox_recovery_total`
- gauges `outbox_queue_size{channel}`, `outbox_queue_pressure{channel}`

Health indicator name: `outbox` (per-channel pressure / publisher enabled). Boot 4 uses `spring-boot-health`; Boot 3.2+ uses Actuator `HealthIndicator`.

## Requirements

- Java 21+
- Spring Boot **4.x** (`spring-boot-outbox-starter`, Jackson 3) **or** Spring Boot **3.2+** (`spring-boot-outbox-starter-boot3`, Jackson 2)
- PostgreSQL 13+
- An application-provided `OutboxSink` bean (per channel when `publisher.enabled=true`)

Raising the Boot 3 minimum later (3.2 → 3.4) keeps the same `spring-boot-outbox-starter-boot3` artifactId; only the library version and this README change.

## Compatibility (0.2.0)

Public SPI is unchanged: `OutboxService` / `OutboxAppend` / `OutboxSink`, `payload(String)`, table layout.

Breaking for anyone constructing internals with Jackson 3 `JsonMapper`: `DefaultOutboxService` and `JdbcOutboxStore` now take `OutboxJson`. Starter auto-config wires Jackson 3 or Jackson 2. Provide your own `OutboxJson` bean to override (`@ConditionalOnMissingBean`).

## Demo apps

Boot **4.x** only (`spring-boot-outbox-starter`):

- **outbox-demo-kafka** — default channel → Kafka topic `payments.events`
- **outbox-demo-rest** — `payments` (stub sink) + `webhooks` (REST) isolation

Boot **3.2+** (`spring-boot-outbox-starter-boot3`): no demo module — use the starter smoke ITs instead.

## Relationship to idempotency-starter

Outbox does **not** include HTTP idempotency. Compose with [`spring-boot-idempotency-starter`](https://github.com/KHolodilin/spring-boot-idempotency-starter) inside the same `@Transactional` boundary when needed.

## Build

```bash
mvn clean verify     # integration tests require a running Docker daemon (Testcontainers)
# extra Boot 3 compatibility (CI also runs these):
mvn verify -pl outbox-spring-boot-starter-boot3 -am -P boot3-34
mvn verify -pl outbox-spring-boot-starter-boot3 -am -P boot3-latest
```

The build enforces code format (Spotless / Palantir Java Format — run `mvn spotless:apply`
to fix), environment constraints (Maven Enforcer), javadoc validity, structural Checkstyle,
PMD, CPD, and a minimum of 95% line coverage per library module (JaCoCo; the HTML report
lands in `<module>/target/site/jacoco/index.html`). `mvn verify` runs Checkstyle, PMD and
CPD on every module, including tests and the demo apps.

### Mutation testing (optional)

**Actions → [PIT - 1. Run mutation tests](https://github.com/KHolodilin/spring-boot-outbox-starter/actions/workflows/nightly-pit.yml) → Run workflow**
uses GitHub's branch selector. Leave all
six library checkboxes selected (the default) or choose a subset. At least one
module is required. The integer `threshold` (0–100, default 80) applies only to
that run. `0` still requires a complete report for every selected module.
The nightly schedule runs all six on `main` at 03:17 Europe/Moscow with 80%.
Both modes only produce reports. PIT is independent of PR checks, JaCoCo and releases.

From a clean checkout, with Java 21, Maven 3.9+ and Python 3.10+:

```bash
# One library, from the repository root
module=outbox-persistence-jdbc
mvn -B -ntp -pl "$module" -am clean install -DskipTests -DskipITs -Djacoco.skip=true
mvn -B -ntp -Ppitest -pl "$module" -Djacoco.skip=true -DfailIfNoTests=true \
  test org.pitest:pitest-maven:mutationCoverage

# All six libraries, sequentially; prints the temporary report directory
python3 .github/scripts/pit.py local       # 80%
python3 .github/scripts/pit.py local 0     # report only; technical errors still fail
python3 -B -m unittest discover -s .github/scripts
# Optional: replay all six local reports and the memory subset against a fake GitHub API
PIT_LOCAL_RESULTS=/path/to/pit-directory python3 -B -m unittest discover -s .github/scripts
```

Preparation compiles the core test JAR needed by JDBC; Failsafe 3.7 requires
`-DskipITs` separately. Only the second command mutates code, without `-am`.
PIT runs `*Test` unit tests only, without Docker, the demos or Boot 3 compatibility
profiles. Single-module reports are in `<module>/target/pit-reports/`.

The Actions summary shows the event, branch, SHA, run ID, attempt, threshold,
selection (N/6), module timings and source links for `SURVIVED` and `NO_COVERAGE`.
Download each module's XML, HTML and logs and the combined `summary.md` and
`report.json` from the run's artifacts (14 days). If the Actions step summary
exceeds 1 MiB, the preview stops between candidates. The `pit-summary-<ID>-<attempt>`
artifact retains the full Markdown report. The gate uses **total detected /
total mutations** across the selected modules only, including uncovered mutations
in the denominator, without rounding. A timed-out mutant counts as detected.
Missing or invalid reports and failed module jobs are technical failures: re-run
**all jobs** together. A low score fails the gate after the complete report is saved.

PIT 1.31.1 writes `partial="true"` even on a full run: its XML factory passes
the line coverage display flag to the listener. Reports are kept unmodified.
For this version the checker verifies normal execution, the local test classes
and counts against PIT discovery, successful completion and agreement between
the XML and PIT's final totals and per-status counts. Recheck this behavior
when upgrading PIT.

Each numbered candidate includes an English test issue draft, for example:

- `Transactional Outbox Pattern (Spring Boot Starter) - [Test]: Check the boundary in OutboxHealthIndicator.health()`\
  Suggested labels: `enhancement`, `java`, `spring-boot`, `help wanted`, `up-for-grabs`

The report and the publisher share a [Markdown template for `[Test]` issues](.github/scripts/pit-test-issue.md).
`SURVIVED` means the tests reached the code but did not detect PIT's change.
`NO_COVERAGE` means no unit test in that run reached the linked code. Neither
result alone proves a production bug. Each draft suggests what to assert, lists
acceptance criteria and includes commands for the affected module. Run them
from the repository root in order: the first runs unit tests and installs
dependencies, and the second runs PIT only for that module.

#### Publish reviewed PIT findings

1. Review the draft, source lines and related issues. IDs such as `PIT-01` are
   local to this report. Check for equivalent behavior across the two starters.
2. Each candidate in the Actions summary and archived Markdown links to
   **[PIT - 2. Create issues](https://github.com/KHolodilin/spring-boot-outbox-starter/actions/workflows/create-pit-issues.yml)**.
   Choose **Run workflow** on **main**, even if PIT ran on a feature branch.
   Expand **Branch**, **run_id** and **findings**, then copy the separate
   `run_id` (`ID/attempt`, e.g. `123456789/2`) and `findings` values from the
   candidate. A bare run ID means attempt 1; stale attempts are rejected.
3. To select multiple reviewed findings from the same report, enter their IDs
   together in `findings`, for example `PIT-01, PIT-03`. Spaces around IDs
   and repetitions are ignored. Empty, malformed or unknown IDs reject the whole
   selection before any write. There is no “all” option.

Alternatively, expand **Windows cmd.exe** under a candidate and copy the one-line
GitHub CLI command. **Running it starts issue creation immediately**, without
opening the form. For multiple IDs, replace the last argument with
`"findings=PIT-01, PIT-03"`. The same workflow checks apply.

The end of the report lists one Windows `cmd.exe` command per module with every
finding ID from that module. The module name is printed under the command.
**Running that command starts issue creation immediately** for the whole module.

Only this manual workflow can write issues. It checks the saved artifact, run,
attempt, matrix and score without re-running PIT. A failure solely at the score
gate is eligible. Trusted `main` code rebuilds drafts from validated data using
the current template, including for complete reports saved before the template
was introduced. The workflow fields and CLI shortcut stay in the report only.
New issues for every module get `enhancement`, `java`, `spring-boot`, `help wanted`
and `up-for-grabs`, even when an older report suggests fewer labels. Existing
issues are not relabeled. Assess `size/S` and `good first issue` manually.

The workflow links new and existing issues, including closed ones. It matches
a hidden marker based on module, class, method signature, mutator, description
and status, independent of line numbers, run and finding ID. Keep the marker
when editing. GitHub creates issues one at a time: if an API error interrupts
publication, retry the same selection to skip issues already created.

## Releasing

Push a tag — CI publishes signed artifacts to Maven Central and creates a GitHub Release:

```bash
git tag v0.2.4
git push origin v0.2.4
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

See also [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md), [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), and the [pull request template](.github/pull_request_template.md).

# CDC Recovery Lab

A Scala data-replication worker that survives a failure between applying a change and acknowledging its Kafka offset. Projection updates, poison-record quarantine, and the durable checkpoint commit in one JDBC transaction. A restart seeks to that checkpoint and safely skips replayed offsets.

**Portfolio focus:** CDC recovery, Scala asynchronous streams, Kafka offsets, JDBC consistency, and production troubleshooting.

## Run the recovery demonstration

Requires JDK 21+ and sbt. Docker is optional.

```sh
./scripts/sbtw test demo
```

The demo creates a separate persistent H2 database under `.data/`, injects a failure before commit, closes the sink after a successful commit without a source acknowledgement, and reopens it. Expected evidence:

```text
outcomes: duplicate, duplicate, applied, quarantined, applied, applied
projection: customer-a, tier=gold
checkpoint: customers / partition 0 / nextOffset=6
quarantine: offset 3, missing primary key
```

The JSON report includes the final database state and is saved beside the demo database. See [the recorded example](docs/recovery-example.json).

## How it works

```mermaid
flowchart LR
    S[Debezium snapshot and WAL changes] --> K[Kafka partition]
    K --> W[Ordered worker]
    W --> T[JDBC transaction]
    T --> P[Projection or quarantine]
    T --> C[Durable next offset]
    T --> A[Commit Kafka acknowledgement]
    C --> R[Restart seeks durable offset]
    R --> K
```

File mode uses Pekko Streams, 1 MiB framed JSONL records, `mapAsync(1)`, and a count accumulator. It keeps processing memory bounded independently of file length. Kafka mode polls batches of at most 100 and processes records sequentially; it does not wrap `KafkaConsumer` in an asynchronous stream because that API is thread confined. Apache Pekko's stream model is close to Akka Streams and keeps this example openly runnable. [Pekko documentation](https://pekko.apache.org/docs/pekko/1.1/stream/stream-quickstart.html).

Offsets are stored as the **next** offset. Kafka offset gaps are allowed because compaction can remove records. On assignment, the durable checkpoint takes precedence over the group's offset. A checkpoint outside the retained log fails closed. An empty sink starts at the beginning of the retained log; it cannot reconstruct history already removed by retention.

The guarantee is idempotent application by topic/partition/offset into this database, with at-least-once source delivery. It does not provide a transaction spanning Kafka and PostgreSQL. The recovery decisions are documented in [the ADR](docs/adr.md).

## Process a file and inspect persistent state

```sh
./scripts/sbtw 'run file fixtures/changes.jsonl'
./scripts/sbtw 'run inspect'
```

Replaying the same file produces six duplicates. The fixture wrapper uses string offsets so 64-bit values survive JSON parsing. Debezium values may be schema wrapped or schema free. Supported operations: `r`, `c`, `u`, `d`, plus null tombstones. This example supports one table with string primary keys named `id`. Numeric/composite keys, schema migrations, transaction boundary events, and multiple source tables need an explicit extension.

## Inspect proposed managed metadata

The standalone `preflight` command checks pre-existing metadata in an explicit PostgreSQL namespace. Supply `JDBC_URL`, `DB_USER` and the reader credential in `DB_PASSWORD`, then run:

```sh
java -jar target/scala-2.13/cdc-recovery-lab.jar preflight cdc_managed 7aeaf029-cb36-4bf3-9db5-4cf5595d7104
```

Use the intended source lineage UUID rather than the illustrative value above. Exactly one row in `cdc_managed.schema_metadata` must have metadata `format_version` 1 and that `source_lineage`. Exit 0 emits matching metadata with `runtimeReady: false`; exit 2 emits a controlled refusal reason. Missing/inaccessible relations, extra or empty rows, unsupported formats and lineage mismatches refuse. The command uses a read-only transaction, creates no legacy sink and starts no Kafka consumer. It is a diagnostic for the proposed managed namespace; the converter and worker startup guard are still pending. See the [metadata contract and limits](docs/adr-metadata-preflight.md).

## Initialize a new metadata namespace

With an explicit PostgreSQL `JDBC_URL`, migration identity in `DB_USER` and its credential in `DB_PASSWORD`, initialize a fresh namespace:

```sh
java -jar target/scala-2.13/cdc-recovery-lab.jar init-metadata cdc_managed 7aeaf029-cb36-4bf3-9db5-4cf5595d7104
```

Supply the intended lineage UUID rather than the example. Schema creation, constrained metadata and the initial row commit together. Existing namespaces refuse with exit 2, including empty namespaces and repeated requests for the same lineage. Success returns `initialized: true` and `runtimeReady: false`: data/authority tables, conversion and worker integration remain pending. An uncertain commit requires inspection with `preflight`; the initializer never resets or relabels existing state. See the [bootstrap decision and limits](docs/adr-metadata-bootstrap.md).

## Real PostgreSQL → Debezium → Kafka → PostgreSQL setup

```sh
docker compose up -d --build
./scripts/register-connector.sh
curl http://localhost:8083/connectors/customers-cdc/status
docker compose exec -T source-db psql -U demo -d app -c "UPDATE customers SET tier='gold' WHERE id='customer-a';"
docker compose exec -T sink-db psql -U demo -d sink -c 'SELECT * FROM projection; SELECT * FROM checkpoints;'
curl http://localhost:8081/metrics
```

The connector performs the initial snapshot, then follows PostgreSQL logical replication using `pgoutput`, routing this one table to `customers`. The configuration follows [Debezium's PostgreSQL connector documentation](https://debezium.io/documentation/reference/3.0/connectors/postgresql.html). The [Kafka image configuration](https://kafka.apache.org/40/getting-started/docker/) uses a single local broker. All exposed ports bind to localhost and the `demo` credentials are for this synthetic environment.

To run the worker from your host against those services:

```sh
JDBC_URL=jdbc:postgresql://localhost:5433/sink DB_USER=demo DB_PASSWORD=demo ./scripts/sbtw 'run kafka'
```

Stop the Compose worker first so the host process gets the partitions. Use `KAFKA_CLIENT_PROPERTIES` to load Java Kafka TLS/SASL properties from a mounted secret file. Kubernetes manifests reference an existing `cdc-sink` Secret; no production credentials are included.

`docker compose down` stops the demo and preserves volumes. Removing those volumes discards the demo's database and Kafka history. Do that only when intentionally resetting the local experiment.

## Run the disposable live recovery checks

With Docker running, JDK 21+ and sbt installed:

```sh
./scripts/sbtw liveCheck
# For a dedicated Colima engine:
DOCKER_CONTEXT=colima-portfolio-lab ./scripts/sbtw liveCheck
```

The Scala runner builds the worker jar, creates an isolated network and four owned containers, and uses generated database credentials with synthetic customer data. PostgreSQL 16.6, Kafka 4.0.2 and Debezium Connect 3.0 are pinned by image digest. Host ports bind to loopback and are selected for the run; no host filesystem mounts or existing demo volumes are used.

Ten live checks cover actual Debezium snapshot/WAL delivery, PostgreSQL rollback, a committed sink record without Kafka acknowledgement, packaged-worker restart, insert/update/delete convergence, poison quarantine and later progress, stale group-offset recovery, a two-member handoff after forced owner termination, a blocked JDBC write spanning reassignment, and retained-log refusal. The handoff observes Kafka assignments and readiness before killing the owner, then verifies that the surviving JVM processes a new WAL change without replay. The runner compares source/target rows through independent SQL reads and checks Kafka acknowledgements separately. A JSON result, including handoff offsets and counter deltas, is written to `target/live-cdc-report.json`. Containers, anonymous volumes, network, worker JVMs and temporary files are removed after completion or a test failure; downloaded image layers remain cached. The runner does not start or stop a Docker VM itself.

GitHub Actions repeats the live check with JDK 21 and uploads the report. See [the integration decision](docs/adr-live-recovery.md) and [the initial experiment](docs/development-2026-10-27.md) for the constructed acknowledgement gap. The [handoff decision](docs/adr-group-handoff.md) and [observed handoff](docs/development-2026-11-05.md) distinguish this quiescent owner-loss check from concurrent writer fencing.

The [blocked-write decision](docs/adr-blocked-write-handoff.md) and [observed overlap](docs/development-2026-11-22.md) document a late database commit after Kafka reassignment. PostgreSQL activity and blocking sessions establish the overlap. The old worker fails its Kafka acknowledgement; the new owner skips the committed event as a duplicate and continues. The report explicitly records that the old database write was not fenced.

An additional live phase runs a [test-only PostgreSQL ownership epoch prototype](docs/adr-database-ownership.md). It checks token revocation after a database claim commits, rollback of guarded projection/checkpoint changes, and a new claim waiting for an in-flight guarded write. It uses an isolated schema in the owned sink database and is not wired into the production worker. The [observed result](docs/development-2026-12-06.md) explains why this database boundary differs from Kafka reassignment.

A second [test-only SQL probe](docs/adr-legacy-writer-cutover.md) models legacy-role retirement. It observes an already-written legacy transaction commit after privilege revocation, a table-lock barrier waiting for that transaction, and later writes rejected on existing and fresh connections. `NOLOGIN` blocks a fresh login while an existing session remains connected. The [cutover walkthrough](docs/development-2026-12-15.md) explains the proposed maintenance window and explicit session drain. The runtime migration is not implemented.

A packaged metadata CLI phase adds thirteen child-process calls: eleven refusals, a matching metadata result and a server read-only witness even with JDBC `readOnlyMode=ignore`. It uses a metadata SELECT-only login, checks unchanged metadata and legacy state, and verifies that no `.data` sink directory is created. The [session walkthrough](docs/development-2026-12-19.md) records the evidence.

The initializer phase adds eleven packaged CLI calls (ten initialization requests and a preflight), an injected rollback after all DDL/data writes, and constraint checks. It checks refusal of existing namespaces, unchanged legacy state and one published result from two competing initializer processes. The [bootstrap walkthrough](docs/development-2026-12-21.md) distinguishes this metadata scaffold from a full managed sink.

## Tests and operating limits

Eight tests cover transaction rollback, persistent restart, duplicate/stale offsets, poison rollback, delete/tombstone handling, partition independence, invalid envelopes, and retention/truncation refusal. The packaged jar is also exercised by CI:

```sh
./scripts/sbtw assembly
java -jar target/scala-2.13/cdc-recovery-lab.jar demo
```

The default tests use H2 and synthetic records. The separate Scala live runner includes fourteen phases: ten recovery checks, two SQL prototypes (ownership epochs and legacy-role cutover), and the packaged metadata preflight/initializer checks against real PostgreSQL, Debezium and Kafka, including the assembled worker in fresh JVMs, a forced-exit handoff and one ordered overlap between blocked JDBC writers. The runner reuses the connector configuration and source SQL. The Compose bundle itself, worker Docker image build, Kubernetes rollout, arbitrary writer interleavings and database ownership fencing remain separate work. Both handoff experiments use the classic protocol and Range assignor. The blocked-write experiment demonstrates a late database commit after Kafka ownership loss; the production sink implements no fencing token. These checks do not establish production capacity or an SLO.

Scale is deliberately conservative: one in-flight transaction per process, one connection, per-record acknowledgement. Increase concurrency only while preserving per-partition order and introduce partition ownership fencing before distributing write execution. Keep an entity on the same partition; changing partition counts or reusing a topic name requires a migration/lineage strategy. Quarantine retains raw records and needs access control and retention policy. Fixing a quarantined record requires an audited repair at a new offset or a snapshot rebuild; replaying its old offset is intentionally skipped.

See [the incident runbook](docs/runbook.md) for safe recovery steps.

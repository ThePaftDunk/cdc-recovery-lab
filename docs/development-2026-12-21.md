# Development session: atomic metadata initialization

Date: 21 December 2026. Branch: `portfolio/atomic-metadata-bootstrap`, stacked on `portfolio/managed-metadata-preflight`.

## Problem, alternatives and decision

Read-only preflight intentionally refuses missing metadata. Add a separate `init-metadata` command for a fresh namespace. Ordinary `CREATE SCHEMA`, table/index creation and one explicit lineage row share a transaction; existing namespaces always refuse. The [ADR](adr-metadata-bootstrap.md) compares automatic initialization, adoption with `IF NOT EXISTS`, a catalog pre-check and database-arbitrated creation. The connected migration identity owns the new objects; runtime credentials and data tables are future work.

Initialization returns `runtimeReady: false`. It is a metadata scaffold, not an existing-state converter, full managed sink or epoch integration. The command shares explicit target/UUID validation and connection defaults with preflight.

## Observed validation

`./scripts/sbtw test 'Test / compile' assembly` passed all eight existing Scala tests, compiled the new code and assembled the worker. `DOCKER_CONTEXT=colima-portfolio-lab ./scripts/sbtw liveCheck` passed all fourteen phases, including the thirteen prior recovery/model/preflight phases and the new initializer checks. The report contains fourteen passed phases and no error.

The new phase invokes the assembled jar eleven times: ten initialization requests and one preflight. Two initializations publish new namespaces; eight refuse. It observes:

- A fresh namespace contains exactly one format-1 row with the requested UUID, and packaged preflight accepts it.
- Repeating the same lineage or requesting another lineage refuses without changing the original namespace OID or metadata.
- Existing empty and occupied namespaces refuse; the occupied sentinel remains `42` and no metadata relation is added.
- Unsafe identifiers and abbreviated UUIDs refuse. A separately authenticated restricted login has no database CREATE privilege, fails initialization and leaves no namespace.
- An injected failure after schema/table/index creation and row insertion rolls everything back. An independent catalog reader sees no namespace before commit and none afterward.
- Two child processes start before either is awaited; one succeeds and one refuses, leaving exactly the successful lineage's row. The test does not establish their precise overlap or arbitrary concurrency schedules.
- Extra metadata rows, format 2 and NULL lineage fail with `23505`, `23514` and `23502`, respectively, without changing state.

The enclosing runner checks unchanged legacy projection/checkpoints/quarantine. Child CLI processes create no `.data` directory and their JSON exposes neither the JDBC URL nor generated password. Evidence records eleven invocations, eight initialization refusals, three constraint refusals, rollback and an authenticated restricted role. The existing worker still records `oldDatabaseWriteFenced: false`.

Local runtime: Scala 2.13.16 / sbt 1.11.5 / OpenJDK 24.0.2 on macOS/Apple silicon. Tests use the existing pinned PostgreSQL 16.6, Kafka 4.0.2 and Debezium 3.0 images in the dedicated 2-CPU/3-GiB VM. Owned containers/network/JVMs/temporary credentials and files were removed; the dedicated VM was stopped and the default Docker context preserved. Existing sbt/JDK and hostname warnings remain. CI targets JDK 21; this local record does not claim an unobserved CI result.

## Walkthrough for Shubham

Explain why observing an absent schema and then creating it is not a concurrency guard. Compare that with letting PostgreSQL decide the unique namespace name inside the transaction. Then inject failure after every metadata object has been written and inspect the independent catalog reader. Finally distinguish an explicit initialization refusal from proof that a lost commit reply means nothing was created.

## Limits and next slice

This does not copy existing sink state, validate arbitrary physical schemas, revoke legacy credentials, enforce immutable lineage against a privileged owner, test failover/commit-reply loss or wire a worker guard. The singleton index prevents a second row but an owner can still delete the first; preflight continues to check cardinality. Test timeouts and one pair of competing processes are not an SLO or benchmark.

Next, define managed data/authority tables and implement atomic conversion of drained legacy state with physical-schema checks before integrating a guarded worker partition.

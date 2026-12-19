# Development session: metadata preflight without initialization

Date: 19 December 2026. Branch: `portfolio/managed-metadata-preflight`, stacked on `portfolio/legacy-writer-cutover`.

## Problem, alternatives and decision

The managed-schema rollout needs an explicit version/lineage check. Reusing the legacy sink constructor would create tables and could inspect a default H2 target. Add a separate packaged `preflight` diagnostic with an explicit PostgreSQL target, namespace and expected lineage. It reads exactly one metadata row, refuses ambiguity/incompatibility and never initializes or migrates a sink. The [ADR](adr-metadata-preflight.md) compares auto-initialization, inferred lineage and full-schema certification with this narrower command.

Matching metadata returns exit 0 with `runtimeReady: false`. This is an observation of proposed metadata format 1, not permission to launch a managed worker. Legacy file/Kafka modes still use the existing sink and have no automatic preflight or epoch guard.

## Observed validation

`DOCKER_CONTEXT=colima-portfolio-lab ./scripts/sbtw test liveCheck` passed eight existing Scala tests, assembly and all thirteen live phases. The phases comprise ten recovery checks, the two earlier SQL models and the new packaged CLI phase. The generated JSON report has thirteen passed phases and no error.

The new phase starts the assembled jar thirteen times from an isolated directory, authenticating with a metadata SELECT-only login. Eleven calls return exit 2 and the expected controlled reason: absent schema, absent relation, empty metadata, format 2, another lineage, duplicate rows, NULL format, NULL lineage, an unsafe schema identifier, an abbreviated UUID, and denied SELECT. The matching one-row fixture returns exit 0. A second positive case uses a view that reports format 1 only when PostgreSQL's `transaction_read_only` is on; it passes even when `readOnlyMode=ignore` disables the driver's read-only hint. The command explicitly sets the transaction mode.

Independent reads confirm that each static metadata fixture remains unchanged. The enclosing runner confirms unchanged legacy projection/checkpoints/quarantine. Child processes create no `.data` directory and their JSON contains neither the JDBC URL nor the generated password. The result records `packagedCliInvocations: 13`, `refusals: 11`, `backendReadOnlyObserved: true` and `runtimeReady: false`.

Local runtime: Scala 2.13.16 / sbt 1.11.5 / OpenJDK 24.0.2 on macOS/Apple silicon. The existing pinned PostgreSQL 16.6, Kafka 4.0.2 and Debezium 3.0 images run in the dedicated 2-CPU/3-GiB VM. Owned containers, network, child JVMs and temporary credentials/files were removed after validation; the dedicated VM was stopped and the default Docker context stayed `default`. Existing sbt/JDK warnings remain. CI targets JDK 21; this local record does not claim a new CI result before observing it.

## Previous CI failure resolved

The previous cutover draft's [PR workflow](https://github.com/ThePaftDunk/cdc-recovery-lab/actions/runs/49594698859) had failed before tests because sbt setup timed out fetching verification evidence. The live job had passed. The failed job was requested for retry on 19 December; GitHub now reports both jobs successful. No source code or verification policy changed to recover that infrastructure failure.

## Walkthrough for Shubham

Compare a missing metadata relation with an empty one: both refuse, but neither should be automatically initialized. Explain why the expected lineage must come from the intended source record rather than a reused topic name. Then show the successful JSON and explain why matching two fields does not validate the full schema, permissions, rollout or writer fencing. Finally inspect the server read-only witness and distinguish it from a driver's configurable hint.

## Limits and next slice

This does not validate all physical tables/constraints, lineage authenticity, ACL closure, arbitrary views/functions, concurrent schema replacement, migration rollback, failover or Kafka startup ordering. A standalone preflight can become stale before a later worker launch. The actual worker remains unfenced and the earlier blocked-write phase still records `oldDatabaseWriteFenced: false`. No performance result follows from these checks.

Next, implement the managed namespace bootstrap/conversion with physical-schema validation and refusal on existing incompatible state, then integrate one partition's claim and guarded write under that contract.

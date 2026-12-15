# Development session: retiring legacy writers

Date: 15 December 2026. Branch: `portfolio/legacy-writer-cutover`, stacked on `portfolio/database-ownership-probe`. This is a proposed rollout decision with a test-only PostgreSQL experiment. Production worker and sink code are unchanged.

## Problem, alternatives and decision

Epoch checks cannot fence an old worker that never executes them. A startup version check in a new binary also says nothing about the old binary. Before integrating epochs, choose how to retire old SQL writers. The [cutover ADR](adr-legacy-writer-cutover.md) compares rolling coexistence, an extra column, a database-enforced write interface and a maintenance window.

Propose a maintenance window: retire old credentials and deployments, drain or terminate every legacy session, then migrate final durable state under a table-lock barrier. Missing/incompatible managed-schema metadata must eventually refuse startup. That converter/preflight and runtime guard are future implementation work.

## Observed validation

`./scripts/sbtw test 'Test / compile' assembly` passed all eight existing Scala tests, compiled the new probe and assembled the worker. `DOCKER_CONTEXT=colima-portfolio-lab ./scripts/sbtw liveCheck` passed all twelve phases: ten prior recovery phases, the prior epoch prototype, and the new cutover model. The JSON report has twelve passed checks and no error.

The new probe uses actual JDBC authentication as a generated non-owner role, with no role memberships or elevated attributes, in an isolated schema inside the runner-owned sink. It observed:

- Uncommitted legacy updates to projection/checkpoint and an insert into quarantine remained invisible to an independent connection.
- A separate connection committed `REVOKE ALL PRIVILEGES` while that transaction stayed open. The transaction subsequently committed all three writes. Revocation did not undo already-executed work.
- PostgreSQL's `pg_blocking_pids` showed the migration's `ACCESS EXCLUSIVE` table-lock request waiting for that legacy transaction. After commit, the barrier read its final checkpoint `1`, body `legacy-in-flight` and one quarantine row.
- Three later DML attempts were rejected with `42501` on the original connection, and three on a newly authenticated connection. Independent state stayed unchanged.
- After `NOLOGIN`, a fresh login failed with `28000`, but the original connection could still identify its role.

The report records these witnesses and `integratedWithWorker: false`. The actual-worker phase still records `oldDatabaseWriteFenced: false`. The probe's role and schema disappear with the owned database; they are not deployed credentials or application tables.

Runtime: Scala 2.13.16 / sbt 1.11.5 / OpenJDK 24.0.2 on macOS/Apple silicon, using the dedicated 2-CPU/3-GiB VM and the existing pinned PostgreSQL 16.6, Kafka 4.0.2 and Debezium 3.0 images. Existing JDK/sbt native/Unsafe and hostname warnings remain. The runner removed its containers, network, worker JVMs and generated credentials after the successful run. The VM was stopped and the default Docker context stayed `default`. CI targets JDK 21; this local record does not claim an unobserved CI result.

## Walkthrough for Shubham

Run `./scripts/sbtw liveCheck` against the isolated portfolio Docker context and inspect the cutover evidence in `target/live-cdc-report.json`. Explain the difference between rejecting a later statement and cancelling a transaction that already wrote data. Then explain why blocking new logins does not drain existing connections, and why migration must read checkpoints after the drain boundary. Finally show that the unchanged worker still lacks the proposed epoch protocol.

## Limits and next slice

This covers one already-written transaction and direct grants on three toy tables. It does not test an old worker binary using the restricted role, queued statements admitted before revocation, inherited/owner privileges, prepared transactions, forced backend termination, a schema converter, failover or automated rollback. The barrier in the probe is released after observing final state; no real migration is performed. Probe deadlines are test controls, not an availability target or benchmark.

Next, implement managed-schema bootstrap/preflight refusal with unchanged state on missing or incompatible metadata before wiring one partition's claim and guarded write into the real worker.

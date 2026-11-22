# ADR: distinguish checkpoint serialization from writer fencing

Status: accepted for the disposable integration experiment, 22 November 2026.

## Problem

The forced-exit handoff starts after JDBC transactions finish. It does not establish what a worker still executing database work can do after Kafka removes its ownership. A matching final projection could hide a late commit by a stale writer.

## Decision

Add one controller-owned PostgreSQL transaction and two fresh packaged worker JVMs to `liveCheck`. Identify ownership through Kafka assignments. Give the test workers a ten-second maximum poll interval and a ninety-second JDBC socket timeout, so poll expiry can occur while SQL remains blocked. Distinct JDBC application names identify the workers' sessions. These settings affect only the test processes.

Lock an existing checkpoint row with `SELECT ... FOR UPDATE`, then update one source row. Observe the old worker waiting for the lock through `pg_stat_activity` and `pg_blocking_pids`. Wait until Kafka assigns only the peer, both JVMs remain alive and the new owner's request is queued behind the old request. Projection and acknowledgement must remain unchanged while blocked.

Release the controller lock in `finally`. Assert that the stale worker completes its database transaction but exits with `CommitFailedException` at Kafka acknowledgement. The new owner must detect that committed event as a duplicate, acknowledge durable progress and apply a subsequent WAL change. Independent SQL reads, offsets and exact per-worker counter deltas provide separate witnesses. Persist the overlap and offsets in the report, including `oldDatabaseWriteFenced: false`.

Production worker and sink code remain unchanged. This experiment does not implement an ownership epoch or fencing token.

## Alternatives

- Killing the blocked worker removes the stale writer before it can commit and tests a different boundary.
- A guessed sleep does not establish assignment or database wait state.
- Mocked callbacks miss PostgreSQL locks, actual group coordination and the packaged poll loop.
- Implementing fencing first obscures which existing guarantee handles replay. Observe the current behavior before selecting a new contract.

## Interpretation and limits

The [walkthrough](development-2026-11-22.md) records the evidence. Kafka's [consumer contract](https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) describes poll expiry, group departure and offset commit rejection. PostgreSQL's [blocking-session function](https://www.postgresql.org/docs/16/functions-info.html) includes conflicting lock holders and earlier conflicting waiters, which supplies the observed queue-order witness.

The checkpoint lock and comparison serialize this replay within PostgreSQL. They do not revoke database authority when Kafka changes ownership. A Kafka acknowledgement failure occurs after the JDBC commit and cannot undo it.

This is one ordered case with an existing checkpoint row, one partition, the classic group protocol and Range assignor. The controller blocks before the old writer acquires the row lock. It does not cover every in-flight interleaving, checkpoint creation races, database failover, cooperative assignment or nontransactional effects. Test deadlines are not recovery or performance targets.

Next, define the supported stale-writer contract and compare database-enforced ownership epochs with the existing transactional replay policy. Specify which database event revokes authority before implementing fencing or increasing concurrency.

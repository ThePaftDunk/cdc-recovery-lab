# Development session: a blocked writer outlives Kafka ownership

Date: 22 November 2026. Branch: `portfolio/live-cdc-recovery`; extends the integration-validation draft. The reconciliation draft remains independent.

## Question and decision

Can a worker still commit a database transaction after Kafka transfers its partition? Keep the old JVM alive and block its checkpoint request while its maximum poll interval expires. The [decision record](adr-blocked-write-handoff.md) compares termination, sleeps, mocked callbacks and implementing fencing before measuring current behavior.

This slice adds an experiment and documentation. It does not change production processing or implement database ownership epochs.

## Observed validation

`./scripts/sbtw test 'Test / compile' assembly` passed eight Scala recovery tests, compiled the integration runner and assembled the worker. `DOCKER_CONTEXT=colima-portfolio-lab ./scripts/sbtw liveCheck` passed all ten live checks, including the earlier snapshot/WAL, rollback, quarantine, restart, forced-exit handoff and retention-loss checks. The report contained ten passed phases and `error: null`.

The controller held the existing `customers-0` checkpoint row. After a source update, PostgreSQL showed the old owner waiting for that lock. Kafka then reported the peer as the only assigned member while the old JVM was still alive. Both checkpoint requests were observed waiting, with the new request queued behind the old. The target and Kafka acknowledgement had not advanced.

After lock release, the old worker committed the database change and exited with `CommitFailedException` at acknowledgement. The peer recognized that event as a duplicate and acknowledged its durable progress. A second source update was applied by the peer and converged with the target.

| Observation | Result |
|---|---|
| Blocked writers observed at reassignment | 2 |
| Old process alive after reassignment | Yes |
| Durable next offset before / after blocked event / after subsequent event | `10` / `11` / `12` |
| New owner's applied / duplicate / quarantine deltas | 1 / 1 / 0 |
| Old Kafka acknowledgement | Rejected with `CommitFailedException` |
| Old database write fenced after reassignment | No |

Identifying which JVM committed is an inference supported by the held lock, observed assignment change, final SQL state and the new owner's duplicate counter without an application for that first event. A matching final row alone would not establish it.

Runtime: Scala 2.13.16, sbt 1.11.5 and OpenJDK 24.0.2 on macOS/Apple silicon. The dedicated Colima profile used 2 CPUs, 3 GiB RAM and no host mounts. Images retain the digests in the [original experiment](development-2026-10-27.md). Existing JDK 24 sbt native/Unsafe warnings did not prevent validation. The controller releases its lock in `finally`; the harness removes its owned containers, network, JVMs and temporary credentials. CI repeats the same command on JDK 21; this local record does not claim the new CI revision has already run.

## Walkthrough for Shubham

Run `./scripts/sbtw liveCheck` with Docker available and inspect the blocked-write phase's `evidence` in `target/live-cdc-report.json`. Explain why poll expiry changes Kafka membership without cancelling a JDBC statement. Follow the database commit before the rejected acknowledgement. Then explain why a duplicate count increase is expected: the peer encountered a committed event and skipped its durable application before processing the next event.

The checkpoint serializes this replay. It does not establish that only the current Kafka member can write to PostgreSQL. The report records `oldDatabaseWriteFenced: false` to keep that limitation explicit.

## Limits and next step

This experiment establishes one observed queue order around an existing row and a single partition. It does not establish arbitrary writer interleavings, first-checkpoint creation, database failover, cooperative reassignment or external effects. Ten-second maximum poll and ninety-second JDBC socket settings are test controls, not production recommendations or an SLO.

Next, define the stale-writer contract and compare database-enforced ownership epochs with the current transactional replay policy before increasing concurrency.

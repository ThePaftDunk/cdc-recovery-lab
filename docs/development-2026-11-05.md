# Development session: forced consumer-group handoff

Date: 5 November 2026. Branch: `portfolio/live-cdc-recovery`; extends the existing live-validation draft PR. The reconciliation draft remains independent.

## Problem and decision

A restart after stopping every worker does not show that an already-subscribed peer can take ownership after a process disappears. Extend the existing owned-stack runner with one bounded experiment: two JVMs, one partition, broker-observed ownership, forced termination of the caught-up owner, and a new WAL change consumed by the survivor. This changes the test harness and documentation; production processing remains the same.

The [decision record](adr-group-handoff.md) compares graceful exit, another sequential restart, mocked callbacks and a broader multi-partition test. An important test hazard is killing an idle member because it happens to be the first process in a list. Select the owner from Kafka's stable assignment and use separate client IDs, ports, property files and logs.

## Observed validation

`./scripts/sbtw test 'Test / compile' assembly` passed all eight Scala recovery tests, compiled the integration runner and built the worker jar. `DOCKER_CONTEXT=colima-portfolio-lab ./scripts/sbtw liveCheck` passed all nine live phases, including the existing rollback, restart, WAL, quarantine, stale acknowledgement and retention-loss checks.

The new phase observed two group members and exactly one partition owner. The owner returned readiness 200; the unassigned survivor returned readiness 503 and liveness 200. After forcibly terminating the owner, the same surviving JVM became the sole member assigned `customers-0` and returned readiness 200. The target projection and durable checkpoint stayed unchanged through the quiescent handoff.

Updating `customer-a` to tier `handoff` through the source database then converged with the target. In the generated report:

| Observation | Result |
|---|---|
| Members before / after termination | 2 / 1 |
| Partition owners before termination | 1 |
| Termination | Forced process exit; no shutdown hook |
| Durable next offset before / after new WAL change | `9` / `10` |
| Survivor applied counter delta | 1 |
| Survivor duplicate / quarantine counter deltas | 0 / 0 |

Kafka's group acknowledgement matched the durable checkpoint after the new WAL change. The report contained nine passed checks and `error: null`. The harness then removed its owned containers, anonymous volumes, network, JVMs and temporary credentials.

Local runtime: Scala 2.13.16, sbt 1.11.5 and OpenJDK 24.0.2 on macOS/Apple silicon. The dedicated Colima profile used 2 CPUs, 3 GiB RAM and no host mounts. Container images retain the digests documented in the [original validation record](development-2026-10-27.md). JDK 24 emits the existing sbt native/Unsafe warnings. CI repeats the same command with JDK 21; the local result does not claim that the new CI revision has already run.

## Walkthrough for Shubham

Run `./scripts/sbtw liveCheck` with Docker available and inspect the handoff check's `evidence` object in `target/live-cdc-report.json`. Explain the difference between a live process, a ready worker and the broker's assigned partition owner. Show why comparing rows alone would miss a replay: the final row could still match even if old records were processed again, so the worker counters also matter. Kafka acknowledgement and the PostgreSQL checkpoint provide separate evidence of completed progress.

## Limits and next experiment

This is a successful quiescent owner-loss case under the classic group protocol and Range assignor. It does not prove fencing against a stale writer or correctness when a JDBC transaction is blocked during reassignment. The forty-second await bounds the test; it is not a recovery SLO or benchmark.

Next, construct an in-flight or blocked JDBC write overlapping ownership loss and determine whether an explicit database fencing token is required. Cooperative assignment, multiple partitions and performance measurements remain separate work.

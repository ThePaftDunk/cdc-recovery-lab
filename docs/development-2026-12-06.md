# Development session: database ownership boundary

Date: 6 December 2026. Branch: `portfolio/database-ownership-probe`, based on the live-validation feature branch for a separate stacked draft. This slice proposes a runtime contract and tests a SQL model; production processing remains unchanged.

## Question and decision

When does a new owner revoke the previous writer's database authority? Use the database claim commit as the proposed boundary. Guarded writes hold the same authority-row lock through their projection/checkpoint transaction. An in-flight valid writer may finish before the new claim commits; revoked tokens are rejected afterward. The [ADR](adr-database-ownership.md) compares this with checkpoints alone, Kafka checks, advisory locks and timed leases.

## Observed validation

`./scripts/sbtw test 'Test / compile' assembly` passed all eight Scala recovery tests, compiled the test prototype and assembled the worker. `DOCKER_CONTEXT=colima-portfolio-lab ./scripts/sbtw liveCheck` passed all eleven phases: the ten existing live recovery phases plus the PostgreSQL ownership prototype. The prototype uses a generated schema in the disposable sink database and separate JDBC connections, with no production table changes.

The prototype's assertions establish:

- Epochs 1, 2 and 3 are issued by committed claims; current-token writes succeed.
- Epoch 1 is rejected after epoch 2 commits, preserving projection and checkpoint.
- An injected failure after updating projection and checkpoint rolls both back.
- A write with epoch 2 holds the authority row while PostgreSQL reports the epoch-3 claimant blocked behind it. An independent snapshot sees only committed state.
- Releasing the writer lets its transaction commit before the epoch-3 claim completes. Epoch 2 then fails without mutation; epoch 3 writes successfully.

The report stores issued epochs as decimal strings, two stale-write refusals, rollback and blocking witnesses, final next offset `4`, and `integratedWithWorker: false`. The original blocked-worker phase continues to record `oldDatabaseWriteFenced: false`.

Runtime: Scala 2.13.16, sbt 1.11.5 and OpenJDK 24.0.2 on macOS/Apple silicon. The dedicated test VM uses 2 CPUs and 3 GiB RAM. The runner owns the PostgreSQL/Kafka/Debezium containers and removes them, their network, worker JVMs and generated credentials after validation. The experimental schema disappears with its owned database. JDK 24 emits existing sbt native/Unsafe warnings. CI repeats the same command on JDK 21; this local record does not claim a new CI result before it runs.

## Walkthrough for Shubham

Run `./scripts/sbtw liveCheck` and inspect the ownership phase's evidence in `target/live-cdc-report.json`. Explain why a claim requested earlier is not yet a committed ownership transfer when it is blocked on a valid transaction. Then show why a check without a lock would leave a gap between reading the epoch and committing state. Finally distinguish the prototype's guarded writes from the unchanged `TransactionalSink` used by the Kafka worker.

## Limitations and next step

The model covers one existing authority row and cooperating writers at Read Committed. It does not cover the real consumer's assignment callbacks, retry ambiguity, legacy writers, failover, arbitrary effects or throughput. No production fencing or performance claim follows from these assertions.

Next, specify how schema rollout and legacy-writer refusal work before wiring a claim and guarded transaction into one actual worker partition. Keep runtime adoption proposed until that migration and integration are validated.

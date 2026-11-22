# ADR: observe consumer ownership during a forced worker handoff

Status: accepted for the disposable integration runner, 5 November 2026.

## Problem

The restart checks create a new worker after the previous one stops. They do not establish what happens when another worker is already subscribed and waiting in the consumer group. A running JVM alone cannot establish partition ownership or readiness.

## Decision

Extend `liveCheck` with two packaged worker JVMs sharing the generated group and PostgreSQL sink. Give each worker a distinct client ID, health port, properties file and log. Explicitly select the classic group protocol and Range assignor for this bounded experiment, rather than relying on changing client defaults. These settings and the ten-second session timeout apply only to the test processes.

Wait for Kafka's Admin API to report a stable group containing exactly those two client IDs, one assigned `customers-0` and one with an empty assignment. Determine the owner from that observation, rather than assuming that the first process keeps ownership. Check that the owner is ready and the unassigned member is live but unready.

At a caught-up, quiescent checkpoint, forcibly terminate the observed owner. This prevents its shutdown hook from sending a graceful leave. Keep the other JVM alive. Wait up to forty seconds for a stable one-member group assigning the partition to the survivor and for its readiness to become healthy. The projection and checkpoint must remain unchanged through the handoff.

Then change one source row through PostgreSQL. Debezium must deliver the WAL event and the surviving worker must apply it. Independent source/target SQL reads, the durable checkpoint, Kafka acknowledgement and the survivor's counters must agree: one new application, no duplicate replay and no new quarantine. Store the assignment counts, termination mode, before/after offsets and counter deltas in the JSON report.

Track every owned JVM so both workers are stopped on failure, and retain separate redacted logs for diagnosis. No production worker behavior changes in this slice.

## Alternatives

- A second sequential restart repeats the earlier recovery test and omits an already-subscribed survivor.
- Graceful termination tests the leave path but does not exercise session expiry after an abrupt process exit.
- Hard-coding the first JVM as owner can kill an idle member and falsely claim a successful handoff. Broker-observed assignments select the actual owner.
- A mocked assignment callback cannot establish real coordinator membership, health responses or packaged worker behavior.
- A multi-partition concurrent-writing test would add ordering and ownership questions before this simpler boundary has evidence.

## Evidence and limits

Observed results are recorded in the [session walkthrough](development-2026-11-05.md) and the generated `target/live-cdc-report.json`. The forty-second wait is a test deadline, not a measured recovery objective.

The old owner has completed its JDBC transactions before termination. This establishes one quiescent owner-loss handoff with the classic protocol and Range assignment. It does not establish safety when an old owner continues writing after losing membership, a blocked/in-flight JDBC transaction overlaps reassignment, cooperative assignment retains partitions, or a network partition creates a stale writer. Database fencing, multiple partitions, production group protocols and load behavior remain separate experiments.

Kafka's [rebalance listener contract](https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/consumer/ConsumerRebalanceListener.html) distinguishes normal revocation from lost ownership after session expiry. Its [member description](https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/admin/MemberDescription.html) exposes the client ID and assigned partitions used as the ownership witness here.

The [blocked-write follow-up](adr-blocked-write-handoff.md) measures one ordered overlap and distinguishes checkpoint serialization from database fencing. Broader writer-safety claims remain unestablished.

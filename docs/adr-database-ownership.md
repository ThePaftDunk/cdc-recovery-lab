# ADR: proposed database ownership contract

Status: proposed for runtime adoption, 6 December 2026. An executable SQL prototype tests the boundary; production processing does not use it.

## Problem

The [blocked-write experiment](adr-blocked-write-handoff.md) showed a database commit after Kafka reassignment. The checkpoint handled replay, but Kafka membership did not revoke database authority. Before integrating fencing, the system needs a precise event that transfers authority and a policy for transactions already in progress.

## Proposed contract

Use a durable monotonic epoch for each stable source lineage and partition. The prototype models one existing row named `customers-0`; lineage, tenant identity and initial row creation are not implemented.

1. A claim increments the epoch under the authority-row lock and commits before returning its token. **The database claim commit transfers authority.** A Kafka assignment callback alone does not do so.
2. Every guarded write locks that same row, verifies the token, and retains the lock through the transaction containing its projection and checkpoint updates. A mismatched token rolls back and changes neither.
3. An earlier write that already holds the authority lock may commit while a new claim waits. The claim cannot commit ahead of it. After the claim commits, later attempts with the old token must fail.
4. Epochs must never be reset or reused for the same lineage. All writers must follow the guard protocol. A token is an execution capability, not authentication or proof of Kafka membership.

The prototype deliberately uses pooled-style JDBC connections with explicit tokens. The token, rather than the connection identity, determines which generation is permitted. Authority, projection and checkpoint tables live in a fresh isolated schema inside the runner-owned PostgreSQL container. No production tables or runtime classes use the prototype.

## Alternatives and tradeoffs

- Keep checkpoint serialization alone: the current worker recovers the tested replay, but stale writers can still commit after reassignment.
- Check Kafka ownership before a JDBC commit: ownership can change between the check and commit, leaving the database boundary undefined.
- Use connection/advisory locks: this can serialize cooperating sessions, but the ownership protocol and reconnect behavior still need definition; a durable epoch makes the generation explicit.
- Use timed leases: expiration introduces clock and renewal behavior while still requiring a transactional write guard.

The proposed row lock gives a database order to claims and guarded writes. It also lets a long transaction delay takeover. Production lock budgets and cancellation behavior need separate decisions; the probe's deadlines are test controls, not an SLO.

## Validation

`OwnershipEpochProbe` checks current-token writes, rejection of two revoked tokens without state changes, atomic rollback after both data updates, and a claim waiting behind an in-flight writer. A latch witnesses acquisition of the authority lock; PostgreSQL's `pg_blocking_pids` witnesses the claim waiting for that writer. After release, the writer commits before epoch 3 is returned, epoch 2 is rejected, and epoch 3 writes successfully.

The [walkthrough](development-2026-12-06.md) records observed evidence. PostgreSQL documents [row locks held until transaction end](https://www.postgresql.org/docs/16/explicit-locking.html) and [Read Committed behavior after waiting for a changed row](https://www.postgresql.org/docs/16/transaction-iso.html). The probe explicitly selects Read Committed.

## Limits and next slice

This is a test-only SQL model, not runtime fencing. It does not test Kafka-to-epoch integration, claim retry after a lost reply, checkpoint creation races, epoch overflow, lineage migration, database failover, nontransactional destinations or unauthorized SQL bypass. A process with direct table access can bypass an application guard.

Before adoption, define a migration and refusal policy for legacy writers that do not check epochs. Then wire one partition's claim and guarded transaction into the real worker and repeat the stale-writer experiment. A successful prototype is not evidence that the current worker is fenced.

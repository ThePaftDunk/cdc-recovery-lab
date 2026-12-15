# ADR: retire legacy writers before an ownership-schema cutover

Status: proposed for runtime adoption, 15 December 2026. The live runner tests a small privilege/drain model. No runtime migration is implemented.

## Problem and scope

The [ownership contract](adr-database-ownership.md) only works when every writer follows the epoch guard. The current `TransactionalSink` creates its tables at startup and writes without an epoch. It cannot safely overlap a guarded replacement just because the new binary checks a schema version. An old binary would ignore that check.

Decide the rollout boundary before integrating epochs: use an explicit maintenance window, retire the old database identity, finish or abort its work, then migrate and start guarded workers. Availability during migration is deliberately sacrificed for an inspectable boundary. This proposal does not supply a deployment script, a schema converter or runtime fencing.

## Alternatives

- Roll old and new workers together: rejected for initial adoption. Kafka ownership and a version check in the new binary cannot stop unguarded old SQL.
- Add an epoch column and keep the old credentials: rejected. Old updates/deletes can omit a new column; credentials with direct write access can bypass an application guard.
- Enforce every write through a database trigger or a restricted stored procedure: a possible stronger design, but it introduces a different write interface and needs its own transaction, privilege and migration tests.
- Stop old workers and retire their dedicated role before migration: proposed for the first implementation. It costs a maintenance window and requires control over every old writer and database identity.

## Proposed rollout

1. Inventory every path to projection, checkpoint and quarantine writes, including file replay, repair tools, role membership, `PUBLIC` grants, privileged functions and prepared transactions. The legacy identity must not own these objects, be a superuser, inherit another write role or be reachable through `SET ROLE` by another worker identity. Object ownership belongs to a separate migration identity. PostgreSQL distinguishes ownership rights from ordinary grants; superusers bypass permission checks ([privileges](https://www.postgresql.org/docs/16/ddl-priv.html), [role attributes](https://www.postgresql.org/docs/16/role-attributes.html)). The demo worker currently uses the runner's privileged `demo` identity; the probe's restricted role is not evidence that this deployment precondition is already met.
2. Stop old deployments and automatic restarts, pause file/repair writers, and prevent reuse of their credentials. Commit `NOLOGIN` and revocation of all effective legacy write paths under the migration identity. `NOLOGIN` prevents direct login as that role; it does not remove an already-connected session. Grants through another identity require separate retirement. The probe only covers a dedicated role with direct table grants and no membership.
3. Give existing legacy transactions a bounded drain window; terminate remaining legacy backends and confirm all are gone before migration. Inspect unresolved prepared transactions and stop for operator resolution rather than assuming session termination clears them. Do not infer quiescence from a committed `REVOKE`, readiness, Kafka assignment, a single empty polling result or a schema marker. Already-admitted/queued statements and alternate identities are outside the probe; retirement must close those paths too.
4. In one bounded migration transaction, lock every affected table in a documented fixed order, re-read final durable checkpoints/projections/quarantine, and perform the versioned-schema conversion. The test locks projection, checkpoint and quarantine with `ACCESS EXCLUSIVE` in that order. This deliberately blocks readers too ([locking reference](https://www.postgresql.org/docs/16/explicit-locking.html)). Use a lock timeout and abort on an unresolved blocker. A table barrier is an additional ordering witness, not a substitute for retiring all legacy sessions. A blocked claim or migration request is not a completed cutover.
5. Keep the new managed schema separate from legacy table names and runtime `CREATE TABLE IF NOT EXISTS`. Publish its version and stable source lineage/partition authority rows atomically with the migrated state. Never infer lineage from a reused topic name, reset epochs or silently initialize an existing target as empty. The concrete schema and converter remain to be implemented and tested.
6. Start only the guarded binary with its separate non-owner identity after checking the exact supported schema version and lineage. Missing/incompatible metadata must refuse startup before consumption; no automatic downgrade or mixed-mode fallback. Verify catch-up and reconciliation before reopening traffic. A dedicated credential is an operational isolation boundary; an application epoch guard is not authorization against arbitrary SQL by someone holding that credential.

If retirement succeeds but migration fails, keep legacy login/write paths disabled. Investigate and retry from the recorded final state. Do not automatically grant legacy rights back: data/epoch rollback after guarded writes requires a separate recovery plan.

## Executable evidence

`LegacyWriterCutoverProbe` creates three isolated tables and an actual non-owner PostgreSQL login in the disposable sink database. It grants ordinary DML, executes uncommitted projection/checkpoint/quarantine writes, then commits a revocation from another connection. A migration connection requests a table-lock barrier; `pg_blocking_pids` must show it waiting on the legacy transaction. Only then does the legacy transaction commit. The barrier must observe that final checkpoint.

Subsequent update/insert attempts on all three tables are required to fail with `42501` on both the existing connection and a newly authenticated connection, without changing state. Finally, `NOLOGIN` must reject a fresh login with `28000` while the original connection can still identify itself. The [walkthrough](development-2026-12-15.md) records the actual result. The SQL semantics are distinct from the Kafka worker's unchanged behavior.

## Limitations and next slice

This models one already-written transaction, one direct-grant legacy identity and three toy tables on a standalone PostgreSQL server. It does not validate production DDL, full ACL closure, role impersonation, owner/superuser retirement, queued statements, two-phase commit, forced backend termination, failover or operator rollback. Neither a passing probe nor a proposed rollout fences the running worker.

Next, implement a managed-schema bootstrap/preflight that refuses missing or incompatible metadata without consuming records or changing existing state. Keep legacy tables and default H2 demonstrations unchanged until the opt-in PostgreSQL migration path has its own evidence; then integrate one partition's claim/guard and repeat the actual stale-writer experiment.

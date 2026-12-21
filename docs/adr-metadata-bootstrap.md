# ADR: initialize a fresh metadata namespace atomically

Status: implemented for metadata-only initialization, 21 December 2026. Full managed-sink migration and worker integration remain queued.

## Problem and decision

The [preflight diagnostic](adr-metadata-preflight.md) deliberately refuses missing metadata. Operators need a separate, explicit operation to create a new metadata namespace without quietly adopting existing state or leaving partially initialized objects.

Add `init-metadata <schema> <source-lineage-uuid>`, using the same explicit PostgreSQL connection and input rules as `preflight`. It creates a new schema, its constrained metadata table, a singleton index and the initial row in one JDBC transaction. Success is returned only after commit. Ordinary failure rolls the transaction back. Existing namespaces always refuse, even if empty or already holding the same lineage. The command never drops, repairs or adopts them.

## Metadata contract

The table contains `format_version INTEGER NOT NULL CHECK (format_version=1)` and `source_lineage UUID NOT NULL`. A unique index on a constant expression permits at most one metadata row; initialization inserts that row with the explicit lineage. The index does not prevent a privileged owner from deleting the row, so preflight still verifies cardinality. The PostgreSQL [index reference](https://www.postgresql.org/docs/16/sql-createindex.html) describes uniqueness checks and expression keys.

The connected migration identity owns the new schema and objects. No worker credentials, grants, projection, checkpoint, quarantine or authority rows are created. Return JSON includes `initialized: true`, format/lineage and `runtimeReady: false`. This bootstraps proposed metadata format 1; it does not declare a migrated sink ready.

## Alternatives and concurrency

- Auto-initialize during preflight or worker startup: rejected because a missing namespace can indicate the wrong target or incomplete migration.
- Use `CREATE SCHEMA IF NOT EXISTS`, then insert/update metadata: rejected because it could adopt or relabel pre-existing objects.
- Check catalog absence before creating: rejected as the correctness mechanism because another initializer can create the namespace between observation and write.
- Create the namespace normally inside one transaction: selected. PostgreSQL arbitrates its unique name ([schema reference](https://www.postgresql.org/docs/16/sql-createschema.html)). Competing initializers cannot both publish it; a duplicate-schema or catalog-uniqueness refusal is reported as `namespace-exists-or-raced`. There is no automatic retry or lineage replacement.

Shared target validation and JDBC connection defaults keep preflight and initialization aligned. Statement timeouts are five seconds; connection defaults remain three/ten seconds for connect/socket operations and explicit URL settings can override those defaults. Privilege, connection, read-only-target and other SQL failures report `metadata-initialization-unavailable` with exit 2. Only controlled codes are printed, without raw JDBC diagnostics.

## Commit ambiguity and limits

A lost reply to commit can leave the client uncertain whether the entire namespace was published. An error is not proof of absence. Reconnect and inspect the intended namespace and lineage with `preflight` under migration control; do not delete it, reset lineage or treat a repeated initialization refusal as success. Failover, backend/process termination and lost replies need separate experiments.

This operation accepts only a fresh namespace. It is not an existing-state converter, a validator of arbitrary physical schemas, an epoch protocol, a legacy-writer drain or a downgrade path. A privileged migration owner can later alter its objects; immutable lineage is an operational rule that still needs runtime privilege enforcement.

## Evidence and next slice

The [session walkthrough](development-2026-12-21.md) records packaged CLI checks, rollback after all DDL/insert steps, competing attempts, constraint refusals and unchanged legacy state. The two competing child processes start before either is awaited; their exact overlap is not asserted, and no general concurrency or performance claim follows.

Next, define the managed data/authority table layout and implement atomic conversion of the final drained legacy state with explicit physical-schema checks. Only then integrate one worker partition's claim and guarded transaction.

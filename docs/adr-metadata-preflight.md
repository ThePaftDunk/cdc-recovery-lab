# ADR: explicit, read-only managed metadata preflight

Status: implemented as a standalone diagnostic, 19 December 2026. Metadata format 1 is proposed for the managed namespace. Worker startup integration and schema migration remain queued.

## Problem and decision

The [cutover proposal](adr-legacy-writer-cutover.md) requires an explicit version and source lineage before using a migrated target. The current sink constructor creates legacy tables automatically. Calling that constructor to inspect an unknown target could initialize state when the operator intended to validate it.

Add a separate `preflight` command that never constructs the sink or Kafka consumer. Require an explicit PostgreSQL JDBC URL, schema and expected lineage. Query only the fully qualified metadata relation in a read-only transaction. Roll back and close the connection on both success and refusal. Do not initialize, repair, migrate or fall back to H2.

## Contract

Run `java -jar target/scala-2.13/cdc-recovery-lab.jar preflight <schema> <expected-lineage-uuid>`, with `JDBC_URL`, `DB_USER` and `DB_PASSWORD` supplied through the environment. The schema is a lowercase identifier of at most 63 ASCII characters, starting with a letter. The lineage must use the full UUID spelling; abbreviated UUID forms are rejected. Obtain it from the intended source lineage record, never from an inferred topic name or a newly generated default.

`<schema>.schema_metadata` must expose exactly one row with:

| Field | Accepted value |
|---|---|
| `format_version` | `1` (metadata format, not proof of the entire worker schema) |
| `source_lineage` | The explicitly expected UUID |

A single query reads at most two rows so an extra row causes refusal. It does not filter away unexpected rows. NULL fields, missing/inaccessible metadata, unsupported formats and lineage mismatches refuse. Physical constraints, all other tables and the caller's complete privileges are outside this metadata diagnostic.

Exit `0` emits JSON with `compatible: true`, the format and lineage, and **`runtimeReady: false`**. Exit `2` emits `compatible: false` with a controlled reason code. No JDBC exception text or connection details are printed. Missing relations, permission errors and connection/query failures share `metadata-unavailable`, so privileged diagnosis may be needed. A matching metadata row is not certification that a target is safe to start.

The command requests JDBC read-only mode and also explicitly issues `SET TRANSACTION READ ONLY`. The latter remains effective when a connection URL sets `readOnlyMode=ignore`; pgJDBC documents that setting's effect on `setReadOnly` ([driver reference](https://jdbc.postgresql.org/documentation/use/)). PostgreSQL documents the transaction restriction and its limits ([transaction modes](https://www.postgresql.org/docs/16/sql-set-transaction.html)). Use a reader with schema usage and metadata SELECT rights. The query timeout is five seconds; driver connect/socket defaults are three/ten seconds and may be overridden by explicit JDBC URL settings. These are diagnostic bounds, not an SLO.

## Alternatives

- Reuse `configuredSink`: rejected because it creates directories and tables and supplies a default H2 target.
- Infer lineage from a topic name or accept any version: rejected because recreated sources and incompatible metadata could appear valid.
- Auto-create missing metadata: rejected because absence may mean the wrong database, an unfinished migration or missing permissions.
- Validate every runtime table, ownership/ACL, epoch guard and bootstrap path now: deferred. That is a broader contract than recognizing metadata; a success result must not silently imply it.

## Validation and next slice

The [session record](development-2026-12-19.md) describes actual packaged CLI calls against the runner-owned PostgreSQL database, including corrupt/missing metadata, permission refusal, unchanged state and a server read-only witness. The caller uses a metadata SELECT-only login. The runner compares legacy projection/checkpoint/quarantine before and after the phase.

This diagnostic takes a point-in-time metadata observation. It is not atomic with a future worker startup, does not fence a legacy writer, does not validate arbitrary views/functions or whole-schema privileges, and does not consume Kafka records. No runtime mode calls it automatically. Next, define and implement the managed namespace bootstrap/conversion and its physical-schema checks before wiring a guarded worker partition.

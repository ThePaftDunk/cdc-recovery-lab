package portfolio.cdc

import java.nio.file.{Files, Path, Paths}
import java.sql.DriverManager
import java.util.UUID
import java.util.concurrent.TimeUnit

/** Exercises the packaged CLI with a SELECT-only login on the runner-owned PostgreSQL database. */
private[cdc] object MetadataPreflightCheck {
  def run(url: String, password: String, parent: Path): ujson.Value = {
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val schema = "metadata_probe_" + suffix
    val reader = "metadata_reader_" + suffix
    val expected = UUID.randomUUID().toString
    val other = UUID.randomUUID().toString
    val directory = Files.createDirectory(parent.resolve("metadata-preflight"))
    val jar = Paths.get("target/scala-2.13/cdc-recovery-lab.jar").toAbsolutePath.toString
    val admin = DriverManager.getConnection(url, "demo", password)
    var calls = 0; var refusals = 0
    def execute(sql: String): Unit = {
      val q = admin.createStatement(); try { q.setQueryTimeout(10); q.execute(sql); () } finally q.close()
    }
    def rows(): Vector[(Option[String], Option[String])] = {
      val q = admin.createStatement()
      try {
        q.setQueryTimeout(10)
        val r = q.executeQuery(s"SELECT format_version, source_lineage FROM $schema.schema_metadata ORDER BY format_version NULLS FIRST, source_lineage NULLS FIRST")
        val result = Vector.newBuilder[(Option[String], Option[String])]
        try { while (r.next()) result += ((Option(r.getString(1)), Option(r.getString(2)))); result.result() } finally r.close()
      } finally q.close()
    }
    def invoke(reason: Option[String], name: String = schema, identity: String = expected, jdbcUrl: String = url): Unit = {
      calls += 1
      val output = directory.resolve(s"call-$calls.log")
      val builder = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString,
        "-jar", jar, "preflight", name, identity).directory(directory.toFile).redirectErrorStream(true).redirectOutput(output.toFile)
      val env = builder.environment()
      env.put("JDBC_URL", jdbcUrl); env.put("DB_USER", reader); env.put("DB_PASSWORD", password)
      env.put("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1"); env.put("HEALTH_PORT", "not-a-port")
      val process = builder.start()
      try {
        require(process.waitFor(15, TimeUnit.SECONDS), "metadata CLI timed out")
        val text = Files.readString(output).trim
        require(!text.contains(password) && !text.contains(url), "metadata CLI exposed connection details")
        val report = ujson.read(text)
        reason match {
          case Some(code) =>
            require(process.exitValue() == 2 && !report("compatible").bool && report("reason").str == code, "unexpected metadata refusal")
            refusals += 1
          case None =>
            require(process.exitValue() == 0 && report("compatible").bool && report("sourceLineage").str == expected &&
              report("metadataFormat").num == 1 && !report("runtimeReady").bool, "unexpected metadata compatibility result")
        }
        require(!Files.exists(directory.resolve(".data")), "metadata command created a legacy sink")
      } finally {
        if (process.isAlive) { process.destroyForcibly(); process.waitFor(5, TimeUnit.SECONDS) }
      }
    }
    def fixture(values: String, reason: Option[String]): Unit = {
      execute(s"DELETE FROM $schema.schema_metadata")
      if (values.nonEmpty) execute(s"INSERT INTO $schema.schema_metadata VALUES $values")
      val before = rows(); invoke(reason)
      require(rows() == before, "metadata preflight modified its target")
    }
    try {
      val escapedPassword = password.replace("'", "''")
      execute(s"CREATE ROLE $reader LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '$escapedPassword'")
      invoke(Some("metadata-unavailable")) // No schema or metadata is created automatically.
      execute(s"CREATE SCHEMA $schema")
      execute(s"GRANT USAGE ON SCHEMA $schema TO $reader")
      invoke(Some("metadata-unavailable"))
      // Deliberately relaxed fixture constraints let us exercise corrupted metadata as well.
      execute(s"CREATE TABLE $schema.schema_metadata (format_version INT, source_lineage UUID)")
      execute(s"GRANT SELECT ON $schema.schema_metadata TO $reader")
      fixture("", Some("metadata-row-count"))
      fixture(s"(2, '$expected')", Some("unsupported-metadata-format"))
      fixture(s"(1, '$other')", Some("lineage-mismatch"))
      fixture(s"(1, '$expected'), (1, '$expected')", Some("metadata-row-count"))
      fixture(s"(NULL, '$expected')", Some("unsupported-metadata-format"))
      fixture("(1, NULL)", Some("lineage-mismatch"))
      fixture(s"(1, '$expected')", None)
      val before = rows()
      invoke(Some("invalid-schema-name"), schema + ";DROP SCHEMA public CASCADE")
      invoke(Some("invalid-expected-lineage"), identity = "1-1-1-1-1")
      require(rows() == before, "invalid metadata request changed state")
      execute(s"REVOKE SELECT ON $schema.schema_metadata FROM $reader")
      invoke(Some("metadata-unavailable"))
      require(rows() == before)
      execute(s"DROP TABLE $schema.schema_metadata")
      execute(s"CREATE VIEW $schema.schema_metadata AS SELECT CASE WHEN current_setting('transaction_read_only')='on' THEN 1 ELSE 2 END AS format_version, '$expected'::uuid AS source_lineage")
      execute(s"GRANT SELECT ON $schema.schema_metadata TO $reader")
      // Observe server transaction state even when the JDBC URL ignores setReadOnly().
      invoke(None, jdbcUrl = url + (if (url.contains("?")) "&" else "?") + "readOnlyMode=ignore")
      ujson.Obj("packagedCliInvocations" -> calls, "refusals" -> refusals, "compatibleMetadataAccepted" -> true,
        "selectOnlyLogin" -> true, "metadataUnchanged" -> true, "backendReadOnlyObserved" -> true,
        "legacySinkCreated" -> false, "runtimeReady" -> false)
    } finally admin.close()
  }
}

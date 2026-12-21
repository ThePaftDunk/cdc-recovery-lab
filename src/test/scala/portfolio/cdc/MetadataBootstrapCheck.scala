package portfolio.cdc

import java.nio.file.{Files, Path, Paths}
import java.sql.{DriverManager, SQLException}
import java.util.UUID
import java.util.concurrent.TimeUnit
import scala.collection.mutable.ArrayBuffer

/** Explicit initialization checks against only the live runner's disposable database. */
private[cdc] object MetadataBootstrapCheck {
  def run(url: String, password: String, parent: Path): ujson.Value = {
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val schema = "boot_" + suffix
    val lineage = UUID.randomUUID().toString; val other = UUID.randomUUID().toString
    val directory = Files.createDirectory(parent.resolve("metadata-bootstrap"))
    val jar = Paths.get("target/scala-2.13/cdc-recovery-lab.jar").toAbsolutePath.toString
    val admin = DriverManager.getConnection(url, "demo", password)
    val children = ArrayBuffer.empty[Process]
    var calls = 0; var refusals = 0
    def execute(sql: String): Unit = {
      val q = admin.createStatement(); try { q.setQueryTimeout(10); q.execute(sql); () } finally q.close()
    }
    def scalar(sql: String): String = {
      val q = admin.createStatement()
      try { q.setQueryTimeout(10); val r = q.executeQuery(sql); try { require(r.next()); r.getString(1) } finally r.close() }
      finally q.close()
    }
    def exists(name: String): Boolean = scalar(s"SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname='$name')") == "t"
    def metadata(name: String): (Int, String, Long) = {
      val q = admin.createStatement()
      try {
        q.setQueryTimeout(10); val r = q.executeQuery(s"SELECT format_version, source_lineage, (SELECT count(*) FROM $name.schema_metadata) FROM $name.schema_metadata")
        try { require(r.next()); val state = (r.getInt(1), r.getString(2), r.getLong(3)); require(!r.next()); state } finally r.close()
      } finally q.close()
    }
    case class Invocation(process: Process, output: Path)
    def start(name: String, identity: String = lineage, user: String = "demo", mode: String = "init-metadata"): Invocation = {
      calls += 1
      val output = directory.resolve(s"call-$calls.log")
      val builder = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString,
        "-jar", jar, mode, name, identity).directory(directory.toFile).redirectErrorStream(true).redirectOutput(output.toFile)
      val env = builder.environment(); env.put("JDBC_URL", url); env.put("DB_USER", user); env.put("DB_PASSWORD", password)
      env.put("HEALTH_PORT", "not-a-port"); env.put("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1")
      val process = builder.start(); children += process; Invocation(process, output)
    }
    def result(call: Invocation): (Int, ujson.Value) = {
      require(call.process.waitFor(15, TimeUnit.SECONDS), "metadata initializer timed out")
      val text = Files.readString(call.output).trim
      require(!text.contains(password) && !text.contains(url), "metadata initializer exposed connection details")
      require(!Files.exists(directory.resolve(".data")), "metadata initializer created a legacy sink")
      call.process.exitValue() -> ujson.read(text)
    }
    def refused(name: String, reason: String, identity: String = lineage, user: String = "demo"): Unit = {
      val (code, report) = result(start(name, identity, user))
      require(code == 2 && !report("initialized").bool && report("reason").str == reason, "unexpected initializer refusal")
      refusals += 1
    }
    try {
      val (createdCode, created) = result(start(schema))
      require(createdCode == 0 && created("initialized").bool && !created("runtimeReady").bool && created("sourceLineage").str == lineage)
      require(metadata(schema) == ((1, lineage, 1L)))
      val originalOid = scalar(s"SELECT oid FROM pg_namespace WHERE nspname='$schema'")
      refused(schema, "namespace-exists-or-raced")
      refused(schema, "namespace-exists-or-raced", other)
      require(metadata(schema) == ((1, lineage, 1L)) && scalar(s"SELECT oid FROM pg_namespace WHERE nspname='$schema'") == originalOid)

      val empty = schema + "_empty"; execute(s"CREATE SCHEMA $empty")
      refused(empty, "namespace-exists-or-raced")
      require(scalar(s"SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='$empty'") == "0")
      val occupied = schema + "_occupied"; execute(s"CREATE SCHEMA $occupied")
      execute(s"CREATE TABLE $occupied.sentinel (value INT)"); execute(s"INSERT INTO $occupied.sentinel VALUES (42)")
      refused(occupied, "namespace-exists-or-raced")
      require(scalar(s"SELECT value FROM $occupied.sentinel") == "42")
      require(scalar(s"SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='$occupied' AND c.relname='schema_metadata'") == "0")
      refused(schema + ";DROP SCHEMA public CASCADE", "invalid-schema-name")
      refused(schema + "_bad_uuid", "invalid-expected-lineage", "1-1-1-1-1")
      require(!exists(schema + "_bad_uuid"))

      val reader = "bootstrap_reader_" + suffix
      val escaped = password.replace("'", "''")
      execute(s"CREATE ROLE $reader LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '$escaped'")
      val authenticated = DriverManager.getConnection(url, reader, password)
      try {
        val q = authenticated.createStatement()
        try {
          q.setQueryTimeout(10); val r = q.executeQuery("SELECT current_user, has_database_privilege(current_user, current_database(), 'CREATE')")
          try { require(r.next() && r.getString(1) == reader && !r.getBoolean(2), "restricted login did not authenticate without schema-create privilege") }
          finally r.close()
        } finally q.close()
      } finally authenticated.close()
      refused(schema + "_noauth", "metadata-initialization-unavailable", user = reader)
      require(!exists(schema + "_noauth"))

      val failed = schema + "_rollback"
      var rolledBack = false
      try MetadataBootstrap.initialize(url, "demo", password, failed, lineage, () => {
        require(!exists(failed), "uncommitted namespace became visible")
        throw new IllegalStateException("injected metadata rollback")
      }) catch { case e: IllegalStateException if e.getMessage == "injected metadata rollback" => rolledBack = true }
      require(rolledBack && !exists(failed), "failed initialization left a namespace")

      val raced = schema + "_race"
      val a = start(raced); val b = start(raced, other) // Both processes start before either is awaited.
      val outcomes = Vector(result(a), result(b))
      require(outcomes.count(_._1 == 0) == 1 && outcomes.count(_._1 == 2) == 1, "competing initializers did not yield one winner")
      val winner = outcomes.find(_._1 == 0).get._2
      val loser = outcomes.find(_._1 == 2).get._2
      require(winner("initialized").bool && !winner("runtimeReady").bool && loser("reason").str == "namespace-exists-or-raced")
      refusals += 1
      require(metadata(raced) == ((1, winner("sourceLineage").str, 1L)))

      val beforeConstraints = metadata(schema)
      Seq((s"INSERT INTO $schema.schema_metadata VALUES (1, '$lineage')", "23505"),
        (s"UPDATE $schema.schema_metadata SET format_version=2", "23514"),
        (s"UPDATE $schema.schema_metadata SET source_lineage=NULL", "23502")).foreach { case (sql, state) =>
        var rejected = false
        try execute(sql) catch { case e: SQLException if e.getSQLState == state => rejected = true }
        require(rejected && metadata(schema) == beforeConstraints, "metadata constraint did not preserve state")
      }
      val (checkedCode, checked) = result(start(schema, mode = "preflight"))
      require(checkedCode == 0 && checked("compatible").bool && !checked("runtimeReady").bool)
      require(metadata(schema) == beforeConstraints)
      ujson.Obj("packagedCliInvocations" -> calls, "initializationRefusals" -> refusals, "successfulInitializations" -> 2,
        "rollbackAfterDdlAndInsert" -> true, "uncommittedNamespaceHidden" -> true, "competingInitializerWinners" -> 1,
        "constraintRefusals" -> 3, "restrictedLoginAuthenticated" -> true, "preflightAccepted" -> true,
        "legacySinkCreated" -> false, "runtimeReady" -> false)
    } finally {
      children.foreach { child => if (child.isAlive) { child.destroyForcibly(); child.waitFor(5, TimeUnit.SECONDS) } }
      admin.close()
    }
  }
}

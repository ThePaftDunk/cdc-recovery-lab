package portfolio.cdc

import java.sql.{Connection, DriverManager, PreparedStatement, SQLException}
import java.util.UUID
import java.util.concurrent.{Callable, Executors, TimeUnit}
import scala.collection.mutable.ArrayBuffer

/** Test-only cutover model, using an actual non-owner login in the runner-owned database. */
private[cdc] object LegacyWriterCutoverProbe {
  def run(url: String, adminUser: String, password: String): ujson.Value = {
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val schema = "cutover_probe_" + suffix
    val legacyRole = "legacy_probe_" + suffix
    val connections = ArrayBuffer.empty[Connection]
    val pool = Executors.newVirtualThreadPerTaskExecutor()
    var legacyWriter: Option[Connection] = None
    def connect(user: String, autoCommit: Boolean): Connection = {
      val db = DriverManager.getConnection(url, user, password); connections += db
      db.setAutoCommit(autoCommit); db.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED); db
    }
    def statement[A](db: Connection, sql: String)(action: PreparedStatement => A): A = {
      val query = db.prepareStatement(sql)
      try { query.setQueryTimeout(20); action(query) } finally query.close()
    }
    def execute(db: Connection, sql: String): Unit = statement(db, sql)(q => { q.execute(); () })
    def scalar(db: Connection, sql: String): String = statement(db, sql) { q =>
      val rows = q.executeQuery()
      try { require(rows.next(), "cutover probe row missing"); rows.getString(1) } finally rows.close()
    }
    def snapshot(db: Connection): (String, Long, Long) = statement(db,
      s"SELECT p.body, c.next_offset, (SELECT count(*) FROM $schema.quarantine) FROM $schema.projection p CROSS JOIN $schema.checkpoint c") { q =>
      val rows = q.executeQuery()
      try { require(rows.next()); val state = (rows.getString(1), rows.getLong(2), rows.getLong(3)); require(!rows.next()); state }
      finally rows.close()
    }
    def rejected(state: String)(action: => Unit): Unit = {
      var denied = false
      try action catch { case error: SQLException if error.getSQLState == state => denied = true }
      require(denied, s"cutover probe expected SQLSTATE $state")
    }
    def deniedWrites(db: Connection): Unit = {
      Seq(s"UPDATE $schema.projection SET body='must-not-apply'",
        s"UPDATE $schema.checkpoint SET next_offset=999",
        s"INSERT INTO $schema.quarantine VALUES (999, 'must-not-apply')").foreach { sql =>
        try rejected("42501")(execute(db, sql)) finally db.rollback()
      }
    }
    try {
      val monitor = connect(adminUser, autoCommit = true)
      execute(monitor, s"CREATE SCHEMA $schema")
      execute(monitor, s"CREATE TABLE $schema.projection (id TEXT PRIMARY KEY, body TEXT NOT NULL)")
      execute(monitor, s"CREATE TABLE $schema.checkpoint (scope TEXT PRIMARY KEY, next_offset BIGINT NOT NULL)")
      execute(monitor, s"CREATE TABLE $schema.quarantine (record_offset BIGINT PRIMARY KEY, reason TEXT NOT NULL)")
      execute(monitor, s"INSERT INTO $schema.projection VALUES ('customer-a', 'initial')")
      execute(monitor, s"INSERT INTO $schema.checkpoint VALUES ('customers-0', 0)")
      // Identifiers are generated hexadecimal names; the credential is escaped and scrubbed by the runner.
      val escapedPassword = password.replace("'", "''")
      execute(monitor, s"CREATE ROLE $legacyRole LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '$escapedPassword'")
      execute(monitor, s"GRANT USAGE ON SCHEMA $schema TO $legacyRole")
      execute(monitor, s"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA $schema TO $legacyRole")
      require(scalar(monitor, s"SELECT NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls) AND NOT EXISTS (SELECT 1 FROM pg_auth_members WHERE member=pg_roles.oid) FROM pg_roles WHERE rolname='$legacyRole'") == "t")
      require(scalar(monitor, s"SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_roles r ON r.oid=c.relowner WHERE n.nspname='$schema' AND r.rolname='$legacyRole'") == "0")

      val legacy = connect(legacyRole, autoCommit = false)
      legacyWriter = Some(legacy)
      val migration = connect(adminUser, autoCommit = false)
      require(scalar(legacy, "SELECT current_user") == legacyRole); legacy.rollback()
      val legacyPid = scalar(legacy, "SELECT pg_backend_pid()").toInt; legacy.rollback()
      val migrationPid = scalar(migration, "SELECT pg_backend_pid()").toInt; migration.rollback()
      execute(legacy, s"UPDATE $schema.projection SET body='legacy-in-flight'")
      execute(legacy, s"UPDATE $schema.checkpoint SET next_offset=1")
      execute(legacy, s"INSERT INTO $schema.quarantine VALUES (0, 'legacy-in-flight')")
      val before = ("initial", 0L, 0L)
      val after = ("legacy-in-flight", 1L, 1L)
      require(snapshot(monitor) == before, "uncommitted legacy writes became visible")

      // This autocommit statement completes while the legacy transaction is still open.
      execute(monitor, s"REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA $schema FROM $legacyRole")
      val barrier = pool.submit(new Callable[(String, Long, Long)] {
        override def call(): (String, Long, Long) = {
          execute(migration, s"LOCK TABLE $schema.projection, $schema.checkpoint, $schema.quarantine IN ACCESS EXCLUSIVE MODE")
          val state = snapshot(migration); migration.commit(); state
        }
      })
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
      var blocked = false
      while (!blocked && System.nanoTime() < deadline) {
        blocked = statement(monitor, "SELECT ? = ANY(pg_blocking_pids(?))") { q =>
          q.setInt(1, legacyPid); q.setInt(2, migrationPid)
          val rows = q.executeQuery(); try { require(rows.next()); rows.getBoolean(1) } finally rows.close()
        }
        if (!blocked) Thread.sleep(50)
      }
      require(blocked && !barrier.isDone, "migration barrier did not wait for the legacy transaction")
      legacy.commit() // Revocation did not undo writes already executed by this transaction.
      require(barrier.get(5, TimeUnit.SECONDS) == after, "barrier missed the final legacy checkpoint")
      require(snapshot(monitor) == after, "legacy transaction did not commit after revocation")
      deniedWrites(legacy)
      require(snapshot(monitor) == after, "existing session changed state after revocation")
      val reconnected = connect(legacyRole, autoCommit = false)
      deniedWrites(reconnected)
      require(snapshot(monitor) == after, "reconnected session changed state after revocation")

      execute(monitor, s"ALTER ROLE $legacyRole NOLOGIN")
      rejected("28000") { val unexpected = DriverManager.getConnection(url, legacyRole, password); unexpected.close() }
      require(scalar(legacy, "SELECT current_user") == legacyRole, "NOLOGIN unexpectedly disconnected the existing session")
      legacy.rollback()
      ujson.Obj("legacyTransactionCommittedAfterRevocation" -> true, "cutoverBarrierWaitedForLegacyTransaction" -> true,
        "barrierObservedNextOffset" -> "1", "existingSessionDmlRejections" -> 3, "reconnectedSessionDmlRejections" -> 3,
        "permissionSqlState" -> "42501", "retiredLoginSqlState" -> "28000", "existingSessionSurvivedNoLogin" -> true,
        "integratedWithWorker" -> false)
    } finally {
      // Release a transaction still holding the barrier before waiting for the migration task.
      legacyWriter.foreach(_.rollback())
      pool.shutdownNow(); pool.awaitTermination(10, TimeUnit.SECONDS)
      connections.reverseIterator.foreach(_.close())
    }
  }
}

package portfolio.cdc

import java.sql.{Connection, DriverManager, PreparedStatement}
import java.util.UUID
import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

/** Test-only SQL model. The production TransactionalSink does not use these epochs. */
private[cdc] object OwnershipEpochProbe {
  private final class StaleToken extends RuntimeException("prototype token is stale")

  def run(url: String, user: String, password: String): ujson.Value = {
    val schema = "epoch_probe_" + UUID.randomUUID().toString.replace("-", "")
    val connections = ArrayBuffer.empty[Connection]
    val pool = Executors.newVirtualThreadPerTaskExecutor()
    val entered = new CountDownLatch(1); val release = new CountDownLatch(1)
    def connect(autoCommit: Boolean): Connection = {
      val db = DriverManager.getConnection(url, user, password); connections += db
      db.setAutoCommit(autoCommit); db.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED); db
    }
    def statement[A](db: Connection, sql: String)(action: PreparedStatement => A): A = {
      val query = db.prepareStatement(sql)
      try { query.setQueryTimeout(20); action(query) } finally query.close()
    }
    def execute(db: Connection, sql: String): Unit = statement(db, sql)(q => { q.execute(); () })
    def number(db: Connection, sql: String): Long = statement(db, sql) { query =>
      val rows = query.executeQuery()
      try { require(rows.next(), "prototype row missing"); rows.getLong(1) } finally rows.close()
    }
    def transaction[A](db: Connection)(action: => A): A = {
      try { val result = action; db.commit(); result }
      catch { case NonFatal(error) => db.rollback(); throw error }
    }
    def claim(db: Connection): Long = transaction(db) {
      number(db, s"UPDATE $schema.authority SET epoch=epoch+1 WHERE scope='customers-0' RETURNING epoch")
    }
    def write(db: Connection, token: Long, body: String, next: Long, beforeCommit: () => Unit = () => ()): Unit = transaction(db) {
      val current = number(db, s"SELECT epoch FROM $schema.authority WHERE scope='customers-0' FOR UPDATE")
      if (token != current) throw new StaleToken
      statement(db, s"UPDATE $schema.projection SET body=? WHERE id='customer-a'") { query =>
        query.setString(1, body); require(query.executeUpdate() == 1)
      }
      statement(db, s"UPDATE $schema.checkpoint SET next_offset=? WHERE scope='customers-0'") { query =>
        query.setLong(1, next); require(query.executeUpdate() == 1)
      }
      beforeCommit()
    }
    def snapshot(db: Connection): (Long, String, Long) = statement(db,
      s"SELECT a.epoch, p.body, c.next_offset FROM $schema.authority a CROSS JOIN $schema.projection p CROSS JOIN $schema.checkpoint c") { query =>
      val rows = query.executeQuery()
      try { require(rows.next()); val result = (rows.getLong(1), rows.getString(2), rows.getLong(3)); require(!rows.next()); result }
      finally rows.close()
    }
    def denied(db: Connection, token: Long): Unit = {
      var rejected = false
      try write(db, token, "must-not-apply", 999L) catch { case _: StaleToken => rejected = true }
      require(rejected, "prototype accepted a revoked token")
    }
    try {
      val monitor = connect(autoCommit = true)
      execute(monitor, s"CREATE SCHEMA $schema")
      execute(monitor, s"CREATE TABLE $schema.authority (scope TEXT PRIMARY KEY, epoch BIGINT NOT NULL)")
      execute(monitor, s"CREATE TABLE $schema.projection (id TEXT PRIMARY KEY, body TEXT NOT NULL)")
      execute(monitor, s"CREATE TABLE $schema.checkpoint (scope TEXT PRIMARY KEY, next_offset BIGINT NOT NULL)")
      execute(monitor, s"INSERT INTO $schema.authority VALUES ('customers-0', 0)")
      execute(monitor, s"INSERT INTO $schema.projection VALUES ('customer-a', 'initial')")
      execute(monitor, s"INSERT INTO $schema.checkpoint VALUES ('customers-0', 0)")
      val writer = connect(autoCommit = false); val claimant = connect(autoCommit = false)
      val writerPid = number(writer, "SELECT pg_backend_pid()").toInt; writer.rollback()
      val claimantPid = number(claimant, "SELECT pg_backend_pid()").toInt; claimant.rollback()
      val first = claim(writer); require(first == 1L)
      write(writer, first, "owner-1", 1L)
      require(snapshot(monitor) == ((1L, "owner-1", 1L)))
      val second = claim(claimant); require(second == 2L)
      denied(writer, first)
      require(snapshot(monitor) == ((2L, "owner-1", 1L)), "stale write changed projection/checkpoint")
      write(writer, second, "owner-2", 2L)
      var rolledBack = false
      try write(writer, second, "must-rollback", 999L, () => throw new IllegalStateException("injected prototype rollback"))
      catch { case error: IllegalStateException if error.getMessage == "injected prototype rollback" => rolledBack = true }
      require(rolledBack && snapshot(monitor) == ((2L, "owner-2", 2L)), "guarded transaction did not roll back atomically")

      val writing = pool.submit(new Callable[Unit] {
        override def call(): Unit = write(writer, second, "in-flight", 3L, () => {
          entered.countDown(); require(release.await(30, TimeUnit.SECONDS), "prototype writer release timed out")
        })
      })
      require(entered.await(5, TimeUnit.SECONDS), "prototype writer did not acquire the authority lock")
      val claiming = pool.submit(new Callable[Long] { override def call(): Long = claim(claimant) })
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
      var blocked = false
      while (!blocked && System.nanoTime() < deadline) {
        blocked = statement(monitor, "SELECT ? = ANY(pg_blocking_pids(?))") { query =>
          query.setInt(1, writerPid); query.setInt(2, claimantPid)
          val rows = query.executeQuery(); try { require(rows.next()); rows.getBoolean(1) } finally rows.close()
        }
        if (!blocked) Thread.sleep(50)
      }
      require(blocked && !claiming.isDone, "new claim bypassed an in-flight guarded transaction")
      require(snapshot(monitor) == ((2L, "owner-2", 2L)), "uncommitted prototype state became visible")
      release.countDown()
      writing.get(5, TimeUnit.SECONDS)
      val third = claiming.get(5, TimeUnit.SECONDS); require(third == 3L)
      require(snapshot(monitor) == ((3L, "in-flight", 3L)), "in-flight write did not commit before the new claim")
      denied(writer, second)
      require(snapshot(monitor) == ((3L, "in-flight", 3L)), "revoked token mutated state after claim completion")
      write(claimant, third, "owner-3", 4L)
      require(snapshot(monitor) == ((3L, "owner-3", 4L)))
      ujson.Obj("epochs" -> ujson.Arr("1", "2", "3"), "staleWritesRejected" -> 2, "atomicRollback" -> true,
        "claimBlockedByInFlightWrite" -> true, "inFlightWriteCommittedBeforeClaim" -> true,
        "finalNextOffset" -> "4", "integratedWithWorker" -> false)
    } finally {
      release.countDown(); pool.shutdownNow(); pool.awaitTermination(10, TimeUnit.SECONDS)
      connections.reverseIterator.foreach(_.close())
    }
  }
}

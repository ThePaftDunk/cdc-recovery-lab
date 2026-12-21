package portfolio.cdc

import java.sql.SQLException
import scala.util.control.NonFatal

/** Explicit metadata-only initialization. Existing namespaces are never adopted or altered. */
object MetadataBootstrap {
  private[cdc] def initialize(url: String, user: String, password: String, schema: String, sourceLineage: String,
      beforeCommit: () => Unit = () => ()): ujson.Value = {
    val lineage = MetadataPreflight.target(url, schema, sourceLineage)
    try {
      val db = MetadataPreflight.connect(url, user, password)
      def execute(sql: String): Unit = {
        val q = db.createStatement()
        try { q.setQueryTimeout(5); q.execute(sql); () } finally q.close()
      }
      try {
        db.setAutoCommit(false)
        try {
          // Let PostgreSQL arbitrate creation. No preceding existence check or IF NOT EXISTS fallback.
          execute(s"""CREATE SCHEMA "$schema" """)
          execute(s"""CREATE TABLE "$schema".schema_metadata (format_version INTEGER NOT NULL CHECK (format_version=1), source_lineage UUID NOT NULL)""")
          execute(s"""CREATE UNIQUE INDEX schema_metadata_singleton ON "$schema".schema_metadata ((true))""")
          val insert = db.prepareStatement(s"""INSERT INTO "$schema".schema_metadata VALUES (1, ?)""")
          try { insert.setQueryTimeout(5); insert.setObject(1, lineage); require(insert.executeUpdate() == 1) } finally insert.close()
          beforeCommit() // Test hook after all DDL/data writes, before publishing the transaction.
          db.commit()
          ujson.Obj("check" -> "managed-metadata-initialization", "initialized" -> true, "sourceLineage" -> lineage.toString,
            "metadataFormat" -> 1, "runtimeReady" -> false)
        } catch { case NonFatal(error) => db.rollback(); throw error }
      } finally db.close()
    } catch {
      case error: SQLException =>
        val reason = if (Set("42P06", "23505").contains(error.getSQLState)) "namespace-exists-or-raced" else "metadata-initialization-unavailable"
        throw new MetadataPreflight.Refused(reason)
    }
  }

  def cli(args: Array[String]): Int = {
    try {
      if (args.length != 2) throw new MetadataPreflight.Refused("usage-init-metadata-schema-lineage")
      val url = sys.env.getOrElse("JDBC_URL", throw new MetadataPreflight.Refused("postgresql-url-required"))
      val result = initialize(url, sys.env.getOrElse("DB_USER", ""), sys.env.getOrElse("DB_PASSWORD", ""), args(0), args(1))
      println(result.render()); 0
    } catch {
      case error: MetadataPreflight.Refused =>
        System.err.println(ujson.Obj("check" -> "managed-metadata-initialization", "initialized" -> false, "reason" -> error.reason).render())
        2
    }
  }
}

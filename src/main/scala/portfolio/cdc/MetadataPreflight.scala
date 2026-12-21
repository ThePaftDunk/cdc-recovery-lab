package portfolio.cdc

import java.sql.{Connection, DriverManager, SQLException}
import java.util.{Properties, UUID}

/** Read-only metadata diagnostic. It neither migrates a sink nor enables the epoch protocol. */
object MetadataPreflight {
  final class Refused(val reason: String) extends RuntimeException(reason)
  private def refuse(reason: String): Nothing = throw new Refused(reason)
  private def lineage(value: String): Option[UUID] = {
    if (value == null || !value.matches("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")) None
    else Some(UUID.fromString(value))
  }

  private[cdc] def target(url: String, schema: String, expectedLineage: String): UUID = {
    if (!schema.matches("[a-z][a-z0-9_]{0,62}")) refuse("invalid-schema-name")
    val expected = lineage(expectedLineage).getOrElse(refuse("invalid-expected-lineage"))
    if (!url.startsWith("jdbc:postgresql:")) refuse("postgresql-url-required")
    expected
  }

  private[cdc] def connect(url: String, user: String, password: String): Connection = {
    val properties = new Properties()
    properties.setProperty("user", user); properties.setProperty("password", password)
    properties.setProperty("connectTimeout", "3"); properties.setProperty("socketTimeout", "10")
    Class.forName("org.postgresql.Driver")
    DriverManager.getConnection(url, properties)
  }

  def check(url: String, user: String, password: String, schema: String, expectedLineage: String): ujson.Value = {
    val expected = target(url, schema, expectedLineage)
    try {
      val db = connect(url, user, password)
      try {
        db.setAutoCommit(false); db.setReadOnly(true)
        val mode = db.createStatement()
        try { mode.setQueryTimeout(5); mode.execute("SET TRANSACTION READ ONLY"); () } finally mode.close()
        val query = db.prepareStatement(s"""SELECT format_version, source_lineage FROM "$schema".schema_metadata LIMIT 2""")
        try {
          query.setQueryTimeout(5)
          val rows = query.executeQuery()
          try {
            if (!rows.next()) refuse("metadata-row-count")
            val format = rows.getString(1); val actualLineage = rows.getString(2)
            if (rows.next()) refuse("metadata-row-count")
            if (format != "1") refuse("unsupported-metadata-format")
            if (!lineage(actualLineage).contains(expected)) refuse("lineage-mismatch")
            ujson.Obj("check" -> "managed-schema-metadata", "compatible" -> true,
              "metadataFormat" -> 1, "sourceLineage" -> expected.toString, "runtimeReady" -> false)
          } finally rows.close()
        } finally query.close()
      } finally { try db.rollback() finally db.close() }
    } catch { case _: SQLException => refuse("metadata-unavailable") }
  }

  def cli(args: Array[String]): Int = {
    try {
      if (args.length != 2) refuse("usage-preflight-schema-lineage")
      val url = sys.env.getOrElse("JDBC_URL", refuse("postgresql-url-required"))
      val result = check(url, sys.env.getOrElse("DB_USER", ""), sys.env.getOrElse("DB_PASSWORD", ""), args(0), args(1))
      println(result.render()); 0
    } catch {
      case error: Refused =>
        // JDBC exception text can contain connection details; emit only controlled reason codes.
        System.err.println(ujson.Obj("check" -> "managed-schema-metadata", "compatible" -> false, "reason" -> error.reason).render())
        2
    }
  }
}

package com.scalar.db.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Temporary check: does a scan on one connection miss a row that another connection has just
 * upserted (or still return a row that it has just deleted) on YugabyteDB? It uses plain JDBC, the
 * statement shapes of the JDBC adapter (an upsert in autocommit, and a read-only scan with ORDER BY
 * and LIMIT in autocommit), and a table with and without a secondary index.
 */
class YugabyteReverseScanVisibilityCheck {
  private static final int ITERATIONS = Integer.getInteger("scalardb.diag.jdbc_iterations", 5000);
  private static final int READERS = 4;

  @Test
  void check() throws SQLException {
    String url = System.getProperty("scalardb.jdbc.url");
    String username = System.getProperty("scalardb.jdbc.username");
    String password = System.getProperty("scalardb.jdbc.password");
    int anomalies = 0;
    try (Connection admin = DriverManager.getConnection(url, username, password);
        Connection writer = DriverManager.getConnection(url, username, password)) {
      List<Connection> readers = new ArrayList<>();
      try {
        for (int i = 0; i < READERS; i++) {
          Connection reader = DriverManager.getConnection(url, username, password);
          reader.setReadOnly(true);
          readers.add(reader);
        }
        try (Statement statement = admin.createStatement()) {
          statement.execute("CREATE SCHEMA IF NOT EXISTS diag_ns");
        }
        for (boolean withIndex : new boolean[] {true, false}) {
          for (boolean descending : new boolean[] {true, false}) {
            anomalies += run(admin, writer, readers, withIndex, descending);
          }
        }
        try (Statement statement = admin.createStatement()) {
          statement.execute("DROP SCHEMA diag_ns CASCADE");
        }
      } finally {
        for (Connection reader : readers) {
          reader.close();
        }
      }
    }
    assertThat(anomalies).isZero();
  }

  private int run(
      Connection admin,
      Connection writer,
      List<Connection> readers,
      boolean withIndex,
      boolean descending)
      throws SQLException {
    String table = "diag_ns.t_" + (withIndex ? "index" : "noindex");
    try (Statement statement = admin.createStatement()) {
      statement.execute("DROP TABLE IF EXISTS " + table);
      statement.execute("CREATE TABLE " + table + " (k1 INT, k2 INT, v INT, PRIMARY KEY (k1, k2))");
      if (withIndex) {
        statement.execute("CREATE INDEX ON " + table + " (v)");
      }
      statement.execute("INSERT INTO " + table + " VALUES (0, 0, 0), (0, 1, 0), (0, 2, 0)");
    }
    // The new row is the first one in the order of the scan
    int key = descending ? 3 : -1;
    String select =
        "SELECT k2, v FROM "
            + table
            + " WHERE k1 = ? ORDER BY k2 "
            + (descending ? "DESC" : "ASC")
            + " LIMIT 2";
    int missedUpserts = 0;
    int sawDeletes = 0;
    String firstAnomaly = null;
    try (PreparedStatement upsert =
            writer.prepareStatement(
                "INSERT INTO "
                    + table
                    + " (k1, k2, v) VALUES (?, ?, ?) ON CONFLICT (k1, k2) DO UPDATE SET v ="
                    + " excluded.v");
        PreparedStatement delete =
            writer.prepareStatement("DELETE FROM " + table + " WHERE k1 = ? AND k2 = ?")) {
      for (int i = 0; i < ITERATIONS; i++) {
        upsert.setInt(1, 0);
        upsert.setInt(2, key);
        upsert.setInt(3, i + 1);
        upsert.executeUpdate();
        String afterUpsert = read(readers.get(i % READERS), select);
        if (!afterUpsert.startsWith(key + "/" + (i + 1) + " ")) {
          missedUpserts++;
          if (firstAnomaly == null) {
            firstAnomaly = "iteration " + i + " after upsert: " + afterUpsert;
          }
        }
        delete.setInt(1, 0);
        delete.setInt(2, key);
        delete.executeUpdate();
        String afterDelete = read(readers.get((i + 1) % READERS), select);
        if (afterDelete.startsWith(key + "/")) {
          sawDeletes++;
          if (firstAnomaly == null) {
            firstAnomaly = "iteration " + i + " after delete: " + afterDelete;
          }
        }
      }
    }
    System.out.println(
        "DIAG-JDBC table="
            + table
            + " order="
            + (descending ? "DESC" : "ASC")
            + " iterations="
            + ITERATIONS
            + " missedUpserts="
            + missedUpserts
            + " sawDeletes="
            + sawDeletes
            + (firstAnomaly == null ? "" : " first=" + firstAnomaly));
    return missedUpserts + sawDeletes;
  }

  private static String read(Connection reader, String select) throws SQLException {
    try (PreparedStatement statement = reader.prepareStatement(select)) {
      statement.setFetchSize(10);
      statement.setInt(1, 0);
      StringBuilder rows = new StringBuilder();
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          rows.append(resultSet.getInt(1)).append('/').append(resultSet.getInt(2)).append(' ');
        }
      }
      return rows.toString();
    }
  }
}

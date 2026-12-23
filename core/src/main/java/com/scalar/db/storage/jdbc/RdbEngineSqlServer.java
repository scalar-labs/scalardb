package com.scalar.db.storage.jdbc;

import com.google.common.collect.ImmutableMap;
import com.scalar.db.api.LikeExpression;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.common.CoreError;
import com.scalar.db.io.DataType;
import com.scalar.db.io.TimestampTZColumn;
import com.scalar.db.storage.jdbc.query.MergeQuery;
import com.scalar.db.storage.jdbc.query.SelectQuery;
import com.scalar.db.storage.jdbc.query.SelectWithTop;
import com.scalar.db.storage.jdbc.query.UpsertQuery;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.Connection;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class RdbEngineSqlServer extends AbstractRdbEngine {
  private static final Logger logger = LoggerFactory.getLogger(RdbEngineSqlServer.class);
  private final RdbEngineTimeTypeSqlServer timeTypeEngine;

  RdbEngineSqlServer() {
    timeTypeEngine = new RdbEngineTimeTypeSqlServer();
  }

  @Override
  public String[] createSchemaSqls(String fullSchema) {
    return new String[] {"CREATE SCHEMA " + enclose(fullSchema)};
  }

  @Override
  public String[] createSchemaIfNotExistsSqls(String fullSchema) {
    return createSchemaSqls(fullSchema);
  }

  @Override
  public String createTableInternalPrimaryKeyClause(
      boolean hasDescClusteringOrder, TableMetadata metadata) {
    if (hasDescClusteringOrder) {
      return "PRIMARY KEY ("
          + Stream.concat(
                  metadata.getPartitionKeyNames().stream().map(c -> enclose(c) + " ASC"),
                  metadata.getClusteringKeyNames().stream()
                      .map(c -> enclose(c) + " " + metadata.getClusteringOrder(c)))
              .collect(Collectors.joining(","))
          + "))";
    } else {
      return "PRIMARY KEY ("
          + Stream.concat(
                  metadata.getPartitionKeyNames().stream(),
                  metadata.getClusteringKeyNames().stream())
              .map(this::enclose)
              .collect(Collectors.joining(","))
          + "))";
    }
  }

  @Override
  public String[] createTableInternalSqlsAfterCreateTable(
      boolean hasDifferentClusteringOrders,
      String schema,
      String table,
      TableMetadata metadata,
      boolean ifNotExists) {
    // do nothing
    return new String[0];
  }

  @Override
  public String tryAddIfNotExistsToCreateTableSql(String createTableSql) {
    return createTableSql;
  }

  @Override
  public boolean isDuplicateSchemaError(SQLException e) {
    // 2714: There is already an object named '%.*ls' in the database.
    return e.getErrorCode() == 2714;
  }

  @Override
  public String deleteMetadataSchemaSql(String metadataSchema) {
    return "DROP SCHEMA " + enclose(metadataSchema);
  }

  @Override
  public String dropNamespaceSql(String namespace) {
    return "DROP SCHEMA " + enclose(namespace);
  }

  @Override
  public String renameColumnSql(
      String namespace,
      String table,
      String oldColumnName,
      String newColumnName,
      String columnDefinition) {
    return "EXEC sp_rename '"
        + encloseFullTableName(namespace, table)
        + "."
        + enclose(oldColumnName)
        + "', '"
        + newColumnName
        + "', 'COLUMN'";
  }

  @Override
  public String renameTableSql(String namespace, String oldTableName, String newTableName) {
    return "EXEC sp_rename '"
        + encloseFullTableName(namespace, oldTableName)
        + "', '"
        + newTableName
        + "'";
  }

  @Override
  public String[] alterColumnTypeSql(
      String namespace, String table, String columnName, String columnDefinition) {
    return new String[] {
      "ALTER TABLE "
          + encloseFullTableName(namespace, table)
          + " ALTER COLUMN "
          + enclose(columnName)
          + " "
          + columnDefinition
    };
  }

  @Override
  public String internalTableExistsCheckSql() {
    return "SELECT 1 FROM INFORMATION_SCHEMA.TABLES" + " WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
  }

  @Override
  public String dropIndexSql(String schema, String table, String indexName) {
    return "DROP INDEX " + enclose(indexName) + " ON " + encloseFullTableName(schema, table);
  }

  @Override
  public boolean requiresExplicitDropIndexBeforeDropColumn() {
    return true;
  }

  @Override
  public String[] renameIndexSqls(
      String schema, String table, String column, String oldIndexName, String newIndexName) {
    return new String[] {
      "EXEC sp_rename '"
          + encloseFullTableName(schema, table)
          + "."
          + enclose(oldIndexName)
          + "', '"
          + newIndexName
          + "', 'INDEX'"
    };
  }

  @Override
  public boolean isDuplicateTableError(SQLException e) {
    // Error code: 2714
    // Message: There is already an object named '%.*ls' in the database.
    return e.getErrorCode() == 2714;
  }

  @Override
  public boolean isDuplicateKeyError(SQLException e) {
    if (e.getSQLState() == null) {
      return false;
    }

    // SQL state: 23000
    // Message: Integrity constraint violation
    return e.getSQLState().equals("23000");
  }

  @Override
  public boolean isConflict(SQLException e) {
    // Error code: 1205
    // Message: Transaction (Process ID %d) was deadlocked on %.*ls resources with another process
    // and has been chosen as the deadlock victim. Rerun the transaction.
    return e.getErrorCode() == 1205;
  }

  @Override
  public boolean isUndefinedIndexError(SQLException e) {
    // Error code: 3701
    // Message: Cannot drop the index '%.*ls', because it does not exist or you do not have
    // permission.

    // Error code: 15248
    // Message: Either the parameter @objname is ambiguous or the claimed @objtype (INDEX) is wrong.
    // (Returned by sp_rename when the index does not exist)

    return e.getErrorCode() == 3701 || e.getErrorCode() == 15248;
  }

  @Override
  public boolean isDuplicateIndexError(SQLException e) {
    // https://learn.microsoft.com/en-us/sql/relational-databases/errors-events/database-engine-events-and-errors-1000-to-1999?view=sql-server-ver16
    // Error code: 1913
    // Message: The operation failed because an index or statistics with name '%.*ls' already exists
    // on %S_MSG '%.*ls'.
    return e.getErrorCode() == 1913;
  }

  @Override
  public String enclose(String name) {
    return "[" + name + "]";
  }

  @Override
  public SelectQuery buildSelectWithLimitQuery(SelectQuery.Builder builder, int limit) {
    return new SelectWithTop(builder, limit);
  }

  @Override
  public UpsertQuery buildUpsertQuery(UpsertQuery.Builder builder) {
    return new MergeQuery(builder, null, true);
  }

  @Override
  public int getMaxRowsOfMultiRowInsert(int parametersPerRow) {
    // SQL Server allows at most 1,000 rows in an INSERT statement with VALUES and 2,100 parameters
    // in a request, 2 of which the JDBC driver uses
    return Math.min(1000, 2098 / parametersPerRow);
  }

  @Override
  public String getDataTypeForEngine(DataType scalarDbDataType) {
    switch (scalarDbDataType) {
      case BIGINT:
        return "BIGINT";
      case BLOB:
        return "VARBINARY(8000)";
      case BOOLEAN:
        return "BIT";
      case DOUBLE:
        return "FLOAT";
      case FLOAT:
        return "FLOAT(24)";
      case INT:
        return "INT";
      case TEXT:
        return "VARCHAR(8000)";
      case DATE:
        return "DATE";
      case TIME:
        return "TIME(6)";
      case TIMESTAMP:
        return "DATETIME2(3)";
      case TIMESTAMPTZ:
        return "DATETIMEOFFSET(3)";
      default:
        throw new AssertionError();
    }
  }

  @Override
  @Nullable
  public String getDataTypeForKey(DataType dataType) {
    // SQL Server does not require any change in column data types when making indices.
    return null;
  }

  @Override
  DataType getDataTypeForScalarDbInternal(
      JDBCType type,
      String typeName,
      int columnSize,
      int digits,
      String columnDescription,
      DataType overrideDataType) {
    switch (type) {
      case BIT:
        if (columnSize != 1) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_WITH_SIZE_NOT_SUPPORTED.buildMessage(
                  typeName, columnSize, columnDescription));
        }
        return DataType.BOOLEAN;
      case TINYINT:
      case SMALLINT:
        logger.info(
            "Data type larger than that of underlying database is assigned: {} ({} to INT)",
            columnDescription,
            typeName);
        return DataType.INT;
      case INTEGER:
        return DataType.INT;
      case BIGINT:
        logger.warn(
            "Data type that may be smaller than that of underlying database is assigned: {} (SQL Server {} to ScalarDB BIGINT)",
            columnDescription,
            typeName);
        return DataType.BIGINT;
      case REAL:
        return DataType.FLOAT;
      case DOUBLE:
        return DataType.DOUBLE;
      case NCHAR:
      case NVARCHAR:
        // Ordered by UTF-16 code unit, which breaks the code point order of TEXT
        throw new IllegalArgumentException(
            CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                typeName, columnDescription));
      case CHAR:
      case VARCHAR:
        if (typeName.equalsIgnoreCase("uniqueidentifier")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        logger.info(
            "Data type larger than that of underlying database is assigned: {} ({} to TEXT)",
            columnDescription,
            typeName);
        return DataType.TEXT;
      case LONGVARCHAR:
      case LONGNVARCHAR:
        // text and ntext cannot use a UTF-8 collation, and xml is not a text type
        throw new IllegalArgumentException(
            CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                typeName, columnDescription));
      case BINARY:
      case VARBINARY:
        if (!typeName.equalsIgnoreCase("binary") && !typeName.equalsIgnoreCase("varbinary")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        if (columnSize < Integer.MAX_VALUE) {
          logger.info(
              "Data type larger than that of underlying database is assigned: {} ({} to BLOB)",
              columnDescription,
              typeName);
        }
        return DataType.BLOB;
      case LONGVARBINARY:
        return DataType.BLOB;
      case DATE:
        return DataType.DATE;
      case TIME:
        return DataType.TIME;
      case TIMESTAMP:
        return DataType.TIMESTAMP;
      case OTHER:
        if (!typeName.equalsIgnoreCase("datetimeoffset")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        return DataType.TIMESTAMPTZ;
      default:
        throw new IllegalArgumentException(
            CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                typeName, columnDescription));
    }
  }

  @Override
  public int getSqlTypes(DataType dataType) {
    switch (dataType) {
      case BOOLEAN:
        return Types.BOOLEAN;
      case INT:
        return Types.INTEGER;
      case BIGINT:
        return Types.BIGINT;
      case FLOAT:
        return Types.FLOAT;
      case DOUBLE:
        return Types.DOUBLE;
      case TEXT:
        return Types.VARCHAR;
      case BLOB:
        return Types.BLOB;
      case DATE:
        return Types.DATE;
      case TIME:
        return Types.TIME;
      case TIMESTAMP:
        return Types.TIMESTAMP;
      case TIMESTAMPTZ:
        return microsoft.sql.Types.DATETIMEOFFSET;
      default:
        throw new AssertionError();
    }
  }

  @Override
  public String getBinaryTextCollationClause() {
    return "COLLATE Latin1_General_100_BIN2_UTF8";
  }

  @SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION")
  @Override
  public Map<String, TextColumnCollation> getTextColumnCollations(
      Connection connection, String namespace, String table) throws SQLException {
    String sql =
        "SELECT c.name, c.collation_name, TYPE_NAME(c.user_type_id),"
            + " COLLATIONPROPERTY(c.collation_name, 'CodePage')"
            + " FROM sys.columns c"
            + " JOIN sys.objects o ON c.object_id = o.object_id"
            + " JOIN sys.schemas s ON o.schema_id = s.schema_id"
            + " WHERE s.name = ? AND o.name = ? AND c.collation_name IS NOT NULL";
    try (PreparedStatement ps = connection.prepareStatement(sql)) {
      ps.setString(1, namespace);
      ps.setString(2, table);
      try (ResultSet rs = ps.executeQuery()) {
        Map<String, TextColumnCollation> collations = new LinkedHashMap<>();
        while (rs.next()) {
          String type = rs.getString(3);
          int codePage = rs.getInt(4);
          String charset;
          if (type.equals("nchar") || type.equals("nvarchar") || type.equals("ntext")) {
            charset = "UTF-16";
          } else {
            charset = codePage == 65001 ? "UTF-8" : "CP" + codePage;
          }
          collations.put(rs.getString(1), new TextColumnCollation(rs.getString(2), charset));
        }
        return collations;
      }
    }
  }

  @SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION")
  @Override
  public List<DatabaseTextIssue> getDatabaseTextIssues(Connection connection) throws SQLException {
    String sql =
        "SELECT COLLATIONPROPERTY(CONVERT(NVARCHAR(128),"
            + " DATABASEPROPERTYEX(DB_NAME(), 'Collation')), 'CodePage')";
    try (Statement stmt = connection.createStatement();
        ResultSet rs = stmt.executeQuery(sql)) {
      if (rs.next()) {
        int codePage = rs.getInt(1);
        return codePage == 65001
            ? Collections.emptyList()
            : Collections.singletonList(
                new DatabaseTextIssue(
                    "CP" + codePage, DatabaseTextIssue.Kind.PARTIAL_CHARACTER_SET));
      }
      return Collections.emptyList();
    }
  }

  @Override
  public String getCollationClause(TextColumnCollation collation) {
    return "COLLATE " + collation.getCollation();
  }

  @Override
  public TextColumnCollationKind classify(TextColumnCollation collation) {
    return TextColumnCollationKind.of(
        isFullUnicodeCharset(collation), isBinaryCollation(collation));
  }

  private boolean isBinaryCollation(TextColumnCollation collation) {
    return collation.getCollation().toUpperCase(Locale.ROOT).contains("_BIN2");
  }

  private boolean isFullUnicodeCharset(TextColumnCollation collation) {
    return "UTF-8".equals(collation.getCharset());
  }

  // With sendStringParametersAsUnicode set to false, the driver encodes String parameters in the
  // code page of the database default collation, so an imported column with a UTF-8 collation
  // still receives values through that code page
  @Override
  public boolean checksDatabaseEncodingOnImport() {
    return true;
  }

  @Override
  public String getTextType(int charLength, boolean isKey) {
    return String.format("VARCHAR(%s)", charLength);
  }

  @Override
  public String computeBooleanValue(boolean value) {
    return value ? "1" : "0";
  }

  @Override
  public String getDriverClassName() {
    return com.microsoft.sqlserver.jdbc.SQLServerDriver.class.getName();
  }

  @Override
  public String getPattern(LikeExpression likeExpression) {
    String escape = likeExpression.getEscape();
    String pattern = likeExpression.getTextValue();
    if (escape.isEmpty()) {
      // Even if users do not want to use escape character in ScalarDB (i.e., specifying "" for
      // escape character rather than omitting it), we need to add an implicit escape character to
      // escape SQL server specific escape characters ("[" and "]") because it always works even
      // without specifying the escape clause. We use "\" as the implicit escape character, so we
      // also need to escape it to achieve the user's original intention (i.e., no escape).
      return pattern.replaceAll("[\\[\\]\\\\]", "\\\\$0");
    } else {
      // Only escape SQL server specific escape characters ("[" and "]") with the specified escape.
      return pattern.replaceAll(
          "[\\[\\]]", String.format("%s$0", escape.equals("\\") ? "\\\\" : escape));
    }
  }

  @Override
  public String getEscape(LikeExpression likeExpression) {
    String escape = likeExpression.getEscape();
    return escape.isEmpty() ? "\\" : escape;
  }

  @Override
  public String tryAddIfNotExistsToCreateIndexSql(String createIndexSql) {
    return createIndexSql;
  }

  @Override
  public Map<String, String> getConnectionProperties(JdbcConfig config) {
    // Needed to keep the microsecond precision when sending the value of ScalarDB TIME type.
    // It is being considered setting to it to false by default in a future driver release.
    return ImmutableMap.of(
        "sendTimeAsDatetime",
        "false",
        // The driver sends String parameters as NVARCHAR by default, and SQL Server then compares
        // a VARCHAR column against them in UTF-16 code unit order, which breaks range scans.
        "sendStringParametersAsUnicode",
        "false",
        // With the bulk copy API, the exception for a batch of INSERTs has no SQL state, no error
        // code, and no cause, so duplicate key errors and conflicts can't be detected.
        "useBulkCopyForBatchInsert",
        "false");
  }

  @Override
  public RdbEngineTimeTypeStrategy<String, LocalTime, String, String> getTimeTypeStrategy() {
    return timeTypeEngine;
  }

  @Override
  public String getProjectionsSqlForSelectQuery(
      TableMetadata metadata, List<String> originalProjections) {
    // When selecting a TIMESTAMPTZ column, special handling is required. See
    // RdbEngineSqlServer#getProjection().
    if (originalProjections.isEmpty()
        && !metadata.getColumnDataTypes().containsValue(DataType.TIMESTAMPTZ)) {
      return "*";
    }
    Collection<String> projections =
        originalProjections.isEmpty() ? metadata.getColumnNames() : originalProjections;

    return projections.stream()
        .map(columnName -> getProjection(columnName, metadata.getColumnDataType(columnName)))
        .collect(Collectors.joining(","));
  }

  private String getProjection(String columnName, DataType dataType) {
    if (dataType == DataType.TIMESTAMPTZ) {
      // The driver decodes DATETIMEOFFSET values with a Julian-Gregorian hybrid calendar, which
      // shifts the dates between October 5, 1582, and October 14, 1582, by 10 days. DATETIME2
      // values are decoded with the proleptic Gregorian calendar, so we read the value as a UTC
      // DATETIME2. An imported DATETIMEOFFSET column can have up to 7 fractional digits, and a
      // narrower DATETIME2 would round them.
      return "CAST(SWITCHOFFSET("
          + enclose(columnName)
          + ", '+00:00') AS DATETIME2(7)) AS "
          + enclose(columnName);
    }
    return enclose(columnName);
  }

  @Override
  public String getOrderingColumnSql(String schema, String table, String columnName) {
    // ORDER BY resolves an unqualified name to the select list alias, which is a cast expression
    // for TIMESTAMPTZ columns (see getProjection()). Ordering by the expression prevents using the
    // index order, so qualify the name to bind it to the table column.
    return enclose(table) + "." + enclose(columnName);
  }

  @Override
  public TimestampTZColumn parseTimestampTZColumn(ResultSet resultSet, String columnName)
      throws SQLException {
    LocalDateTime utcDateTime = resultSet.getObject(columnName, LocalDateTime.class);
    if (utcDateTime == null) {
      return TimestampTZColumn.ofNull(columnName);
    }
    return TimestampTZColumn.ofStrict(columnName, utcDateTime.toInstant(ZoneOffset.UTC));
  }

  @Override
  public String getTableNamesInNamespaceSql() {
    return "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ?";
  }

  @Override
  public int getMinimumIsolationLevelForConsistentVirtualTableRead() {
    // In SQL Server, REPEATABLE READ or higher isolation level guarantees consistent reads
    return Connection.TRANSACTION_REPEATABLE_READ;
  }
}

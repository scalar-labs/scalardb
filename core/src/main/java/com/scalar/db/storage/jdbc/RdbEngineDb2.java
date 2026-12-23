package com.scalar.db.storage.jdbc;

import static com.scalar.db.storage.jdbc.JdbcUtils.shortenIndexNameIfNeeded;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.ibm.db2.jcc.DB2BaseDataSource;
import com.scalar.db.api.LikeExpression;
import com.scalar.db.api.Scan.Ordering;
import com.scalar.db.api.ScanAll;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.common.CoreError;
import com.scalar.db.io.DataType;
import com.scalar.db.io.DateColumn;
import com.scalar.db.io.TimeColumn;
import com.scalar.db.io.TimestampColumn;
import com.scalar.db.io.TimestampTZColumn;
import com.scalar.db.storage.jdbc.query.MergeQuery;
import com.scalar.db.storage.jdbc.query.SelectQuery;
import com.scalar.db.storage.jdbc.query.SelectWithLimitQuery;
import com.scalar.db.storage.jdbc.query.UpsertQuery;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.Connection;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class RdbEngineDb2 extends AbstractRdbEngine {
  private static final Logger logger = LoggerFactory.getLogger(RdbEngineDb2.class);
  private static final String CLUSTERING_ORDER_INDEX_NAME_PREFIX = "index_clustering_order_";
  private final RdbEngineTimeTypeDb2 timeTypeEngine;
  // Db2 fixes both settings at CREATE DATABASE, so one read serves the engine's lifetime
  @Nullable private volatile Map<String, String> databaseSettings;
  private final String keyColumnSize;

  public RdbEngineDb2(JdbcConfig config) {
    timeTypeEngine = new RdbEngineTimeTypeDb2(config);
    keyColumnSize = String.valueOf(config.getDb2VariableKeyColumnSize());
  }

  @VisibleForTesting
  RdbEngineDb2() {
    timeTypeEngine = null;
    keyColumnSize = String.valueOf(JdbcConfig.DEFAULT_VARIABLE_KEY_COLUMN_SIZE);
  }

  @Override
  public String getDriverClassName() {
    return com.ibm.db2.jcc.DB2Driver.class.getName();
  }

  @Override
  public String getDataTypeForEngine(DataType scalarDbDataType) {
    switch (scalarDbDataType) {
      case BIGINT:
        return "BIGINT";
      case BLOB:
        return "BLOB(2G)";
      case BOOLEAN:
        return "BOOLEAN";
      case FLOAT:
        return "REAL";
      case DOUBLE:
        return "DOUBLE";
      case INT:
        return "INT";
      case TEXT:
        return "VARCHAR(32672)";
      case DATE:
        return "DATE";
      case TIME:
        return "TIMESTAMP(6)";
      case TIMESTAMP:
      case TIMESTAMPTZ:
        return "TIMESTAMP(3)";
      default:
        throw new AssertionError();
    }
  }

  @Override
  DataType getDataTypeForScalarDbInternal(
      JDBCType type,
      String typeName,
      int columnSize,
      int digits,
      String columnDescription,
      @Nullable DataType overrideDataType) {
    switch (type) {
      case BOOLEAN:
        return DataType.BOOLEAN;
      case SMALLINT:
        logger.info(
            "Data type larger than that of underlying database is assigned: {} ({} to INT)",
            columnDescription,
            typeName);
        return DataType.INT;
      case INTEGER:
        return DataType.INT;
      case BIGINT:
        return DataType.BIGINT;
      case REAL:
      case FLOAT:
        return DataType.FLOAT;
      case DOUBLE:
        return DataType.DOUBLE;
      case CHAR:
      case VARCHAR:
      case CLOB:
        // GRAPHIC, VARGRAPHIC and DBCLOB are ordered by UTF-16 code unit, which breaks the code
        // point order of TEXT
        if (typeName.equalsIgnoreCase("GRAPHIC")
            || typeName.equalsIgnoreCase("VARGRAPHIC")
            || typeName.equalsIgnoreCase("DBCLOB")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        return DataType.TEXT;
      case BINARY:
      case VARBINARY:
      case BLOB:
        return DataType.BLOB;
      case DATE:
        return DataType.DATE;
      case TIME:
        return DataType.TIME;
      case TIMESTAMP:
        if (overrideDataType == DataType.TIME) {
          return DataType.TIME;
        }
        if (overrideDataType == DataType.TIMESTAMPTZ) {
          return DataType.TIMESTAMPTZ;
        }
        return DataType.TIMESTAMP;
      default:
        throw new IllegalArgumentException(
            CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                typeName, columnDescription));
    }
  }

  @Override
  public int getSqlTypes(DataType dataType) {
    switch (dataType) {
      case BIGINT:
        return Types.BIGINT;
      case BLOB:
        return Types.BLOB;
      case BOOLEAN:
        return Types.BOOLEAN;
      case DOUBLE:
        return Types.DOUBLE;
      case FLOAT:
        return Types.REAL;
      case INT:
        return Types.INTEGER;
      case TEXT:
        return Types.VARCHAR;
      case DATE:
        return Types.DATE;
      case TIME:
      case TIMESTAMP:
      case TIMESTAMPTZ:
        return Types.TIMESTAMP;
      default:
        throw new AssertionError();
    }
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
    return "PRIMARY KEY ("
        + Stream.concat(
                metadata.getPartitionKeyNames().stream(), metadata.getClusteringKeyNames().stream())
            .map(this::enclose)
            .collect(Collectors.joining(","))
        + "))";
  }

  @Override
  public String[] createTableInternalSqlsAfterCreateTable(
      boolean hasDifferentClusteringOrders,
      String schema,
      String table,
      TableMetadata metadata,
      boolean ifNotExists) {
    ArrayList<String> sqls = new ArrayList<>();

    if (hasDifferentClusteringOrders) {
      // Create a unique index for the clustering orders only when both ASC and DESC are contained
      // in the clustering keys. If all the clustering key orders are DESC, the PRIMARY KEY index
      // can be used.
      sqls.add(
          "CREATE UNIQUE INDEX "
              + enclose(
                  shortenIndexNameIfNeeded(
                      CLUSTERING_ORDER_INDEX_NAME_PREFIX + schema + "_" + table,
                      CLUSTERING_ORDER_INDEX_NAME_PREFIX))
              + " ON "
              + encloseFullTableName(schema, table)
              + " ("
              + Stream.concat(
                      metadata.getPartitionKeyNames().stream().map(c -> enclose(c) + " ASC"),
                      metadata.getClusteringKeyNames().stream()
                          .map(c -> enclose(c) + " " + metadata.getClusteringOrder(c)))
                  .collect(Collectors.joining(","))
              + ")");
    }
    return sqls.toArray(new String[0]);
  }

  @Override
  public String tryAddIfNotExistsToCreateTableSql(String createTableSql) {
    return createTableSql.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS");
  }

  @Override
  public boolean isDuplicateSchemaError(SQLException e) {
    // SQL error code -601: Name already used
    return e.getErrorCode() == -601;
  }

  @Override
  public String deleteMetadataSchemaSql(String metadataSchema) {
    return dropNamespaceSql(metadataSchema);
  }

  @Override
  public String dropNamespaceSql(String namespace) {
    return "DROP SCHEMA " + enclose(namespace) + " RESTRICT";
  }

  @Override
  public String[] dropColumnSql(String namespace, String table, String columnName) {
    return new String[] {
      "ALTER TABLE "
          + encloseFullTableName(namespace, table)
          + " DROP COLUMN "
          + enclose(columnName),
      "CALL SYSPROC.ADMIN_CMD('REORG TABLE " + encloseFullTableName(namespace, table) + "')"
    };
  }

  @Override
  public String renameTableSql(String namespace, String oldTableName, String newTableName) {
    return "RENAME "
        + encloseFullTableName(namespace, oldTableName)
        + " TO "
        + enclose(newTableName);
  }

  @Override
  public String[] alterColumnTypeSql(
      String namespace, String table, String columnName, String columnDefinition) {
    return new String[] {
      "ALTER TABLE "
          + encloseFullTableName(namespace, table)
          + " ALTER COLUMN "
          + enclose(columnName)
          + " SET DATA TYPE "
          + columnDefinition,
      "CALL SYSPROC.ADMIN_CMD('REORG TABLE " + encloseFullTableName(namespace, table) + "')"
    };
  }

  @Override
  public String internalTableExistsCheckSql() {
    return "SELECT 1 FROM SYSCAT.TABLES" + " WHERE TABSCHEMA = ? AND TABNAME = ? AND TYPE = 'T'";
  }

  @Override
  public String createIndexSql(
      String schema, String table, String indexName, String indexedColumn) {
    return "CREATE INDEX "
        + enclose(schema)
        + "."
        + enclose(indexName)
        + " ON "
        + encloseFullTableName(schema, table)
        + " ("
        + enclose(indexedColumn)
        + ")";
  }

  @Override
  public String dropIndexSql(String schema, String table, String indexName) {
    return "DROP INDEX " + enclose(schema) + "." + enclose(indexName);
  }

  @Override
  public String[] renameIndexSqls(
      String schema, String table, String column, String oldIndexName, String newIndexName) {
    return new String[] {
      "RENAME INDEX "
          + enclose(schema)
          + "."
          + enclose(oldIndexName)
          + " TO "
          + enclose(newIndexName)
    };
  }

  @Override
  public boolean isUndefinedIndexError(SQLException e) {
    // SQL error code -204: name IS AN UNDEFINED NAME
    return e.getErrorCode() == -204;
  }

  @Override
  public boolean isDuplicateIndexError(SQLException e) {
    // Even though the "create index if exists ..." syntax does not exist,
    // only a warning is raised when the index already exists but no error is thrown
    // so we return false in any case
    // Raised warning for duplicated index should be checked with
    // RdbEngineDb2.throwIfDuplicatedIndexWarning()
    return false;
  }

  @Override
  public void throwIfDuplicatedIndexWarning(SQLWarning warning) throws SQLException {
    assert warning != null;
    if (warning.getErrorCode() == 605) {
      // Only a warning is raised when the index already exists but no exception is thrown by the
      // driver.
      // To match the behavior of other storages, we throw an exception in this case.
      //
      // SQL error code 605: The index name already exists
      throw new SQLException(
          warning.getMessage(), warning.getSQLState(), warning.getErrorCode(), warning.getCause());
    }
  }

  @Override
  public String tryAddIfNotExistsToCreateIndexSql(String createIndexSql) {
    return createIndexSql;
  }

  @Override
  public SelectQuery buildSelectWithLimitQuery(SelectQuery.Builder builder, int limit) {
    return new SelectWithLimitQuery(builder, limit);
  }

  @Override
  public UpsertQuery buildUpsertQuery(UpsertQuery.Builder builder) {
    return new MergeQuery(builder, "SYSIBM.DUAL");
  }

  @Override
  public int getMaxRowsOfMultiRowInsert(int parametersPerRow) {
    // Db2 allows at most 32,767 parameters in a statement
    return 32767 / parametersPerRow;
  }

  @Override
  public boolean isDuplicateTableError(SQLException e) {
    // "if not exists" syntax exists so we return false in any case
    return false;
  }

  @Override
  public boolean isDuplicateKeyError(SQLException e) {
    // SQL error code -803:  AN INSERTED OR UPDATED VALUE IS INVALID BECAUSE THE INDEX IN INDEX
    // SPACE indexspace-name CONSTRAINS COLUMNS OF THE TABLE SO NO TWO ROWS CAN CONTAIN DUPLICATE
    // VALUES IN THOSE COLUMNS. RID OF EXISTING ROW IS X record-id
    return hasErrorCode(e, -803);
  }

  @Override
  public boolean isConflict(SQLException e) {
    // Sql error code -911: THE CURRENT UNIT OF WORK HAS BEEN ROLLED BACK DUE TO DEADLOCK OR TIMEOUT
    return hasErrorCode(e, -911);
  }

  // The exception that PreparedStatement.executeBatch() throws has an error code that means a batch
  // failure, and the errors of the statements in the batch are chained to it
  private static boolean hasErrorCode(SQLException e, int errorCode) {
    for (SQLException current = e; current != null; current = current.getNextException()) {
      if (current.getErrorCode() == errorCode) {
        return true;
      }
    }
    return false;
  }

  @Override
  public String enclose(String name) {
    return "\"" + name + "\"";
  }

  @Override
  public String getDataTypeForKey(DataType dataType) {
    // Primary key columns must be constrained with NOT NULL
    switch (dataType) {
      case TEXT:
        return "VARCHAR(" + keyColumnSize + ") NOT NULL";
      case BLOB:
        throw new UnsupportedOperationException(
            CoreError.JDBC_DB2_INDEX_OR_KEY_ON_BLOB_COLUMN_NOT_SUPPORTED.buildMessage());
      default:
        return getDataTypeForEngine(dataType) + " NOT NULL";
    }
  }

  @Override
  @Nullable
  public String getDataTypeForSecondaryIndex(DataType dataType) {
    switch (dataType) {
      case TEXT:
        return "VARCHAR(" + keyColumnSize + ")";
      case BLOB:
        throw new UnsupportedOperationException(
            CoreError.JDBC_DB2_INDEX_OR_KEY_ON_BLOB_COLUMN_NOT_SUPPORTED.buildMessage());
      default:
        return null;
    }
  }

  @SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION")
  @Override
  public Map<String, TextColumnCollation> getTextColumnCollations(
      Connection connection, String namespace, String table) throws SQLException {
    Map<String, String> settings = readDatabaseSettings(connection);
    // A missing value is deliberately non-binary, so the import warns rather than stays silent
    String collation = settings.getOrDefault("db_collname", "UNKNOWN");
    String charset = settings.get("codeset");
    String sql =
        "SELECT COLNAME FROM SYSCAT.COLUMNS WHERE TABSCHEMA = ? AND TABNAME = ?"
            + " AND TYPESCHEMA = 'SYSIBM'"
            + " AND TYPENAME IN ('VARCHAR', 'CHARACTER', 'LONG VARCHAR', 'CLOB')"
            + " AND CODEPAGE <> 0";
    try (PreparedStatement ps = connection.prepareStatement(sql)) {
      ps.setString(1, namespace);
      ps.setString(2, table);
      try (ResultSet rs = ps.executeQuery()) {
        Map<String, TextColumnCollation> collations = new LinkedHashMap<>();
        while (rs.next()) {
          collations.put(rs.getString(1), new TextColumnCollation(collation, charset));
        }
        return collations;
      }
    }
  }

  private Map<String, String> readDatabaseSettings(Connection connection) throws SQLException {
    Map<String, String> settings = databaseSettings;
    if (settings == null) {
      settings = queryDatabaseSettings(connection);
      databaseSettings = settings;
    }
    return settings;
  }

  @SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION")
  private static Map<String, String> queryDatabaseSettings(Connection connection)
      throws SQLException {
    String sql = "SELECT NAME, VALUE FROM SYSIBMADM.DBCFG WHERE NAME IN ('codeset', 'db_collname')";
    try (Statement stmt = connection.createStatement();
        ResultSet rs = stmt.executeQuery(sql)) {
      Map<String, String> settings = new HashMap<>();
      while (rs.next()) {
        settings.put(rs.getString(1), rs.getString(2));
      }
      return settings;
    }
  }

  @Override
  public TextColumnCollationKind classify(TextColumnCollation collation) {
    return TextColumnCollationKind.of(
        isFullUnicodeCharset(collation), isBinaryCollation(collation));
  }

  private boolean isBinaryCollation(TextColumnCollation collation) {
    return "IDENTITY".equals(collation.getCollation());
  }

  private boolean isFullUnicodeCharset(TextColumnCollation collation) {
    return "UTF-8".equalsIgnoreCase(collation.getCharset());
  }

  @Override
  public List<DatabaseTextIssue> getDatabaseTextIssues(Connection connection) throws SQLException {
    Map<String, String> settings = readDatabaseSettings(connection);
    List<DatabaseTextIssue> issues = new ArrayList<>();
    String codeset = settings.get("codeset");
    if (codeset != null && !"UTF-8".equalsIgnoreCase(codeset)) {
      issues.add(new DatabaseTextIssue(codeset, DatabaseTextIssue.Kind.PARTIAL_CHARACTER_SET));
    }
    String collation = settings.get("db_collname");
    if (collation != null && !"IDENTITY".equals(collation)) {
      issues.add(new DatabaseTextIssue(collation, DatabaseTextIssue.Kind.NON_BINARY_COLLATION));
    }
    return issues;
  }

  @Override
  public String getTextType(int charLength, boolean isKey) {
    String ret = "VARCHAR(" + charLength + ")";
    if (isKey) {
      ret += " NOT NULL";
    }
    return ret;
  }

  @Override
  public String computeBooleanValue(boolean value) {
    return value ? "true" : "false";
  }

  @Override
  public DateColumn parseDateColumn(ResultSet resultSet, String columnName) throws SQLException {
    // Reading the column directly as a `LocalDate` returns a value offset by 10 days for dates
    // around the Julian-to-Gregorian calendar transition (October 1582). Read it as a String and
    // parse manually to preserve the original date.
    String dateStr = resultSet.getString(columnName);
    if (dateStr == null) {
      return DateColumn.ofNull(columnName);
    } else {
      LocalDate date = RdbEngineTimeTypeDb2.DATE_FORMATTER.parse(dateStr, LocalDate::from);
      return DateColumn.of(columnName, date);
    }
  }

  @Override
  public TimeColumn parseTimeColumn(ResultSet resultSet, String columnName) throws SQLException {
    // resultSet.getObject(columnName, LocalTime.class) throws a NullPointerException when the
    // column value is null so use resultSet.getTimestamp(columnName) instead
    Timestamp time = resultSet.getTimestamp(columnName);
    if (time == null) {
      return TimeColumn.ofNull(columnName);
    } else {
      return TimeColumn.ofStrict(columnName, time.toLocalDateTime().toLocalTime());
    }
  }

  @Override
  public TimestampColumn parseTimestampColumn(ResultSet resultSet, String columnName)
      throws SQLException {
    String timestampStr = resultSet.getString(columnName);
    if (timestampStr == null) {
      return TimestampColumn.ofNull(columnName);
    } else {
      LocalDateTime timestamp =
          RdbEngineTimeTypeDb2.TIMESTAMP_FORMATTER.parse(timestampStr, LocalDateTime::from);
      return TimestampColumn.ofStrict(columnName, timestamp);
    }
  }

  @Override
  public TimestampTZColumn parseTimestampTZColumn(ResultSet resultSet, String columnName)
      throws SQLException {
    String timestampStr = resultSet.getString(columnName);
    if (timestampStr == null) {
      return TimestampTZColumn.ofNull(columnName);
    } else {
      Instant timestampTZ =
          RdbEngineTimeTypeDb2.TIMESTAMP_FORMATTER.parse(timestampStr, Instant::from);
      return TimestampTZColumn.ofStrict(columnName, timestampTZ);
    }
  }

  @Override
  public RdbEngineTimeTypeStrategy<String, LocalDateTime, String, String> getTimeTypeStrategy() {
    return timeTypeEngine;
  }

  @Override
  public Map<String, String> getConnectionProperties(JdbcConfig config) {
    ImmutableMap.Builder<String, String> props = new ImmutableMap.Builder<>();
    // With this Db2 will return a textual description of the error when
    // calling JDBC `SQLException.getMessage` instead of a short message containing only error codes
    props.put(DB2BaseDataSource.propertyKey_retrieveMessagesFromServerOnGetMessage, "true");

    // With this db2 will not make adjustment for Db2 TIMESTAMP type:
    // - for daylight saving time
    // - for the problematic period of October 5, 1582, through October 14, 1582 because the Julian
    // to Gregorian calendar conversion
    // Cf.
    // https://www.ibm.com/docs/en/db2/12.1.0?topic=dttmddtija-date-time-timestamp-values-that-can-cause-problems-in-jdbc-sqlj-applications
    props.put(DB2BaseDataSource.propertyKey_sqljAvoidTimeStampConversion, "true");

    //  By default, calling `ResultSet.next()` when the cursor is already set after the last row
    //  will throw an exception because the cursor is automatically closed. This differs from other
    //  JDBC storages which return false in this case.
    //  By setting this property, the Db2 adapter will match the other storages behaviors with one
    //  difference being executing `ResultSet.next()` won't throw an exception if the ResultSet is
    //  already closed.
    props.put(
        DB2BaseDataSource.propertyKey_allowNextOnExhaustedResultSet,
        String.valueOf(DB2BaseDataSource.YES));
    return props.build();
  }

  @Override
  public String truncateTableSql(String namespace, String table) {
    return "TRUNCATE TABLE " + encloseFullTableName(namespace, table) + " IMMEDIATE";
  }

  @Override
  public String getEscape(LikeExpression likeExpression) {
    String escape = likeExpression.getEscape();
    return escape.isEmpty() ? null : escape;
  }

  @Override
  public String getProjectionsSqlForSelectQuery(
      TableMetadata metadata, List<String> originalProjections) {
    // When selecting a DATE column, special handling is required. See RdbEngineDb2#getProjection().
    if (originalProjections.isEmpty()
        && !metadata.getColumnDataTypes().containsValue(DataType.DATE)) {
      return "*";
    }
    Collection<String> projections =
        originalProjections.isEmpty() ? metadata.getColumnNames() : originalProjections;

    return projections.stream()
        .map(columnName -> getProjection(columnName, metadata.getColumnDataType(columnName)))
        .collect(Collectors.joining(","));
  }

  @Override
  public void throwIfRenameColumnNotSupported(String columnName, TableMetadata tableMetadata) {
    if (tableMetadata.getPartitionKeyNames().contains(columnName)
        || tableMetadata.getClusteringKeyNames().contains(columnName)
        || tableMetadata.getSecondaryIndexNames().contains(columnName)) {
      throw new UnsupportedOperationException(
          CoreError.JDBC_DB2_RENAME_PRIMARY_OR_INDEX_KEY_COLUMN_NOT_SUPPORTED.buildMessage());
    }
  }

  @Override
  public void throwIfAlterColumnTypeNotSupported(DataType from, DataType to) {
    if (from == DataType.BLOB && to == DataType.TEXT) {
      throw new UnsupportedOperationException(
          CoreError.JDBC_DB2_UNSUPPORTED_COLUMN_TYPE_CONVERSION.buildMessage(
              from.toString(), to.toString()));
    }
  }

  private String getProjection(String columnName, DataType dataType) {
    if (dataType == DataType.DATE) {
      // Selecting a DATE column requires special handling. We need to cast the DATE column values
      // to CHAR and the value will be needed to be parsed as a string.
      // This is required to read correctly DATE values between the period of October 5,
      // 1582, through October 14, 1582 because of the Julian to Gregorian calendar transition
      return "CHAR(" + enclose(columnName) + ") AS " + enclose(columnName);
    }
    return enclose(columnName);
  }

  @Override
  public void throwIfCrossPartitionScanOrderingOnBlobColumnNotSupported(
      ScanAll scanAll, TableMetadata metadata) {
    Optional<Ordering> orderingOnBlobColumn =
        scanAll.getOrderings().stream()
            .filter(
                ordering -> metadata.getColumnDataType(ordering.getColumnName()) == DataType.BLOB)
            .findFirst();
    if (orderingOnBlobColumn.isPresent()) {
      throw new UnsupportedOperationException(
          CoreError.JDBC_DB2_CROSS_PARTITION_SCAN_ORDERING_ON_BLOB_COLUMN_NOT_SUPPORTED
              .buildMessage(orderingOnBlobColumn.get()));
    }
  }

  @Override
  public String getTableNamesInNamespaceSql() {
    return "SELECT TABNAME FROM SYSCAT.TABLES WHERE TABSCHEMA = ? AND TYPE = 'T'";
  }

  @Override
  public int getMinimumIsolationLevelForConsistentVirtualTableRead() {
    // In Db2, REPEATABLE READ and SERIALIZABLE isolation levels guarantee consistent reads
    return Connection.TRANSACTION_REPEATABLE_READ;
  }
}

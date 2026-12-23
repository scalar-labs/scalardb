package com.scalar.db.storage.jdbc;

import com.scalar.db.api.LikeExpression;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.common.CoreError;
import com.scalar.db.io.DataType;
import com.scalar.db.io.DateColumn;
import com.scalar.db.io.TimeColumn;
import com.scalar.db.io.TimestampColumn;
import com.scalar.db.io.TimestampTZColumn;
import com.scalar.db.storage.jdbc.query.InsertOnConflictDoUpdateQuery;
import com.scalar.db.storage.jdbc.query.SelectQuery;
import com.scalar.db.storage.jdbc.query.SelectWithLimitQuery;
import com.scalar.db.storage.jdbc.query.UpsertQuery;
import com.scalar.db.util.TimeRelatedColumnEncodingUtils;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.Connection;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;

/**
 * A RdnEngineStrategy implementation for SQLite.
 *
 * <p>Namespace: Added to table prefix like `${namespace}${NAMESPACE_SEPARATOR}${tableName}`.
 *
 * <p>Error handling: SQLite has limited variety of error codes compared to other JDBC databases. We
 * need to heavily rely on error messages, which may be changed in SQLite implementation in the
 * future. Since <a
 * href="https://github.com/xerial/sqlite-jdbc#sqlite-jdbc-driver">xerial/sqlite-jdbc contains a
 * native SQLite library in JAR</a>, we should assure the real error messages in
 * RdbEngineStrategyTest.
 */
class RdbEngineSqlite extends AbstractRdbEngine {
  private static final String NAMESPACE_SEPARATOR = "$";
  private final RdbEngineTimeTypeSqlite timeTypeEngine;

  public RdbEngineSqlite() {
    timeTypeEngine = new RdbEngineTimeTypeSqlite();
  }

  @Override
  public boolean isDuplicateTableError(SQLException e) {
    // Error code: SQLITE_ERROR (1)
    // Message: SQL error or missing database (table XXX already exists)

    return e.getErrorCode() == 1
        && e.getMessage().contains("(table")
        && e.getMessage().endsWith("already exists)");
  }

  @SuppressFBWarnings("BC_UNCONFIRMED_CAST")
  @Override
  public boolean isDuplicateKeyError(SQLException e) {
    // Error code: SQLITE_CONSTRAINT_PRIMARYKEY (1555)

    // Error code: SQLITE_CONSTRAINT_UNIQUE (2067)

    return ((SQLiteException) e).getResultCode() == SQLiteErrorCode.SQLITE_CONSTRAINT_PRIMARYKEY
        || ((SQLiteException) e).getResultCode() == SQLiteErrorCode.SQLITE_CONSTRAINT_UNIQUE;
  }

  @Override
  public boolean isConflict(SQLException e) {
    // Error code: SQLITE_BUSY (5)
    // Message: The database file is locked (database is locked)

    // Error code: SQLITE_BUSY (6)
    // Message: A table in the database is locked (database table is locked)

    return e.getErrorCode() == 5 || e.getErrorCode() == 6;
  }

  @Override
  public boolean isUndefinedIndexError(SQLException e) {
    // Error code: SQLITE_ERROR (1)
    // Message: no such index: XXX
    return e.getErrorCode() == 1
        && e.getMessage() != null
        && e.getMessage().contains("no such index");
  }

  @Override
  public boolean isDuplicateIndexError(SQLException e) {
    // Since the "IF NOT EXISTS" syntax is used to create an index, we always return false
    return false;
  }

  @Override
  public String getDataTypeForEngine(DataType scalarDbDataType) {
    switch (scalarDbDataType) {
      case BOOLEAN:
        return "BOOLEAN";
      case INT:
      case DATE:
        return "INT";
      case BIGINT:
      case TIME:
      case TIMESTAMP:
      case TIMESTAMPTZ:
        return "BIGINT";
      case FLOAT:
        return "FLOAT";
      case DOUBLE:
        return "DOUBLE";
      case TEXT:
        return "TEXT";
      case BLOB:
        return "BLOB";
      default:
        throw new AssertionError();
    }
  }

  @Override
  @Nullable
  public String getDataTypeForKey(DataType dataType) {
    return null;
  }

  @Override
  public int getSqlTypes(DataType dataType) {
    switch (dataType) {
      case BOOLEAN:
        return Types.BOOLEAN;
      case INT:
      case DATE:
        return Types.INTEGER;
      case TIME:
      case TIMESTAMP:
      case TIMESTAMPTZ:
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
      default:
        throw new AssertionError();
    }
  }

  @Override
  public String getBinaryTextCollationClause() {
    return "COLLATE BINARY";
  }

  @SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION")
  @Override
  public List<DatabaseTextIssue> getDatabaseTextIssues(Connection connection) throws SQLException {
    try (Statement stmt = connection.createStatement();
        ResultSet rs = stmt.executeQuery("PRAGMA encoding")) {
      if (rs.next()) {
        String encoding = rs.getString(1);
        // The only other encodings are UTF-16LE and UTF-16BE, and the BINARY collation compares
        // their bytes with memcmp
        return "UTF-8".equalsIgnoreCase(encoding)
            ? Collections.emptyList()
            : Collections.singletonList(
                new DatabaseTextIssue(encoding, DatabaseTextIssue.Kind.ENCODING_BYTE_ORDER));
      }
      return Collections.emptyList();
    }
  }

  @Override
  public String getTextType(int charLength, boolean isKey) {
    return "TEXT";
  }

  @Override
  public DataType getDataTypeForScalarDbInternal(
      JDBCType type,
      String typeName,
      int columnSize,
      int digits,
      String columnDescription,
      DataType overrideDataType) {
    throw new AssertionError("SQLite is not supported");
  }

  @Override
  public void throwIfInvalidNamespaceName(String namespaceName) {
    if (namespaceName.contains(NAMESPACE_SEPARATOR)) {
      throw new IllegalArgumentException(
          CoreError.JDBC_SQLITE_NAMESPACE_NAME_NOT_ACCEPTABLE.buildMessage(namespaceName));
    }
  }

  @Override
  public void throwIfInvalidTableName(String tableName) {
    if (tableName.contains(NAMESPACE_SEPARATOR)) {
      throw new IllegalArgumentException(
          CoreError.JDBC_SQLITE_TABLE_NAME_NOT_ACCEPTABLE.buildMessage(tableName));
    }
  }

  @Override
  public String computeBooleanValue(boolean value) {
    return value ? "TRUE" : "FALSE";
  }

  @Override
  public String[] createSchemaSqls(String fullSchema) {
    // Do nothing, In SQLite storage, namespace will be added to table names as prefix along with
    // underscore
    // separator.
    return new String[0];
  }

  @Override
  public String[] createSchemaIfNotExistsSqls(String fullSchema) {
    return createSchemaSqls(fullSchema);
  }

  /**
   * @param hasDescClusteringOrder Ignored. SQLite cannot handle key order.
   * @see <a href="https://www.sqlite.org/syntax/table-constraint.html">table-constraint</a>
   */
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
    // do nothing
    return new String[] {};
  }

  @Override
  public String tryAddIfNotExistsToCreateTableSql(String createTableSql) {
    return createTableSql.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS");
  }

  @Override
  public boolean isDuplicateSchemaError(SQLException e) {
    // Namespace is never created
    return false;
  }

  @Override
  public String deleteMetadataSchemaSql(String metadataSchema) {
    // Do nothing. Metadata schema is just a prefix to the metadata table in the SQLite
    // implementation.
    return null;
  }

  @Override
  public String dropNamespaceSql(String namespace) {
    // Do nothing. Namespace is just a table prefix in the SQLite implementation.
    return null;
  }

  @Override
  public String truncateTableSql(String namespace, String table) {
    // SQLite does not support TRUNCATE TABLE statement.
    return "DELETE FROM " + encloseFullTableName(namespace, table);
  }

  @Override
  public String renameTableSql(String namespace, String oldTableName, String newTableName) {
    return "ALTER TABLE "
        + encloseFullTableName(namespace, oldTableName)
        + " RENAME TO "
        + encloseFullTableName(namespace, newTableName);
  }

  @Override
  public String[] alterColumnTypeSql(
      String namespace, String table, String columnName, String columnDefinition) {
    throw new AssertionError(
        "SQLite does not require changes in column data types when making indices");
  }

  @Override
  public String internalTableExistsCheckSql() {
    return "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?";
  }

  @Override
  public void bindInternalTableExistsCheckParams(
      PreparedStatement preparedStatement, String schema, String table) throws SQLException {
    preparedStatement.setString(1, schema + NAMESPACE_SEPARATOR + table);
  }

  @Override
  public String dropIndexSql(String schema, String table, String indexName) {
    return "DROP INDEX " + enclose(indexName);
  }

  @Override
  public boolean requiresExplicitDropIndexBeforeDropColumn() {
    return true;
  }

  @Override
  public String[] renameIndexSqls(
      String schema, String table, String column, String oldIndexName, String newIndexName) {
    // SQLite does not support renaming an index
    return new String[] {
      dropIndexSql(schema, table, oldIndexName), createIndexSql(schema, table, newIndexName, column)
    };
  }

  @Override
  public String enclose(String name) {
    return "\"" + name + "\"";
  }

  @Override
  public String encloseFullTableName(String schema, String table) {
    return enclose(schema + NAMESPACE_SEPARATOR + table);
  }

  @Override
  public SelectQuery buildSelectWithLimitQuery(SelectQuery.Builder builder, int limit) {
    return new SelectWithLimitQuery(builder, limit);
  }

  @Override
  public UpsertQuery buildUpsertQuery(UpsertQuery.Builder builder) {
    return new InsertOnConflictDoUpdateQuery(builder);
  }

  @Override
  public int getMaxRowsOfMultiRowInsert(int parametersPerRow) {
    // SQLite allows at most 32,766 parameters in a statement by default
    return 32766 / parametersPerRow;
  }

  @Override
  public String getDriverClassName() {
    return org.sqlite.JDBC.class.getName();
  }

  @Override
  public void throwIfImportNotSupported() {
    throw new UnsupportedOperationException(
        CoreError.JDBC_SQLITE_IMPORT_NOT_SUPPORTED.buildMessage());
  }

  @Override
  public String getEscape(LikeExpression likeExpression) {
    String escape = likeExpression.getEscape();
    return escape.isEmpty() ? null : escape;
  }

  @Override
  public String tryAddIfNotExistsToCreateIndexSql(String createIndexSql) {
    return createIndexSql.replace("CREATE INDEX", "CREATE INDEX IF NOT EXISTS");
  }

  @Override
  public DateColumn parseDateColumn(ResultSet resultSet, String columnName) throws SQLException {
    return DateColumn.of(
        columnName, TimeRelatedColumnEncodingUtils.decodeDate(resultSet.getInt(columnName)));
  }

  @Override
  public TimeColumn parseTimeColumn(ResultSet resultSet, String columnName) throws SQLException {
    return TimeColumn.ofStrict(
        columnName, TimeRelatedColumnEncodingUtils.decodeTime(resultSet.getLong(columnName)));
  }

  @Override
  public TimestampColumn parseTimestampColumn(ResultSet resultSet, String columnName)
      throws SQLException {
    return TimestampColumn.ofStrict(
        columnName, TimeRelatedColumnEncodingUtils.decodeTimestamp(resultSet.getLong(columnName)));
  }

  @Override
  public TimestampTZColumn parseTimestampTZColumn(ResultSet resultSet, String columnName)
      throws SQLException {
    return TimestampTZColumn.ofStrict(
        columnName,
        TimeRelatedColumnEncodingUtils.decodeTimestampTZ(resultSet.getLong(columnName)));
  }

  @Override
  public RdbEngineTimeTypeStrategy<Integer, Long, Long, Long> getTimeTypeStrategy() {
    return timeTypeEngine;
  }

  @Override
  public void throwIfAlterColumnTypeNotSupported(DataType from, DataType to) {
    throw new UnsupportedOperationException(
        CoreError.JDBC_SQLITE_ALTER_COLUMN_TYPE_NOT_SUPPORTED.buildMessage());
  }

  @Override
  public void setConnectionToReadOnly(Connection connection, boolean readOnly) {
    // Do nothing. SQLite does not support read-only mode.
  }

  @Override
  public String getTableNamesInNamespaceSql() {
    // Do nothing. Namespace is just a table prefix in the SQLite implementation.
    return null;
  }

  @Override
  public int getMinimumIsolationLevelForConsistentVirtualTableRead() {
    // In SQLite, READ COMMITTED and higher isolation levels guarantee consistent reads
    return Connection.TRANSACTION_READ_COMMITTED;
  }
}

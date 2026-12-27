package com.scalar.db.storage.jdbc;

import static com.scalar.db.util.ScalarDbUtils.getFullTableName;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.scalar.db.api.LikeExpression;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.common.CoreError;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.TimestampTZColumn;
import com.scalar.db.storage.jdbc.query.InsertOnDuplicateKeyUpdateQuery;
import com.scalar.db.storage.jdbc.query.SelectQuery;
import com.scalar.db.storage.jdbc.query.SelectWithLimitQuery;
import com.scalar.db.storage.jdbc.query.UpsertQuery;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class RdbEngineMysql extends AbstractRdbEngine {

  private static final String PERMIT_MYSQL_SCHEME_PARAMETER = "permitMysqlScheme";
  private static final String WRAPPER_TARGET_DRIVER_DIALECT_PARAMETER =
      "wrapperTargetDriverDialect";
  private static final Logger logger = LoggerFactory.getLogger(RdbEngineMysql.class);
  // UTF-16, UTF-32 and GB 18030 cover all of Unicode as utf8mb4 does. utf8mb3 and ucs2 stop at the
  // BMP.
  private static final ImmutableSet<String> FULL_UNICODE_CHARSETS =
      ImmutableSet.of("utf8mb4", "utf16", "utf16le", "utf32", "gb18030");
  // utf8mb4_0900_bin is MySQL's. The nopad_bin ones are MariaDB's, which also order UTF-16 and
  // UTF-32 by code point.
  private static final ImmutableSet<String> CODE_POINT_NO_PAD_COLLATIONS =
      ImmutableSet.of(
          "utf8mb4_0900_bin",
          "utf8mb4_nopad_bin",
          "utf16_nopad_bin",
          "utf16le_nopad_bin",
          "utf32_nopad_bin");
  private static final Pattern MYSQL_VERSION_PATTERN =
      Pattern.compile("(\\d+)\\.(\\d+)(?:\\.(\\d+))?");
  private final String keyColumnSize;
  private final RdbEngineTimeTypeMysql timeTypeEngine;
  private final boolean rowAliasSupported;
  private final boolean renameColumnSupported;
  private final String binaryCollation;
  private final boolean multiRowUpdateAndDeleteSupported;

  RdbEngineMysql(JdbcConfig config) {
    this(config, false, false);
  }

  RdbEngineMysql(JdbcConfig config, boolean rowAliasSupported, boolean renameColumnSupported) {
    this(config, rowAliasSupported, renameColumnSupported, "utf8mb4_bin", false);
  }

  RdbEngineMysql(
      JdbcConfig config,
      boolean rowAliasSupported,
      boolean renameColumnSupported,
      String binaryCollation,
      boolean multiRowUpdateAndDeleteSupported) {
    keyColumnSize = String.valueOf(config.getMysqlVariableKeyColumnSize());
    timeTypeEngine = new RdbEngineTimeTypeMysql();
    this.rowAliasSupported = rowAliasSupported;
    this.renameColumnSupported = renameColumnSupported;
    this.binaryCollation = binaryCollation;
    this.multiRowUpdateAndDeleteSupported = multiRowUpdateAndDeleteSupported;
  }

  @VisibleForTesting
  RdbEngineMysql() {
    this(false, "utf8mb4_0900_bin");
  }

  RdbEngineMysql(boolean renameColumnSupported, String binaryCollation) {
    keyColumnSize = String.valueOf(JdbcConfig.DEFAULT_VARIABLE_KEY_COLUMN_SIZE);
    timeTypeEngine = new RdbEngineTimeTypeMysql();
    rowAliasSupported = false;
    this.renameColumnSupported = renameColumnSupported;
    this.binaryCollation = binaryCollation;
    multiRowUpdateAndDeleteSupported = true;
  }

  /**
   * Returns the binary utf8mb4 collation to declare on TEXT columns. {@code utf8mb4_0900_bin} (NO
   * PAD, so trailing spaces are significant) exists since MySQL 8.0.17.
   */
  static String selectMysqlBinaryCollation(String productVersion) {
    return !productVersion.contains("MariaDB") && isAtLeastMysql80(productVersion, 17, false)
        ? "utf8mb4_0900_bin"
        : "utf8mb4_bin";
  }

  /**
   * Returns whether the server accepts a row alias in {@code INSERT ... ON DUPLICATE KEY UPDATE},
   * which is supported since MySQL 8.0.19.
   */
  static boolean supportsInsertRowAlias(DatabaseMetaData metaData) throws SQLException {
    String version = metaData.getDatabaseProductVersion();
    return !version.contains("MariaDB") && isAtLeastMysql80(version, 19, false);
  }

  /**
   * Returns whether the server accepts {@code ALTER TABLE ... RENAME COLUMN}, which is supported
   * since MySQL 8.0.3. MariaDB and TiDB have their own engine classes that always support it.
   *
   * @see <a href="https://dev.mysql.com/doc/relnotes/mysql/8.0/en/news-8-0-3.html">MySQL 8.0.3
   *     release notes</a>
   */
  static boolean supportsRenameColumn(DatabaseMetaData metaData) throws SQLException {
    String version = metaData.getDatabaseProductVersion();
    return !version.contains("MariaDB")
        && !version.contains("TiDB")
        && isAtLeastMysql80(version, 3, true);
  }

  /**
   * Returns whether the server can update or delete multiple records by joining their table with a
   * subquery of the values. Before MySQL 8.0.24, a comparison of a TEXT column whose character set
   * is not a Unicode one, such as latin1, which an imported table can have, with a column of the
   * subquery fails with the "Illegal mix of collations" error, unlike one with a constant. MariaDB
   * and TiDB have their own engine classes, of which only that of MariaDB supports it.
   */
  static boolean supportsMultiRowUpdateAndDelete(DatabaseMetaData metaData) throws SQLException {
    String version = metaData.getDatabaseProductVersion();
    return !version.contains("MariaDB")
        && !version.contains("TiDB")
        && isAtLeastMysql80(version, 24, false);
  }

  /**
   * Returns whether the version is MySQL 8.0.{@code minPatch} or later.
   *
   * @param missingPatchIsLatest how to read a version without a numeric patch, such as {@code
   *     8.0.custom_build}: {@code true} reads it as the latest patch of its minor version, {@code
   *     false} as unsupported
   */
  private static boolean isAtLeastMysql80(
      String version, int minPatch, boolean missingPatchIsLatest) {
    Matcher matcher = MYSQL_VERSION_PATTERN.matcher(version);
    if (!matcher.lookingAt() || (matcher.group(3) == null && !missingPatchIsLatest)) {
      return false;
    }
    int major = Integer.parseInt(matcher.group(1));
    int minor = Integer.parseInt(matcher.group(2));
    int patch = matcher.group(3) == null ? Integer.MAX_VALUE : Integer.parseInt(matcher.group(3));
    return major > 8 || (major == 8 && (minor > 0 || patch >= minPatch));
  }

  @Override
  public String[] createSchemaSqls(String fullSchema) {
    return new String[] {"CREATE SCHEMA " + enclose(fullSchema)};
  }

  @Override
  public String[] createSchemaIfNotExistsSqls(String schema) {
    return new String[] {"CREATE SCHEMA IF NOT EXISTS " + enclose(schema)};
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
    return new String[] {};
  }

  @Override
  public String tryAddIfNotExistsToCreateTableSql(String createTableSql) {
    return createTableSql.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS");
  }

  @Override
  public boolean isDuplicateSchemaError(SQLException e) {
    return false;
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
    if (renameColumnSupported) {
      return super.renameColumnSql(
          namespace, table, oldColumnName, newColumnName, columnDefinition);
    }
    return "ALTER TABLE "
        + encloseFullTableName(namespace, table)
        + " CHANGE COLUMN "
        + enclose(oldColumnName)
        + " "
        + enclose(newColumnName)
        + " "
        + columnDefinition;
  }

  @Override
  public boolean renameColumnRestatesType() {
    return !renameColumnSupported;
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
    return new String[] {
      "ALTER TABLE "
          + encloseFullTableName(namespace, table)
          + " MODIFY "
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
  public String[] renameIndexSqls(
      String schema, String table, String column, String oldIndexName, String newIndexName) {
    return new String[] {
      "ALTER TABLE "
          + encloseFullTableName(schema, table)
          + " RENAME INDEX "
          + enclose(oldIndexName)
          + " TO "
          + enclose(newIndexName)
    };
  }

  @Override
  public String enclose(String name) {
    return "`" + name + "`";
  }

  @Override
  public SelectQuery buildSelectWithLimitQuery(SelectQuery.Builder builder, int limit) {
    return new SelectWithLimitQuery(builder, limit);
  }

  @Override
  public UpsertQuery buildUpsertQuery(UpsertQuery.Builder builder) {
    return new InsertOnDuplicateKeyUpdateQuery(builder, rowAliasSupported);
  }

  @Override
  public boolean isDuplicateTableError(SQLException e) {
    // https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html
    // Error number: 1050; Symbol: ER_TABLE_EXISTS_ERROR; SQLSTATE: 42S01
    // Message: Table '%s' already exists
    return e.getErrorCode() == 1050;
  }

  @Override
  public boolean isDuplicateKeyError(SQLException e) {
    // https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html
    // Error number: 1022; Symbol: ER_DUP_KEY; SQLSTATE: 23000
    // Message: Can't write; duplicate key in table '%s'
    return "23000".equals(getStatementError(e).getSQLState());
  }

  @Override
  public boolean isConflict(SQLException e) {
    // https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html
    // Error number: 1213; Symbol: ER_LOCK_DEADLOCK; SQLSTATE: 40001
    // Message: Deadlock found when trying to get lock; try restarting transaction

    // Error number: 1205; Symbol: ER_LOCK_WAIT_TIMEOUT; SQLSTATE: HY000
    // Message: Lock wait timeout exceeded; try restarting transaction

    // Do not add the AWS Advanced JDBC Wrapper failover SQLStates (08001, 08S02, 08007) here.
    // A conflict is converted into a RetriableExecutionException by JdbcDatabase, which tells the
    // caller the operation definitely did not apply and is safe to retry. A failover gives no such
    // guarantee: the outcome may be unknown, or the write may already have been applied on the old
    // writer. See RdbEngineMysqlTest#isConflict_GivenFailoverSqlStates_ShouldReturnFalse.
    int errorCode = getStatementError(e).getErrorCode();
    return errorCode == 1213 || errorCode == 1205;
  }

  // With disablePipeline=true, the exception that MariaDB Connector/J throws for a batch has no
  // SQLState or error code. The error of the statement that failed is its cause, or the cause of
  // its cause if useServerPrepStmts=true is also set.
  private static SQLException getStatementError(SQLException e) {
    SQLException error = e;
    while (error instanceof BatchUpdateException
        && error.getSQLState() == null
        && error.getCause() instanceof SQLException) {
      error = (SQLException) error.getCause();
    }
    return error;
  }

  @Override
  public boolean isUndefinedIndexError(SQLException e) {
    // https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html
    // Error number: 1091; Symbol: ER_CANT_DROP_FIELD_OR_KEY; SQLSTATE: 42000
    // Message: Can't DROP '%s'; check that column/key exists

    // Error number: 1176; Symbol: ER_KEY_NOT_FOUND; SQLSTATE: 42000
    // Message: Key '%s' doesn't exist in table '%s'

    return e.getErrorCode() == 1091 || e.getErrorCode() == 1176;
  }

  @Override
  public boolean isDuplicateIndexError(SQLException e) {
    // https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html
    // Error number: 1061; Symbol: ER_DUP_KEYNAME; SQLSTATE: 42000
    // Message: Duplicate key name '%s'
    return e.getErrorCode() == 1061;
  }

  @Override
  public String getDataTypeForEngine(DataType scalarDbDataType) {
    switch (scalarDbDataType) {
      case BIGINT:
        return "BIGINT";
      case BLOB:
        return "LONGBLOB";
      case BOOLEAN:
        return "BOOLEAN";
      case DOUBLE:
        return "DOUBLE";
      case FLOAT:
        return "REAL";
      case INT:
        return "INT";
      case TEXT:
        return "LONGTEXT";
      case DATE:
        return "DATE";
      case TIME:
        return "TIME(6)";
      case TIMESTAMP:
      case TIMESTAMPTZ:
        return "DATETIME(3)";
      default:
        throw new AssertionError();
    }
  }

  @Override
  @Nullable
  public String getDataTypeForKey(DataType dataType) {
    switch (dataType) {
      case TEXT:
        return "VARCHAR(" + keyColumnSize + ")";
      case BLOB:
        return "VARBINARY(" + keyColumnSize + ")";
      default:
        return null;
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
        if (typeName.toUpperCase().endsWith("UNSIGNED")) {
          logger.info(
              "Data type larger than that of underlying database is assigned: {} ({} to BIGINT)",
              columnDescription,
              typeName);
          return DataType.BIGINT;
        }
        return DataType.INT;
      case BIGINT:
        if (typeName.toUpperCase().endsWith("UNSIGNED")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        logger.warn(
            "Data type that may be smaller than that of underlying database is assigned: {} (MySQL {} to ScalarDB BIGINT)",
            columnDescription,
            typeName);
        return DataType.BIGINT;
      case REAL:
        return DataType.FLOAT;
      case DOUBLE:
        return DataType.DOUBLE;
      case CHAR:
      case VARCHAR:
      case LONGVARCHAR:
        if (!typeName.toUpperCase().endsWith("CHAR") && !typeName.toUpperCase().endsWith("TEXT")) {
          // to exclude ENUM, SET, JSON, etc.
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        if (!typeName.equalsIgnoreCase("LONGTEXT")) {
          logger.info(
              "Data type larger than that of underlying database is assigned: {} ({} to TEXT)",
              columnDescription,
              typeName);
        }
        return DataType.TEXT;
      case BINARY:
      case VARBINARY:
      case LONGVARBINARY:
        if (!typeName.toUpperCase().endsWith("BINARY")
            && !typeName.toUpperCase().endsWith("BLOB")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        if (!typeName.equalsIgnoreCase("LONGBLOB")) {
          logger.info(
              "Data type larger than that of underlying database is assigned: {} ({} to BLOB)",
              columnDescription,
              typeName);
        }
        return DataType.BLOB;
      case DATE:
        if (typeName.equalsIgnoreCase("YEAR")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        return DataType.DATE;
      case TIME:
        return DataType.TIME;
      case TIMESTAMP:
        // Both MySQL TIMESTAMP and DATETIME data types are mapped to the TIMESTAMP JDBC type
        if (overrideDataType == DataType.TIMESTAMPTZ || typeName.equalsIgnoreCase("TIMESTAMP")) {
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
      case TIMESTAMPTZ:
        return Types.TIMESTAMP;

      default:
        throw new AssertionError();
    }
  }

  @Override
  public boolean supportsComparisonWithList(DataType dataType) {
    // For a column declared with a precision, which an imported table can have, MySQL and MariaDB
    // can match a value with an equality condition, but not with a list. Examples are 1.1 for a
    // FLOAT(7,4) column, and 1.0131 for a DOUBLE(10,4) column if the list also has a value that
    // MariaDB Connector/J writes with an exponent, such as 5.0E-4
    return dataType != DataType.FLOAT && dataType != DataType.DOUBLE;
  }

  @Override
  public int getMaxRowsOfMultiRowInsert(int parametersPerRow) {
    // MySQL rejects a statement larger than max_allowed_packet, which is 4 MiB by default in MySQL
    // 5.7, and MariaDB Connector/J writes the values into the statement. A value other than a TEXT
    // or BLOB value takes about 30 bytes at most there, so 10,000 of them take about 300 KiB
    return 10000 / parametersPerRow;
  }

  @Override
  public int getMaxTextAndBlobLengthOfMultiRowInsert() {
    // A character of a TEXT value takes up to 3 bytes in a statement, and a byte of a BLOB value up
    // to 2 bytes, so with the other values, a statement stays below 4 MiB
    return 1024 * 1024;
  }

  @Override
  public int getMaxRowsOfMultiRowUpdateAndDelete(int parametersPerRow) {
    if (!multiRowUpdateAndDeleteSupported) {
      return 1;
    }

    // Like an INSERT statement with multiple rows, the statement has the values of the records in
    // it, with only a few more characters for each record. It also has a SELECT for each record.
    // MySQL uses its thread stack in proportion to the number of SELECTs, and 2,000 of them can
    // exceed a thread_stack of 256 KiB, which fails with the "Thread stack overrun" error
    return Math.min(getMaxRowsOfMultiRowInsert(parametersPerRow), 1000);
  }

  @Override
  public int getMaxTextAndBlobLengthOfMultiRowUpdateAndDelete() {
    return getMaxTextAndBlobLengthOfMultiRowInsert();
  }

  @Override
  public boolean supportsComparisonWithValueInSubquery(Column<?> value) {
    switch (value.getDataType()) {
      case FLOAT:
      case DOUBLE:
        // MariaDB Connector/J writes a value like 1.1 into the statement as a decimal number, but
        // one like 0.0005 as 5.0E-4, which is a DOUBLE number and makes the values of all the rows
        // DOUBLE. For a column declared with a precision, which an imported table can have, MySQL
        // and MariaDB can match a decimal number, but not the DOUBLE one, such as 1.1 for a
        // FLOAT(7,4) column and 1.0131 for a DOUBLE(10,4) column
        return false;
      case TIME:
        // MySQL compares a TIME column with a string that isn't a constant as a number. Casting the
        // string to TIME(6) doesn't have the same result as a constant either, because MySQL rounds
        // a constant to the precision of the column, which can be lower in an imported table
        return false;
      default:
        return true;
    }
  }

  @Override
  public String getBinaryTextCollationClause() {
    return "CHARACTER SET utf8mb4 COLLATE " + binaryCollation;
  }

  @SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION")
  @Override
  public Map<String, TextColumnCollation> getTextColumnCollations(
      Connection connection, String namespace, String table) throws SQLException {
    String sql =
        "SELECT COLUMN_NAME, COLLATION_NAME, CHARACTER_SET_NAME FROM information_schema.COLUMNS"
            + " WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLLATION_NAME IS NOT NULL";
    try (PreparedStatement ps = connection.prepareStatement(sql)) {
      ps.setString(1, namespace);
      ps.setString(2, table);
      try (ResultSet rs = ps.executeQuery()) {
        Map<String, TextColumnCollation> collations = new LinkedHashMap<>();
        while (rs.next()) {
          collations.put(
              rs.getString("COLUMN_NAME"),
              new TextColumnCollation(
                  rs.getString("COLLATION_NAME"), rs.getString("CHARACTER_SET_NAME")));
        }
        return collations;
      }
    }
  }

  @Override
  public String textColumnCollationSql() {
    // A column type restated without a collation clause takes the table collation, so a column
    // that already has it needs no clause.
    return "SELECT c.COLLATION_NAME, c.CHARACTER_SET_NAME FROM information_schema.COLUMNS c"
        + " JOIN information_schema.TABLES t"
        + " ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME"
        + " WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ? AND c.COLUMN_NAME = ?"
        + " AND c.COLLATION_NAME <> t.TABLE_COLLATION";
  }

  @Override
  public String getCollationClause(TextColumnCollation collation) {
    String charset = collation.getCharset();
    return (charset == null ? "" : "CHARACTER SET " + charset + " ")
        + "COLLATE "
        + collation.getCollation();
  }

  @Override
  public TextColumnCollationKind classify(TextColumnCollation collation) {
    return TextColumnCollationKind.of(
        isFullUnicodeCharset(collation), isBinaryCollation(collation));
  }

  private boolean isBinaryCollation(TextColumnCollation collation) {
    String name = collation.getCollation();
    return CODE_POINT_NO_PAD_COLLATIONS.contains(name) || name.equals(binaryCollation);
  }

  protected boolean isFullUnicodeCharset(TextColumnCollation collation) {
    return FULL_UNICODE_CHARSETS.contains(collation.getCharset());
  }

  @Override
  public String getTextType(int charLength, boolean isKey) {
    return String.format("VARCHAR(%s)", charLength);
  }

  @Override
  public String computeBooleanValue(boolean value) {
    return value ? "true" : "false";
  }

  @Override
  public String getDriverClassName() {
    return org.mariadb.jdbc.Driver.class.getName();
  }

  @Override
  public String getPattern(LikeExpression likeExpression) {
    String escape = likeExpression.getEscape();
    String pattern = likeExpression.getTextValue();
    if (escape.isEmpty()) {
      // MySQL accepts an empty escape character to disable the escape function, but MariaDB ignores
      // the empty escape character (i.e., default escape character "\" is used). To handle both
      // databases with the same SQL statement, we make the escape character disabled by internally
      // double-escaping with the implicit escape character "\".
      return pattern.replace("\\", "\\\\");
    } else {
      return pattern;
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

  @Nullable
  @Override
  public String getCatalogName(String namespace) {
    return namespace;
  }

  @Nullable
  @Override
  public String getSchemaName(String namespace) {
    // This can be null. However, we return the namespace from this method just in case since users
    // might be able to set `databaseTerm` property to `SCHEMA` so that a return value from this
    // method is used for filtering.
    return namespace;
  }

  @Override
  public String importColumnAttributesSql() {
    // MariaDB Connector/J, which we also use for MySQL and TiDB, decides IS_GENERATEDCOLUMN and
    // IS_AUTOINCREMENT of DatabaseMetaData.getColumns() by an exact match on the EXTRA column, so
    // it misses a column whose EXTRA has another attribute as well, e.g., "VIRTUAL GENERATED
    // INVISIBLE" and "auto_increment INVISIBLE" for invisible columns. Therefore, we check the
    // EXTRA column ourselves.
    return "SELECT COLUMN_NAME, EXTRA FROM INFORMATION_SCHEMA.COLUMNS"
        + " WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
  }

  @Override
  public void validateImportColumnAttributes(
      ResultSet resultSet, String namespace, String table, Set<String> primaryKeyColumnNames)
      throws SQLException {
    String columnName = resultSet.getString(1);
    String extra = resultSet.getString(2);
    if (extra == null) {
      return;
    }
    String attributes = extra.toLowerCase(Locale.ROOT);

    // Generated columns are "VIRTUAL GENERATED" or "STORED GENERATED" in MySQL, TiDB, and MariaDB
    // 10.2 or later, and "VIRTUAL" or "PERSISTENT" in older MariaDB. Note that "DEFAULT_GENERATED"
    // is not for a generated column but for a column with an expression default
    if (attributes.contains("virtual")
        || attributes.contains("stored generated")
        || attributes.contains("persistent")) {
      throw new IllegalArgumentException(
          CoreError.JDBC_IMPORT_GENERATED_COLUMN_NOT_SUPPORTED.buildMessage(
              getFullTableName(namespace, table), columnName));
    }
    if (attributes.contains("auto_increment")) {
      throw new IllegalArgumentException(
          CoreError.JDBC_IMPORT_AUTO_INCREMENT_COLUMN_NOT_SUPPORTED.buildMessage(
              getFullTableName(namespace, table), columnName));
    }
    if (attributes.contains("on update")) {
      // The database applies ON UPDATE only when the statement does not assign the column.
      // ScalarDB never assigns primary key columns when it updates a record, so the database would
      // change the primary key itself every time, and ScalarDB could no longer find the record by
      // the original key. Column names are case-insensitive in MySQL, MariaDB, and TiDB, so we
      // compare them case-insensitively
      if (primaryKeyColumnNames.stream().anyMatch(name -> name.equalsIgnoreCase(columnName))) {
        throw new IllegalArgumentException(
            CoreError.JDBC_IMPORT_PRIMARY_KEY_COLUMN_WITH_ON_UPDATE_NOT_SUPPORTED.buildMessage(
                getFullTableName(namespace, table), columnName));
      }

      // For a non-primary-key column, commit and roll-forward update only the transaction metadata
      // columns, so the database updates the column then. Rollback writes the before image back
      // to the column, so it does not
      logger.warn(
          "The column has the ON UPDATE attribute, so the underlying database updates its value "
              + "whenever ScalarDB updates the record without specifying a value for the column, "
              + "including when ScalarDB commits a transaction or rolls a record forward during "
              + "recovery. A value written to the column in a transaction can be overwritten "
              + "with the time when ScalarDB commits the record: {} {}",
          getFullTableName(namespace, table),
          columnName);
    }
  }

  @Override
  public TimestampTZColumn parseTimestampTZColumn(ResultSet resultSet, String columnName)
      throws SQLException {
    LocalDateTime localDateTime = resultSet.getObject(columnName, LocalDateTime.class);
    if (localDateTime == null) {
      return TimestampTZColumn.ofNull(columnName);
    } else {
      return TimestampTZColumn.ofStrict(columnName, localDateTime.toInstant(ZoneOffset.UTC));
    }
  }

  @Override
  public RdbEngineTimeTypeStrategy<LocalDate, LocalTime, LocalDateTime, LocalDateTime>
      getTimeTypeStrategy() {
    return timeTypeEngine;
  }

  @Override
  public String adjustJdbcUrl(String jdbcUrl) {
    String adjustedJdbcUrl = jdbcUrl;

    // MariaDB Connector/J checks for "permitMysqlScheme" in the JDBC URL during URL parsing before
    // any connection properties are applied. If the URL starts with "jdbc:mysql:" and doesn't
    // contain "permitMysqlScheme", the driver rejects the URL entirely. That's why we need to embed
    // it directly in the JDBC URL rather than using getConnectionProperties().
    if (!adjustedJdbcUrl.contains(PERMIT_MYSQL_SCHEME_PARAMETER)) {
      adjustedJdbcUrl = appendParameter(adjustedJdbcUrl, PERMIT_MYSQL_SCHEME_PARAMETER + "=true");
    }

    // ScalarDB talks to MySQL through MariaDB Connector/J and does not bundle MySQL Connector/J.
    // The AWS Advanced JDBC Wrapper, however, defaults to the MySQL Connector/J dialect for a
    // "jdbc:mysql://" URL, so without this the wrapper asks for a driver that is not on the
    // classpath. Users who set the dialect themselves keep their choice.
    //
    // The trailing "3" is MariaDB Connector/J's major version, which the wrapper builds into the
    // dialect name -- it defines no equivalent for any other major version. Moving ScalarDB to a
    // v4 driver therefore needs a wrapper that names a v4 dialect, and this value updated to match.
    if (JdbcUtils.isAwsWrapperUrl(jdbcUrl)
        && !adjustedJdbcUrl.contains(WRAPPER_TARGET_DRIVER_DIALECT_PARAMETER)) {
      adjustedJdbcUrl =
          appendParameter(
              adjustedJdbcUrl, WRAPPER_TARGET_DRIVER_DIALECT_PARAMETER + "=mariadb-connector-j-3");
    }

    return adjustedJdbcUrl;
  }

  @Override
  public Map<String, String> getConnectionProperties(JdbcConfig config) {
    // By default, MariaDB Connector/J sends the INSERTs of a batch to a MariaDB server with the
    // bulk protocol. The protocol sends a FLOAT value in binary, so a DOUBLE column, which ScalarDB
    // uses for FLOAT, stores 0.12 as 0.11999999731779099, and the record no longer matches a
    // condition such as "= 0.12". Without the protocol, the driver still sends the batch in one
    // round trip.
    return Collections.singletonMap("useBulkStmtsForInserts", "false");
  }

  private static String appendParameter(String jdbcUrl, String parameter) {
    return jdbcUrl + (jdbcUrl.contains("?") ? "&" : "?") + parameter;
  }

  @Override
  public void setConnectionToReadOnly(Connection connection, boolean readOnly) {
    // Do nothing. Setting a connection to read-only brings no benefit in MySQL: read-only is
    // enforced at the ScalarDB layer (see ReadOnlyDistributedTransaction) and the read paths
    // only issue SELECTs, while MariaDB Connector/J 3.5.10 and later issue SET SESSION
    // TRANSACTION READ ONLY / READ WRITE, which adds two round trips per read since HikariCP
    // restores the pool default on connection return. TiDB rejects the statement entirely.
  }

  @Override
  public String getTableNamesInNamespaceSql() {
    return "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ?";
  }

  @Override
  public int getMinimumIsolationLevelForConsistentVirtualTableRead() {
    // In MySQL, READ COMMITTED and higher isolation levels guarantee consistent reads
    return Connection.TRANSACTION_READ_COMMITTED;
  }
}

package com.scalar.db.storage.jdbc;

import static com.scalar.db.storage.jdbc.JdbcUtils.shortenIndexNameIfNeeded;

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableSet;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.common.CoreError;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.DateColumn;
import com.scalar.db.io.TimeColumn;
import com.scalar.db.io.TimestampColumn;
import com.scalar.db.io.TimestampTZColumn;
import com.scalar.db.storage.jdbc.query.InsertOnConflictDoUpdateQuery;
import com.scalar.db.storage.jdbc.query.SelectQuery;
import com.scalar.db.storage.jdbc.query.SelectWithLimitQuery;
import com.scalar.db.storage.jdbc.query.UpsertQuery;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.Connection;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class RdbEnginePostgresql extends AbstractRdbEngine {
  private static final Logger logger = LoggerFactory.getLogger(RdbEnginePostgresql.class);
  protected static final String CLUSTERING_ORDER_INDEX_NAME_PREFIX = "index_clustering_order_";
  // libc C.UTF-8 is left out of both sets: its order comes from the C library, and PostgreSQL
  // warns that "the same locale name may have different behavior on different platforms when
  // using the libc provider". The builtin C.UTF-8 and PG_UNICODE_FAST locales order by code point
  // on every platform. https://www.postgresql.org/docs/18/locale.html
  private static final ImmutableSet<String> BINARY_COLLATIONS =
      ImmutableSet.of(
          "\"pg_catalog\".\"C\"",
          "\"pg_catalog\".\"POSIX\"",
          "\"pg_catalog\".\"ucs_basic\"",
          "\"pg_catalog\".\"pg_c_utf8\"",
          "\"pg_catalog\".\"pg_unicode_fast\"");
  private static final ImmutableSet<String> BINARY_DATABASE_COLLATIONS =
      ImmutableSet.of(
          "libc:C", "libc:POSIX", "builtin:C", "builtin:C.UTF-8", "builtin:PG_UNICODE_FAST");
  private final RdbEngineTimeTypePostgresql timeTypeEngine;
  private final boolean mutationsWithArraysSupported;

  RdbEnginePostgresql(JdbcConfig config) {
    timeTypeEngine = new RdbEngineTimeTypePostgresql();
    String jdbcUrl = config.getJdbcUrl();
    mutationsWithArraysSupported =
        !"unspecified".equalsIgnoreCase(getJdbcUrlParameter(jdbcUrl, "stringtype"))
            && !"simple".equals(getJdbcUrlParameter(jdbcUrl, "preferQueryMode"));
  }

  public RdbEnginePostgresql() {
    timeTypeEngine = new RdbEngineTimeTypePostgresql();
    mutationsWithArraysSupported = true;
  }

  /**
   * Returns the value of a parameter in the JDBC URL, or null if the URL doesn't have it. If the
   * URL has the parameter more than once, the last one is returned, which is the one the driver
   * uses.
   */
  @Nullable
  private static String getJdbcUrlParameter(String jdbcUrl, String name) {
    int index = jdbcUrl.indexOf('?');
    if (index < 0) {
      return null;
    }
    String prefix = name + "=";
    String value = null;
    for (String parameter : Splitter.on('&').split(jdbcUrl.substring(index + 1))) {
      if (parameter.startsWith(prefix)) {
        value = parameter.substring(prefix.length());
      }
    }
    return value;
  }

  @Override
  public String[] createSchemaSqls(String fullSchema) {
    return new String[] {"CREATE SCHEMA " + enclose(fullSchema)};
  }

  @Override
  public String[] createSchemaIfNotExistsSqls(String fullSchema) {
    return new String[] {"CREATE SCHEMA IF NOT EXISTS " + enclose(fullSchema)};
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
              + (ifNotExists ? "IF NOT EXISTS " : "")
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
  public String renameTableSql(String namespace, String oldTableName, String newTableName) {
    return "ALTER TABLE "
        + encloseFullTableName(namespace, oldTableName)
        + " RENAME TO "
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
          + " TYPE "
          + columnDefinition
    };
  }

  @Override
  public String internalTableExistsCheckSql() {
    return "SELECT 1 FROM information_schema.tables" + " WHERE table_schema = ? AND table_name = ?";
  }

  @Override
  public String dropIndexSql(String schema, String table, String indexName) {
    return "DROP INDEX " + enclose(schema) + "." + enclose(indexName);
  }

  @Override
  public String[] renameIndexSqls(
      String schema, String table, String column, String oldIndexName, String newIndexName) {
    return new String[] {
      "ALTER INDEX "
          + enclose(schema)
          + "."
          + enclose(oldIndexName)
          + " RENAME TO "
          + enclose(newIndexName)
    };
  }

  @Override
  public boolean isDuplicateTableError(SQLException e) {
    if (e.getSQLState() == null) {
      return false;
    }
    // 42P07: duplicate_table
    return e.getSQLState().equals("42P07");
  }

  @Override
  public boolean isDuplicateKeyError(SQLException e) {
    if (e.getSQLState() == null) {
      return false;
    }
    // 23505: unique_violation
    return e.getSQLState().equals("23505");
  }

  @Override
  public boolean isConflict(SQLException e) {
    if (e.getSQLState() == null) {
      return false;
    }
    // 40001: serialization_failure
    // 40P01: deadlock_detected

    // Do not add the AWS Advanced JDBC Wrapper failover SQLStates (08001, 08S02, 08007) here.
    // A conflict is converted into a RetriableExecutionException by JdbcDatabase, which tells the
    // caller the operation definitely did not apply and is safe to retry. A failover gives no such
    // guarantee: the outcome may be unknown, or the write may already have been applied on the old
    // writer. See RdbEnginePostgresqlTest#isConflict_GivenFailoverSqlStates_ShouldReturnFalse.
    return e.getSQLState().equals("40001") || e.getSQLState().equals("40P01");
  }

  @Override
  public boolean isUndefinedIndexError(SQLException e) {
    if (e.getSQLState() == null) {
      return false;
    }
    // 42704: undefined_object (DROP INDEX returns this)
    // 42P01: undefined_table (ALTER INDEX RENAME returns this, as indexes are relations)
    return e.getSQLState().equals("42704") || e.getSQLState().equals("42P01");
  }

  @Override
  public boolean isDuplicateIndexError(SQLException e) {
    // Since the "IF NOT EXISTS" syntax is used to create an index, we always return false
    return false;
  }

  @Override
  public String enclose(String name) {
    return "\"" + name + "\"";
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
  public String getDataTypeForEngine(DataType scalarDbDataType) {
    switch (scalarDbDataType) {
      case BIGINT:
        return "BIGINT";
      case BLOB:
        return "BYTEA";
      case BOOLEAN:
        return "BOOLEAN";
      case DOUBLE:
        return "DOUBLE PRECISION";
      case FLOAT:
        return "REAL";
      case INT:
        return "INT";
      case TEXT:
        return "TEXT";
      case DATE:
        return "DATE";
      case TIME:
        return "TIME";
      case TIMESTAMP:
        return "TIMESTAMP";
      case TIMESTAMPTZ:
        return "TIMESTAMP WITH TIME ZONE";
      default:
        throw new AssertionError();
    }
  }

  @Override
  @Nullable
  public String getDataTypeForKey(DataType dataType) {
    // The number 10485760 is due to the maximum length of the character column.
    // https://www.postgresql.org/docs/15/datatype-character.html
    if (dataType == DataType.TEXT) {
      return "VARCHAR(10485760)";
    }
    return null;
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
      case BIT:
        if (columnSize != 1) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_WITH_SIZE_NOT_SUPPORTED.buildMessage(
                  typeName, columnSize, columnDescription));
        }
        return DataType.BOOLEAN;
      case SMALLINT:
        if (typeName.equalsIgnoreCase("smallserial")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        logger.info(
            "Data type larger than that of underlying database is assigned: {} ({} to INT)",
            columnDescription,
            typeName);
        return DataType.INT;
      case INTEGER:
        if (typeName.equalsIgnoreCase("serial")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        return DataType.INT;
      case BIGINT:
        if (typeName.equalsIgnoreCase("bigserial")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        logger.warn(
            "Data type that may be smaller than that of underlying database is assigned: {} (PostgreSQL {} to ScalarDB BIGINT)",
            columnDescription,
            typeName);
        return DataType.BIGINT;
      case REAL:
        return DataType.FLOAT;
      case DOUBLE:
        if (!typeName.equalsIgnoreCase("float8")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        return DataType.DOUBLE;
      case CHAR:
      case VARCHAR:
        if (!typeName.equalsIgnoreCase("text")) {
          logger.info(
              "Data type larger than that of underlying database is assigned: {} ({} to TEXT)",
              columnDescription,
              typeName);
        }
        return DataType.TEXT;
      case BINARY:
        return DataType.BLOB;
      case DATE:
        return DataType.DATE;
      case TIME:
        if (typeName.equalsIgnoreCase("timetz")) {
          throw new IllegalArgumentException(
              CoreError.JDBC_IMPORT_DATA_TYPE_NOT_SUPPORTED.buildMessage(
                  typeName, columnDescription));
        }
        return DataType.TIME;
      case TIMESTAMP:
        if (typeName.equalsIgnoreCase("timestamptz")) {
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
        return Types.VARBINARY;
      case DATE:
        return Types.DATE;
      case TIME:
        return Types.TIME;
      case TIMESTAMP:
        return Types.TIMESTAMP;
      case TIMESTAMPTZ:
        return Types.TIMESTAMP_WITH_TIMEZONE;
      default:
        throw new AssertionError();
    }
  }

  @Override
  public String getBinaryTextCollationClause() {
    return "COLLATE \"C\"";
  }

  @SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION")
  @Override
  public Map<String, TextColumnCollation> getTextColumnCollations(
      Connection connection, String namespace, String table) throws SQLException {
    // pg_database.datlocprovider and datlocale only exist on newer versions, hence to_jsonb.
    String sql =
        "SELECT a.attname,"
            + " CASE WHEN a.attcollation = 100 THEN 'default'"
            + " ELSE '\"' || replace(cn.nspname, '\"', '\"\"') || '\".\"'"
            + " || replace(c.collname, '\"', '\"\"') || '\"' END,"
            + " pg_encoding_to_char(d.encoding),"
            + " CASE WHEN a.attcollation <> 100 THEN NULL"
            + " WHEN to_jsonb(d) ->> 'datlocprovider' = 'b'"
            + " THEN 'builtin:' || (to_jsonb(d) ->> 'datlocale')"
            + " WHEN to_jsonb(d) ->> 'datlocprovider' = 'i'"
            + " THEN 'icu:' || coalesce(to_jsonb(d) ->> 'datlocale', to_jsonb(d) ->> 'daticulocale')"
            + " ELSE 'libc:' || d.datcollate END"
            + " FROM pg_attribute a"
            + " JOIN pg_class t ON a.attrelid = t.oid"
            + " JOIN pg_namespace n ON t.relnamespace = n.oid"
            + " LEFT JOIN pg_collation c ON c.oid = a.attcollation"
            + " LEFT JOIN pg_namespace cn ON cn.oid = c.collnamespace"
            + " CROSS JOIN pg_database d"
            + " WHERE n.nspname = ? AND t.relname = ? AND d.datname = current_database()"
            + " AND a.attnum > 0 AND NOT a.attisdropped"
            + " AND a.atttypid IN ('text'::regtype, 'varchar'::regtype, 'bpchar'::regtype)";
    try (PreparedStatement ps = connection.prepareStatement(sql)) {
      ps.setString(1, namespace);
      ps.setString(2, table);
      try (ResultSet rs = ps.executeQuery()) {
        Map<String, TextColumnCollation> collations = new LinkedHashMap<>();
        while (rs.next()) {
          collations.put(
              rs.getString(1),
              new TextColumnCollation(rs.getString(2), rs.getString(3), rs.getString(4)));
        }
        return collations;
      }
    }
  }

  @Override
  public String textColumnCollationSql() {
    // A column type restated without a collation clause takes the default collation of the type,
    // so a column on the database default (oid 100) needs no clause.
    return "SELECT '\"' || replace(cn.nspname, '\"', '\"\"') || '\".\"'"
        + " || replace(c.collname, '\"', '\"\"') || '\"', NULL"
        + " FROM pg_attribute a"
        + " JOIN pg_class t ON a.attrelid = t.oid"
        + " JOIN pg_namespace n ON t.relnamespace = n.oid"
        + " JOIN pg_collation c ON c.oid = a.attcollation"
        + " JOIN pg_namespace cn ON cn.oid = c.collnamespace"
        + " WHERE n.nspname = ? AND t.relname = ? AND a.attname = ?"
        + " AND a.attnum > 0 AND NOT a.attisdropped AND a.attcollation <> 100"
        + " AND a.atttypid IN ('text'::regtype, 'varchar'::regtype, 'bpchar'::regtype)";
  }

  @Override
  public String getCollationClause(TextColumnCollation collation) {
    String name = collation.getCollation();
    return name.equals("default") ? "COLLATE \"default\"" : "COLLATE " + name;
  }

  @Override
  public TextColumnCollationKind classify(TextColumnCollation collation) {
    return TextColumnCollationKind.of(
        isFullUnicodeCharset(collation), isBinaryCollation(collation));
  }

  private boolean isBinaryCollation(TextColumnCollation collation) {
    String name = collation.getCollation();
    if (name.equals("default")) {
      return BINARY_DATABASE_COLLATIONS.contains(collation.getResolvedDefault());
    }
    return BINARY_COLLATIONS.contains(name);
  }

  private boolean isFullUnicodeCharset(TextColumnCollation collation) {
    return "UTF8".equals(collation.getCharset());
  }

  @SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION")
  @Override
  public List<DatabaseTextIssue> getDatabaseTextIssues(Connection connection) throws SQLException {
    String sql =
        "SELECT pg_encoding_to_char(encoding) FROM pg_database WHERE datname = current_database()";
    try (Statement stmt = connection.createStatement();
        ResultSet rs = stmt.executeQuery(sql)) {
      if (rs.next()) {
        String encoding = rs.getString(1);
        return "UTF8".equals(encoding)
            ? Collections.emptyList()
            : Collections.singletonList(
                new DatabaseTextIssue(encoding, DatabaseTextIssue.Kind.PARTIAL_CHARACTER_SET));
      }
      return Collections.emptyList();
    }
  }

  @Override
  public String getTextType(int charLength, boolean isKey) {
    return String.format("VARCHAR(%s)", charLength);
  }

  @Override
  public String computeBooleanValue(boolean value) {
    return Boolean.toString(value);
  }

  @Override
  public String getDriverClassName() {
    return org.postgresql.Driver.class.getName();
  }

  @Override
  public boolean requiresTransactionToFetchIncrementally() {
    // The PostgreSQL driver reads the records of a query with a cursor only when autocommit is off
    return true;
  }

  // With synchronize_seqscans on, a sequential scan of a table larger than a quarter of
  // shared_buffers starts where another sequential scan of the table is reading, or where one
  // stopped partway, as a read of only the first records of a query does. Reading the same scan
  // twice with no changes in between could then return its records in different orders, and a
  // caller that compares the records of the two reads in order, to check that they have not
  // changed, would find a difference that does not exist
  @Override
  @Nullable
  public String getConnectionInitSql() {
    return "SET synchronize_seqscans = off";
  }

  @Override
  public boolean supportsComparisonWithArray(DataType dataType) {
    return true;
  }

  @Override
  public void bindArrayToPreparedStatement(
      PreparedStatement preparedStatement, int index, List<Column<?>> columns) throws SQLException {
    if (columns.get(0).getDataType() == DataType.TEXT) {
      // Leave the type of the array to the database, which takes it from the column. A TEXT column
      // of an imported table can be of a type that PostgreSQL can't compare with an array of
      // strings, such as an enum, or can't use an index for such a comparison, such as CHAR
      preparedStatement.setObject(
          index,
          columns.stream()
              .map(c -> quoteArrayElement(c.getTextValue()))
              .collect(Collectors.joining(",", "{", "}")),
          Types.OTHER);
      return;
    }
    setArray(preparedStatement, index, columns);
  }

  @Override
  public boolean supportsInsertWithArrays() {
    // PostgreSQL doesn't convert a string in an array, which has a type, to some types that a TEXT
    // column of an imported table can be, such as an enum. With stringtype=unspecified, the JDBC
    // driver binds a string without a type, which such a column accepts, so a statement with arrays
    // would fail where a statement for each record succeeds.
    // With preferQueryMode=simple, the JDBC driver writes an array into the statement as a string
    // without a type, for which PostgreSQL can't resolve unnest
    return mutationsWithArraysSupported;
  }

  @Override
  public boolean supportsUpdateAndDeleteWithArrays() {
    // The restrictions on arrays are the same as those for inserts
    return mutationsWithArraysSupported;
  }

  @Override
  public void bindArrayForMutationsToPreparedStatement(
      PreparedStatement preparedStatement, int index, List<Column<?>> columns) throws SQLException {
    setArray(preparedStatement, index, columns);
  }

  @Override
  public int getMaxRowsOfMultiRowInsert(int parametersPerRow) {
    // The JDBC driver allows at most 65,535 parameters in a statement
    return 65535 / parametersPerRow;
  }

  private void setArray(PreparedStatement preparedStatement, int index, List<Column<?>> columns)
      throws SQLException {
    DataType dataType = columns.get(0).getDataType();
    preparedStatement.setArray(
        index,
        preparedStatement
            .getConnection()
            .createArrayOf(getArrayElementTypeName(dataType), toArrayElements(dataType, columns)));
  }

  private static String getArrayElementTypeName(DataType dataType) {
    switch (dataType) {
      case TEXT:
        return "varchar";
      case BOOLEAN:
        return "bool";
      case INT:
        return "int4";
      case BIGINT:
        return "int8";
      case FLOAT:
        return "float4";
      case DOUBLE:
        return "float8";
      case BLOB:
        return "bytea";
      case DATE:
        return "date";
      case TIME:
        return "time";
      case TIMESTAMP:
        return "timestamp";
      case TIMESTAMPTZ:
        return "timestamptz";
      default:
        throw new AssertionError("Unsupported data type: " + dataType);
    }
  }

  private Object[] toArrayElements(DataType dataType, List<Column<?>> columns) {
    // The values of the time types are the same as for a condition with a single value
    RdbEngineTimeTypeStrategy<?, ?, ?, ?> timeTypeStrategy = getTimeTypeStrategy();
    switch (dataType) {
      case BOOLEAN:
        return toArray(columns, Column::getBooleanValue, Boolean[]::new);
      case INT:
        return toArray(columns, Column::getIntValue, Integer[]::new);
      case BIGINT:
        return toArray(columns, Column::getBigIntValue, Long[]::new);
      case FLOAT:
        return toArray(columns, Column::getFloatValue, Float[]::new);
      case DOUBLE:
        return toArray(columns, Column::getDoubleValue, Double[]::new);
      case TEXT:
        return toArray(columns, Column::getTextValue, String[]::new);
      case BLOB:
        return toArray(columns, Column::getBlobValueAsBytes, byte[][]::new);
      case DATE:
        return toArray(
            columns, c -> timeTypeStrategy.convert(encode((DateColumn) c)), Object[]::new);
      case TIME:
        return toArray(
            columns, c -> timeTypeStrategy.convert(encode((TimeColumn) c)), Object[]::new);
      case TIMESTAMP:
        return toArray(
            columns, c -> timeTypeStrategy.convert(encode((TimestampColumn) c)), Object[]::new);
      case TIMESTAMPTZ:
        return toArray(
            columns, c -> timeTypeStrategy.convert(encode((TimestampTZColumn) c)), Object[]::new);
      default:
        throw new AssertionError("Unsupported data type: " + dataType);
    }
  }

  private static <T> T[] toArray(
      List<Column<?>> columns, Function<Column<?>, T> toElement, IntFunction<T[]> generator) {
    return columns.stream()
        .map(c -> c.hasNullValue() ? null : toElement.apply(c))
        .toArray(generator);
  }

  private static String quoteArrayElement(String value) {
    return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
  }

  @Override
  public String tryAddIfNotExistsToCreateIndexSql(String createIndexSql) {
    return createIndexSql.replace("CREATE INDEX", "CREATE INDEX IF NOT EXISTS");
  }

  @Override
  public RdbEngineTimeTypeStrategy<?, ?, ?, ?> getTimeTypeStrategy() {
    return timeTypeEngine;
  }

  @Override
  public String getTableNamesInNamespaceSql() {
    return "SELECT table_name FROM information_schema.tables WHERE table_schema = ?";
  }

  @Override
  public int getMinimumIsolationLevelForConsistentVirtualTableRead() {
    // In PostgreSQL, READ COMMITTED and higher isolation levels guarantee consistent reads
    return Connection.TRANSACTION_READ_COMMITTED;
  }
}

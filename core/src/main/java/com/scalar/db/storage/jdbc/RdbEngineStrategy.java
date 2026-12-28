package com.scalar.db.storage.jdbc;

import com.scalar.db.api.LikeExpression;
import com.scalar.db.api.ScanAll;
import com.scalar.db.api.Selection.Conjunction;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.DateColumn;
import com.scalar.db.io.TimeColumn;
import com.scalar.db.io.TimestampColumn;
import com.scalar.db.io.TimestampTZColumn;
import com.scalar.db.storage.jdbc.query.SelectQuery;
import com.scalar.db.storage.jdbc.query.UpsertQuery;
import com.zaxxer.hikari.HikariConfig;
import java.sql.Connection;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/**
 * An interface to hide the difference between underlying JDBC SQL engines in SQL dialects, error
 * codes, and so on. It's NOT responsible for actually connecting to underlying engines.
 */
public interface RdbEngineStrategy {

  boolean isDuplicateTableError(SQLException e);

  default boolean isCollationClauseRejectedError(SQLException e) {
    return false;
  }

  /**
   * Throws if the exception is caused by the database rejecting a column collation clause.
   *
   * @param e the exception that a DDL statement raised
   * @throws SQLException if the database rejected a column collation clause
   */
  default void throwIfCollationClauseRejectedError(SQLException e) throws SQLException {
    // Do nothing
  }

  boolean isDuplicateKeyError(SQLException e);

  boolean isConflict(SQLException e);

  String getDataTypeForEngine(DataType dataType);

  @Nullable
  String getDataTypeForKey(DataType dataType);

  @Nullable
  default String getDataTypeForSecondaryIndex(DataType dataType) {
    return getDataTypeForKey(dataType);
  }

  DataType getDataTypeForScalarDb(
      JDBCType type,
      String typeName,
      int columnSize,
      int digits,
      String columnDescription,
      @Nullable DataType overrideDataType);

  int getSqlTypes(DataType dataType);

  String getTextType(int charLength, boolean isKey);

  /**
   * Returns the clause that makes a TEXT column compare and sort by UTF-8 bytes.
   *
   * @return the clause, or "" when the engine has no column collation clause
   */
  default String getBinaryTextCollationClause() {
    return "";
  }

  /**
   * Returns a query that reads the collation of a character column, or null when the engine does
   * not restate column collations. The query binds the namespace, the table and the column, and
   * returns at most one row with the collation and the charset, the latter of which may be null.
   *
   * @return the query, or null
   */
  @Nullable
  default String textColumnCollationSql() {
    return null;
  }

  /**
   * Returns the collation and charset of the character columns of a table, keyed by column name as
   * stored. Columns that are not character columns are absent.
   *
   * @param connection the connection to read the catalog with
   * @param namespace the namespace of the table
   * @param table the table name
   * @return the collation of each character column, keyed by column name
   * @throws SQLException if the catalog query fails
   */
  default Map<String, TextColumnCollation> getTextColumnCollations(
      Connection connection, String namespace, String table) throws SQLException {
    return Collections.emptyMap();
  }

  /**
   * Throws an exception if the database rejects every column collation clause.
   *
   * @param connection the connection to read the database setting with
   * @throws SQLException if a column collation clause fails on this database, or if reading the
   *     database setting fails
   */
  default void throwIfCollationClausesRejected(Connection connection) throws SQLException {
    // Do nothing
  }

  /**
   * Returns the collation that columns of the schema get when they declare none, on engines whose
   * column collation clause depends on a database setting.
   *
   * @param connection the connection to read the catalog with
   * @param namespace the schema to read the default collation of
   * @return the default collation, or null when the engine does not read it
   * @throws SQLException if the catalog query fails
   */
  @Nullable
  default String getSchemaDefaultCollation(Connection connection, String namespace)
      throws SQLException {
    return null;
  }

  /**
   * Returns the clause that declares the given collation on a column.
   *
   * @param collation a collation read by {@link #textColumnCollationSql} or {@link
   *     #getTextColumnCollations}
   * @return the clause, or "" when the engine has no column collation clause
   */
  default String getCollationClause(TextColumnCollation collation) {
    return "";
  }

  /**
   * Returns how a TEXT column with the collation orders and stores values.
   *
   * @param collation a collation read by {@link #getTextColumnCollations}
   * @return the kind of the collation
   */
  default TextColumnCollationKind classify(TextColumnCollation collation) {
    return TextColumnCollationKind.CODE_POINT_ORDER;
  }

  /**
   * Returns the database settings that keep TEXT columns from behaving as ScalarDB expects, on
   * engines whose columns cannot choose their encoding or their collation.
   *
   * @param connection the connection to read the settings with
   * @return the issues, empty when the settings have none or the engine does not read them
   * @throws SQLException if the query fails
   */
  default List<DatabaseTextIssue> getDatabaseTextIssues(Connection connection) throws SQLException {
    return Collections.emptyList();
  }

  /**
   * Returns whether importing a table also checks the database encoding, on engines whose column
   * character sets do not reflect the encoding that string parameters go through.
   *
   * @return {@code true} if {@link #getDatabaseTextIssues} applies to imported tables
   */
  default boolean checksDatabaseEncodingOnImport() {
    return false;
  }

  String computeBooleanValue(boolean value);

  String[] createSchemaSqls(String fullSchema);

  String[] createSchemaIfNotExistsSqls(String fullSchema);

  default void throwIfInvalidNamespaceName(String namespaceName) {}

  default void throwIfInvalidTableName(String tableName) {}

  String createTableInternalPrimaryKeyClause(
      boolean hasDescClusteringOrder, TableMetadata metadata);

  String[] createTableInternalSqlsAfterCreateTable(
      boolean hasDifferentClusteringOrders,
      String schema,
      String table,
      TableMetadata metadata,
      boolean ifNotExists);

  String tryAddIfNotExistsToCreateTableSql(String createTableSql);

  boolean isDuplicateSchemaError(SQLException e);

  String deleteMetadataSchemaSql(String metadataSchema);

  String dropNamespaceSql(String namespace);

  default String truncateTableSql(String namespace, String table) {
    return "TRUNCATE TABLE " + encloseFullTableName(namespace, table);
  }

  default String[] dropColumnSql(String namespace, String table, String columnName) {
    return new String[] {
      "ALTER TABLE "
          + encloseFullTableName(namespace, table)
          + " DROP COLUMN "
          + enclose(columnName)
    };
  }

  default String renameColumnSql(
      String namespace,
      String table,
      String oldColumnName,
      String newColumnName,
      String columnDefinition) {
    return "ALTER TABLE "
        + encloseFullTableName(namespace, table)
        + " RENAME COLUMN "
        + enclose(oldColumnName)
        + " TO "
        + enclose(newColumnName);
  }

  /**
   * Returns whether {@link #renameColumnSql} uses its {@code columnDefinition} argument.
   *
   * @return {@code true} if the rename statement restates the column type
   */
  default boolean renameColumnRestatesType() {
    return false;
  }

  String renameTableSql(String namespace, String oldTableName, String newTableName);

  String[] alterColumnTypeSql(
      String namespace, String table, String columnName, String columnDefinition);

  /**
   * Returns a parameterized SQL that checks whether the specified table exists by querying the
   * database's system catalog. The returned SQL uses {@code ?} placeholders for the schema and
   * table name; use {@link #bindInternalTableExistsCheckParams(PreparedStatement, String, String)}
   * to bind them. Unlike a direct {@code SELECT} against the target table, the returned SQL
   * succeeds (returning zero rows) when the table does not exist, so it avoids the noisy
   * server-side error log that the underlying driver/database emits for an undefined-table error.
   *
   * @return a SQL string with {@code ?} placeholders whose result set is non-empty iff the table
   *     exists
   */
  String internalTableExistsCheckSql();

  /**
   * Binds the schema and table parameters of the SQL returned by {@link
   * #internalTableExistsCheckSql()}. The default binds {@code schema} to parameter 1 and {@code
   * table} to parameter 2. Engines whose SQL has a different parameter shape (e.g., SQLite, which
   * keys on a composite {@code schema$table} name) override this.
   *
   * @param preparedStatement the prepared statement built from {@link
   *     #internalTableExistsCheckSql()}
   * @param schema the schema (namespace) name
   * @param table the table name
   * @throws SQLException if a database access error occurs while binding parameters
   */
  default void bindInternalTableExistsCheckParams(
      PreparedStatement preparedStatement, String schema, String table) throws SQLException {
    preparedStatement.setString(1, schema);
    preparedStatement.setString(2, table);
  }

  default String createIndexSql(
      String schema, String table, String indexName, String indexedColumn) {
    return "CREATE INDEX "
        + enclose(indexName)
        + " ON "
        + encloseFullTableName(schema, table)
        + " ("
        + enclose(indexedColumn)
        + ")";
  }

  String dropIndexSql(String schema, String table, String indexName);

  /**
   * Returns {@code true} if this RDB engine requires an explicit index drop before dropping a
   * column that has a secondary index. Some engines (e.g. SQL Server, SQLite) do not automatically
   * drop the index when the column is dropped.
   *
   * @return {@code true} if an explicit index drop is required before dropping a column that has a
   *     secondary index, {@code false} otherwise
   */
  default boolean requiresExplicitDropIndexBeforeDropColumn() {
    return false;
  }

  /**
   * Returns {@code true} if this RDB engine allows an UPDATE statement to assign a value to a
   * primary key column. Some engines (e.g. Spanner) reject such an assignment even when the value
   * does not change.
   *
   * @return {@code true} if an UPDATE statement can assign a value to a primary key column, {@code
   *     false} otherwise
   */
  default boolean isPrimaryKeyColumnAssignableInUpdate() {
    return true;
  }

  String[] renameIndexSqls(
      String schema, String table, String column, String oldIndexName, String newIndexName);

  /**
   * Enclose the target (schema, table or column) to use reserved words and special characters.
   *
   * @param name The target name to enclose
   * @return An enclosed string of the target name
   */
  String enclose(String name);

  default String encloseFullTableName(String schema, String table) {
    return enclose(schema) + "." + enclose(table);
  }

  SelectQuery buildSelectWithLimitQuery(SelectQuery.Builder builder, int limit);

  UpsertQuery buildUpsertQuery(UpsertQuery.Builder builder);

  String getDriverClassName();

  default void throwIfImportNotSupported() {}

  /**
   * Returns a SQL statement that retrieves the engine-specific attributes of the columns of a table
   * to import, or {@code null} if the standard JDBC metadata ({@code IS_GENERATEDCOLUMN} and {@code
   * IS_AUTOINCREMENT} of {@link java.sql.DatabaseMetaData#getColumns(String, String, String,
   * String)}) is enough to detect the columns that prevent the table from being imported.
   *
   * <p>The statement takes two placeholders, the schema name and the table name in this order, and
   * returns one row per column. Each row is passed to {@link
   * #validateImportColumnAttributes(ResultSet, String, String, Set)}.
   *
   * @return a SQL statement with {@code ?} placeholders, or {@code null} if the engine does not
   *     need an engine-specific check
   */
  @Nullable
  default String importColumnAttributesSql() {
    return null;
  }

  /**
   * Validates a row of the result set of {@link #importColumnAttributesSql()}, i.e., the
   * engine-specific attributes of a column of a table to import.
   *
   * @param resultSet a result set positioned at the row to validate
   * @param namespace the namespace of the table to import
   * @param table the name of the table to import
   * @param primaryKeyColumnNames the names of the primary key columns of the table to import
   * @throws IllegalArgumentException if the column prevents the table from being imported, e.g., a
   *     generated column or an auto-increment column
   * @throws SQLException if reading the result set fails
   */
  default void validateImportColumnAttributes(
      ResultSet resultSet, String namespace, String table, Set<String> primaryKeyColumnNames)
      throws SQLException {}

  /**
   * Return properly-preprocessed like pattern for each underlying database.
   *
   * @param likeExpression A like conditional expression
   * @return The properly-preprocessed like pattern
   */
  default String getPattern(LikeExpression likeExpression) {
    return likeExpression.getTextValue();
  }

  /**
   * Return properly-preprocessed escape character for each underlying database. Return null if the
   * escape clause must be excluded.
   *
   * @param likeExpression A like conditional expression
   * @return The properly-preprocessed escape character
   */
  default @Nullable String getEscape(LikeExpression likeExpression) {
    return likeExpression.getEscape();
  }

  boolean isUndefinedIndexError(SQLException e);

  boolean isDuplicateIndexError(SQLException e);

  String tryAddIfNotExistsToCreateIndexSql(String createIndexSql);

  default @Nullable String getCatalogName(String namespace) {
    return null;
  }

  default @Nullable String getSchemaName(String namespace) {
    return namespace;
  }

  default LocalDate encode(DateColumn column) {
    assert column.getDateValue() != null;
    return column.getDateValue();
  }

  default LocalTime encode(TimeColumn column) {
    assert column.getTimeValue() != null;
    return column.getTimeValue();
  }

  default LocalDateTime encode(TimestampColumn column) {
    assert column.getTimestampValue() != null;
    return column.getTimestampValue();
  }

  default OffsetDateTime encode(TimestampTZColumn column) {
    assert column.getTimestampTZValue() != null;
    return column.getTimestampTZValue().atOffset(ZoneOffset.UTC);
  }

  default void bindBlobColumnToPreparedStatement(
      PreparedStatement preparedStatement, int index, byte[] bytes) throws SQLException {
    preparedStatement.setBytes(index, bytes);
  }

  /**
   * Returns whether a comparison of a column of the given data type with an array of values, in the
   * form of {@code column=ANY(?)}, matches the same records as the equality conditions with each of
   * the values connected with OR, whether or not the database uses an index for it. For the data
   * types for which this method returns true, the equality conditions of a selection are merged
   * into such a comparison.
   *
   * @param dataType the data type of the column
   * @return true if such a comparison matches the same records, false if it doesn't or if the
   *     database doesn't support it
   */
  default boolean supportsComparisonWithArray(DataType dataType) {
    return false;
  }

  /**
   * Binds the values of the given columns to a prepared statement as an array. This method is
   * called only for the data types for which {@link #supportsComparisonWithArray} returns true.
   *
   * @param preparedStatement the prepared statement
   * @param index the index of the parameter to bind the array to
   * @param columns the columns that have the values, which are of the same data type and not null
   * @throws SQLException if binding the array fails
   */
  default void bindArrayToPreparedStatement(
      PreparedStatement preparedStatement, int index, List<Column<?>> columns) throws SQLException {
    throw new UnsupportedOperationException();
  }

  /**
   * Returns whether a comparison of a column of the given data type with a list of values, in the
   * form of {@code column IN (?, ?, ...)}, matches the same records as the equality conditions with
   * each of the values connected with OR, whether or not the database uses an index for it. For the
   * data types for which {@link #supportsComparisonWithArray} returns false, the equality
   * conditions of a selection are merged into such a comparison only if this method returns true.
   *
   * @param dataType the data type of the column
   * @return true if such a comparison matches the same records, false if it doesn't
   */
  default boolean supportsComparisonWithList(DataType dataType) {
    return true;
  }

  /**
   * Returns whether the database can insert records with an INSERT statement that takes an array of
   * the values of each column, in the form of {@code INSERT INTO table (column1, column2, ...)
   * SELECT * FROM unnest(?, ?, ...)}, with the same results as inserting each record with its own
   * INSERT statement. If this method returns true, the records that a mutation inserts into the
   * same columns of a table are inserted with such a statement.
   *
   * @return true if the database can insert records with such a statement
   */
  default boolean supportsInsertWithArrays() {
    return false;
  }

  /**
   * Returns whether the database can update and delete records with a statement that takes an array
   * of the values of each parameter, with the same results as updating or deleting each record with
   * its own statement, and locks the records in the order of the arrays. Records are updated in the
   * form of {@code UPDATE table t1 SET column1=t2.p1, ... FROM unnest(?, ?, ...) AS t2(p1, p2, ...)
   * WHERE t1.key1=t2.p2 AND ...}, and deleted in the form of {@code DELETE FROM table t1 USING
   * unnest(?, ?, ...) AS t2(p1, p2, ...) WHERE t1.key1=t2.p1 AND ...}. If this method returns true,
   * the records of a mutation's conditional updates or deletes that have the same SQL are updated
   * or deleted with such a statement.
   *
   * @return true if the database can update and delete records with such statements
   */
  default boolean supportsUpdateAndDeleteWithArrays() {
    return false;
  }

  /**
   * Binds the values of the given columns to a prepared statement as an array, for a statement that
   * writes records and takes an array of the values of each column or parameter. This method is
   * called only if {@link #supportsInsertWithArrays} or {@link #supportsUpdateAndDeleteWithArrays}
   * returns true.
   *
   * @param preparedStatement the prepared statement
   * @param index the index of the parameter to bind the array to
   * @param columns the columns that have the values, which are of the same data type and can be
   *     null
   * @throws SQLException if binding the array fails
   */
  default void bindArrayForMutationsToPreparedStatement(
      PreparedStatement preparedStatement, int index, List<Column<?>> columns) throws SQLException {
    throw new UnsupportedOperationException();
  }

  /**
   * Returns the maximum number of rows that an INSERT statement with multiple rows of values, in
   * the form of {@code INSERT INTO table (...) VALUES (?, ...), (?, ...), ...}, can have. If {@link
   * #supportsInsertWithArrays} returns false, the records that a mutation inserts into the same
   * columns of a table are inserted with such statements, each of which has at most this number of
   * rows.
   *
   * @param parametersPerRow the number of parameters in a row
   * @return the maximum number of rows, or 1 if the database doesn't support such a statement. It
   *     can be 0 if a single row exceeds the limit on parameters, in which case each record is
   *     inserted with its own statement
   */
  default int getMaxRowsOfMultiRowInsert(int parametersPerRow) {
    return 1;
  }

  /**
   * Returns the maximum total length of the TEXT and BLOB values, in characters and bytes, that an
   * INSERT statement with multiple rows of values can take. A record whose values are longer than
   * this is inserted with its own statement.
   *
   * @return the maximum total length of the TEXT and BLOB values
   */
  default int getMaxTextAndBlobLengthOfMultiRowInsert() {
    return Integer.MAX_VALUE;
  }

  /**
   * Returns the maximum number of records that a statement that takes the values of each record as
   * a row of a subquery can update or delete, in the form of {@code UPDATE (SELECT ? AS p1, ? AS
   * p2, ... UNION ALL SELECT ?, ?, ...) t2 STRAIGHT_JOIN table t1 FORCE INDEX (PRIMARY) ON
   * t1.key1=t2.p2 AND ... SET t1.column1=t2.p1, ... WHERE ...} or {@code DELETE table FROM (SELECT
   * ? AS p1, ... UNION ALL SELECT ?, ...) t2 STRAIGHT_JOIN table FORCE INDEX (PRIMARY) ON
   * table.key1=t2.p1 AND ... WHERE ...}. Such a statement must have the same results as updating or
   * deleting each record with its own statement, and lock the records in the order of the rows. If
   * {@link #supportsUpdateAndDeleteWithArrays} returns false and this method returns more than 1,
   * the records of a mutation's conditional updates or deletes that have the same SQL are updated
   * or deleted with such statements, each of which has at most this number of records.
   *
   * @param parametersPerRow the number of parameters in a row
   * @return the maximum number of records, or 1 if the database doesn't support such a statement.
   *     It can be 0 if a single row exceeds the limit on parameters
   */
  default int getMaxRowsOfMultiRowUpdateAndDelete(int parametersPerRow) {
    return 1;
  }

  /**
   * Returns the maximum total length of the TEXT and BLOB values, in characters and bytes, that a
   * statement that updates or deletes records with a subquery of their values can take. A record
   * whose values are longer than this is updated or deleted with a statement that has only its
   * values.
   *
   * @return the maximum total length of the TEXT and BLOB values
   */
  default int getMaxTextAndBlobLengthOfMultiRowUpdateAndDelete() {
    return Integer.MAX_VALUE;
  }

  /**
   * Returns whether a statement that updates or deletes records with a subquery of their values can
   * compare a column of the table with the given value in the subquery, with the same result as a
   * comparison with a constant. If this method returns false for a value of a primary key or a
   * condition, the records are updated or deleted with a statement for each record.
   *
   * @param value the value to compare a column of the table with
   * @return true if such a statement can compare a column with the value, false if it can't
   */
  default boolean supportsComparisonWithValueInSubquery(Column<?> value) {
    return true;
  }

  default DateColumn parseDateColumn(ResultSet resultSet, String columnName) throws SQLException {
    return DateColumn.of(columnName, resultSet.getObject(columnName, LocalDate.class));
  }

  default TimeColumn parseTimeColumn(ResultSet resultSet, String columnName) throws SQLException {
    return TimeColumn.ofStrict(columnName, resultSet.getObject(columnName, LocalTime.class));
  }

  default TimestampColumn parseTimestampColumn(ResultSet resultSet, String columnName)
      throws SQLException {
    return TimestampColumn.ofStrict(
        columnName, resultSet.getObject(columnName, LocalDateTime.class));
  }

  default TimestampTZColumn parseTimestampTZColumn(ResultSet resultSet, String columnName)
      throws SQLException {
    OffsetDateTime offsetDateTime = resultSet.getObject(columnName, OffsetDateTime.class);
    if (offsetDateTime == null) {
      return TimestampTZColumn.ofNull(columnName);
    } else {
      return TimestampTZColumn.ofStrict(columnName, offsetDateTime.toInstant());
    }
  }

  /**
   * Return the connection properties for the underlying database.
   *
   * @param config the JDBC configuration
   * @return a map where key=property_name and value=property_value
   */
  default Map<String, String> getConnectionProperties(JdbcConfig config) {
    return Collections.emptyMap();
  }

  /**
   * Adjust the JDBC URL for the underlying database if needed.
   *
   * @param jdbcUrl the original JDBC URL
   * @return the adjusted JDBC URL
   */
  default String adjustJdbcUrl(String jdbcUrl) {
    return jdbcUrl;
  }

  RdbEngineTimeTypeStrategy<?, ?, ?, ?> getTimeTypeStrategy();

  default String getProjectionsSqlForSelectQuery(TableMetadata metadata, List<String> projections) {
    if (projections.isEmpty()) {
      return "*";
    }
    return projections.stream().map(this::enclose).collect(Collectors.joining(","));
  }

  default String getOrderingColumnSql(String schema, String table, String columnName) {
    return enclose(columnName);
  }

  /**
   * Throws an exception if the given SQLWarning is a duplicate index warning.
   *
   * @param warning the SQLWarning to check
   * @throws SQLException if the warning is a duplicate index warning
   */
  default void throwIfDuplicatedIndexWarning(SQLWarning warning) throws SQLException {
    // Do nothing
  }

  /**
   * Throws an exception if renaming the column is not supported in the underlying database.
   *
   * @param columnName the current name of the column to rename
   * @param tableMetadata the current table metadata
   * @throws UnsupportedOperationException if renaming the column is not supported
   */
  default void throwIfRenameColumnNotSupported(String columnName, TableMetadata tableMetadata) {}

  /**
   * Throws an exception if altering the column type is not supported in the underlying database.
   *
   * @param from the source data type
   * @param to the target data type
   * @throws UnsupportedOperationException if altering the column type is not supported
   */
  default void throwIfAlterColumnTypeNotSupported(DataType from, DataType to) {}

  default void setConnectionToReadOnly(Connection connection, boolean readOnly)
      throws SQLException {
    connection.setReadOnly(readOnly);
  }

  /**
   * Throws an exception if a cross-partition scan operation with ordering on a blob column is
   * specified and is not supported in the underlying storage.
   *
   * @param scanAll the ScanAll operation
   * @param metadata the table metadata
   * @throws UnsupportedOperationException if the ScanAll operation contains an ordering on a blob
   *     column, and it is not supported in the underlying storage
   */
  default void throwIfCrossPartitionScanOrderingOnBlobColumnNotSupported(
      ScanAll scanAll, TableMetadata metadata) {}

  /**
   * Throws an exception if one of the conjunctions column is not supported in the underlying
   * storage.
   *
   * @param conjunctions a set of conjunction
   * @param metadata the table metadata
   * @throws UnsupportedOperationException if one of the conjunctions column is not supported in the
   *     underlying storage
   */
  default void throwIfConjunctionsColumnNotSupported(
      Set<Conjunction> conjunctions, TableMetadata metadata) {}

  String getTableNamesInNamespaceSql();

  /**
   * Returns the minimum isolation level required to ensure consistent reads across virtual tables.
   *
   * <p>A virtual table read involves querying multiple underlying source tables. When using a lower
   * isolation level, there is a risk of observing an inconsistent snapshot where data from
   * different source tables reflects different points in time. This method returns the minimum
   * isolation level that guarantees a consistent snapshot across all source tables involved in a
   * virtual table read.
   *
   * <p>A virtual table is read with a single SELECT statement on the view that joins its source
   * tables, so the returned level only has to make that one statement read all source tables as of
   * the same point in time.
   *
   * @return the minimum isolation level required for consistent virtual table reads
   */
  int getMinimumIsolationLevelForConsistentVirtualTableRead();

  /**
   * Returns whether explicit commit is required for single operations.
   *
   * <p>When this method returns true, single operations (get, put, delete) will use explicit
   * transaction control (setAutoCommit(false) and commit()) instead of relying on autocommit mode.
   *
   * @param isolationLevel the transaction isolation level
   * @return true if explicit commit is required, false otherwise
   */
  default boolean requiresExplicitCommit(int isolationLevel) {
    return false;
  }

  /**
   * Returns whether the JDBC driver needs a transaction to read the records of a query one fetch at
   * a time. When this method returns true, a query outside a transaction reads all its records at
   * once.
   *
   * @return true if the driver needs a transaction to read the records of a query one fetch at a
   *     time, false otherwise
   */
  default boolean requiresTransactionToFetchIncrementally() {
    return false;
  }

  /**
   * Returns the SQL statement to execute on each new connection of the connection pools that use
   * autocommit.
   *
   * @return the SQL statement, or null if no statement is needed
   */
  @Nullable
  default String getConnectionInitSql() {
    return null;
  }

  /**
   * Returns the highest isolation level supported by the underlying database.
   *
   * @return the highest isolation level
   */
  default int getHighestIsolationLevel() {
    return Connection.TRANSACTION_SERIALIZABLE;
  }

  /**
   * Configure the credentials
   *
   * @param config the JdbcConfig object containing the connection credentials, such as username and
   *     password
   * @param connectionConfig the HikariConfig object where the connection credentials will be set
   */
  default void setConnectionCredentials(JdbcConfig config, HikariConfig connectionConfig) {
    config.getUsername().ifPresent(connectionConfig::setUsername);
    config.getPassword().ifPresent(connectionConfig::setPassword);
  }

  default String[] dropTableInternalSqlsBeforeDropTable(
      String schema, String table, TableMetadata metadata) {
    return new String[] {};
  }
}

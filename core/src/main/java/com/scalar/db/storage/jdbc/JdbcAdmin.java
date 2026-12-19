package com.scalar.db.storage.jdbc;

import static com.scalar.db.storage.jdbc.JdbcUtils.getJdbcType;
import static com.scalar.db.storage.jdbc.JdbcUtils.shortenIndexNameIfNeeded;
import static com.scalar.db.util.ScalarDbUtils.getFullTableName;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import com.google.inject.Inject;
import com.scalar.db.api.DistributedStorageAdmin;
import com.scalar.db.api.Scan.Ordering.Order;
import com.scalar.db.api.StorageInfo;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.api.VirtualTableInfo;
import com.scalar.db.api.VirtualTableJoinType;
import com.scalar.db.common.CoreError;
import com.scalar.db.common.StorageInfoImpl;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.io.DataType;
import com.scalar.db.util.ThrowableConsumer;
import com.scalar.db.util.ThrowableFunction;
import com.scalar.db.util.ThrowableSupplier;
import com.zaxxer.hikari.HikariDataSource;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION")
@ThreadSafe
public class JdbcAdmin implements DistributedStorageAdmin {
  private static final Logger logger = LoggerFactory.getLogger(JdbcAdmin.class);

  /**
   * The name of a table in the same namespace whose TEXT key columns the new table copies the
   * collation from, so a join between the two tables on the key compares like collations. ScalarDB
   * sets this option on its own {@code createTable} calls. It is internal and not for users: its
   * meaning can change without notice.
   */
  public static final String COLLATION_SOURCE_TABLE = "scalardb.internal.collation_source_table";

  @VisibleForTesting static final String JDBC_COL_COLUMN_NAME = "COLUMN_NAME";
  @VisibleForTesting static final String JDBC_COL_KEY_SEQ = "KEY_SEQ";
  @VisibleForTesting static final String JDBC_COL_DATA_TYPE = "DATA_TYPE";
  @VisibleForTesting static final String JDBC_COL_TYPE_NAME = "TYPE_NAME";
  @VisibleForTesting static final String JDBC_COL_COLUMN_SIZE = "COLUMN_SIZE";
  @VisibleForTesting static final String JDBC_COL_DECIMAL_DIGITS = "DECIMAL_DIGITS";
  @VisibleForTesting static final String JDBC_COL_IS_AUTOINCREMENT = "IS_AUTOINCREMENT";
  @VisibleForTesting static final String JDBC_COL_IS_GENERATEDCOLUMN = "IS_GENERATEDCOLUMN";

  private static final String INDEX_NAME_PREFIX = "index";

  /**
   * The maximum number of retries for a conflict error on a catalog statement. Conflict errors here
   * are transient: one statement is one transaction on this path, so re-executing the statement
   * after a rollback is safe.
   *
   * <p>Two consecutive retries is the worst case measured while reproducing the Oracle {@code
   * ORA-08177} leaf split, which is the only engine this was measured on. It is not the bound that
   * matters for the others: a deadlock or a serialization failure is settled by the server before
   * the error is returned, so a retry either succeeds or meets a genuinely contended table. This
   * bound therefore has ample headroom in both cases.
   *
   * <p>No backoff is applied. See {@link #executeWithConflictRetry} for why, and for why errors
   * reported only after a lock wait are retried under the same bound.
   */
  @VisibleForTesting static final int MAX_CONFLICT_RETRY_COUNT = 10;

  private final RdbEngineStrategy rdbEngine;
  private final boolean columnCollationEnabled;
  private final String createdTextCollationClause;
  // The settings belong to the database, and importTable adds its TEXT transaction metadata
  // columns one by one, so each table is checked once per admin.
  private final Set<String> tablesCheckedForDatabaseTextSettings = ConcurrentHashMap.newKeySet();
  private final HikariDataSource dataSource;
  private final String metadataSchema;
  private final TableMetadataService tableMetadataService;
  private final NamespaceMetadataService namespaceMetadataService;
  private final VirtualTableMetadataService virtualTableMetadataService;
  private final boolean requiresExplicitCommit;

  @Inject
  public JdbcAdmin(DatabaseConfig databaseConfig) {
    this(new JdbcConfig(databaseConfig));
  }

  private JdbcAdmin(JdbcConfig config) {
    this(config, RdbEngineFactory.create(config));
  }

  private JdbcAdmin(JdbcConfig config, RdbEngineStrategy rdbEngine) {
    this(config, rdbEngine, JdbcUtils.initDataSourceForAdmin(config, rdbEngine));
  }

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public JdbcAdmin(HikariDataSource dataSource, JdbcConfig config) {
    this(config, RdbEngineFactory.create(config), dataSource);
  }

  private JdbcAdmin(JdbcConfig config, RdbEngineStrategy rdbEngine, HikariDataSource dataSource) {
    this(
        config,
        rdbEngine,
        dataSource,
        JdbcUtils.requiresExplicitCommit(dataSource, rdbEngine),
        null,
        null,
        null);
  }

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public JdbcAdmin(HikariDataSource dataSource, JdbcConfig config, boolean requiresExplicitCommit) {
    this(
        config,
        RdbEngineFactory.create(config),
        dataSource,
        requiresExplicitCommit,
        null,
        null,
        null);
  }

  @VisibleForTesting
  JdbcAdmin(
      HikariDataSource dataSource,
      JdbcConfig config,
      VirtualTableMetadataService virtualTableMetadataService,
      boolean requiresExplicitCommit) {
    this(
        config,
        RdbEngineFactory.create(config),
        dataSource,
        requiresExplicitCommit,
        null,
        null,
        virtualTableMetadataService);
  }

  @VisibleForTesting
  JdbcAdmin(
      HikariDataSource dataSource,
      JdbcConfig config,
      TableMetadataService tableMetadataService,
      NamespaceMetadataService namespaceMetadataService,
      VirtualTableMetadataService virtualTableMetadataService,
      boolean requiresExplicitCommit) {
    this(
        config,
        RdbEngineFactory.create(config),
        dataSource,
        requiresExplicitCommit,
        tableMetadataService,
        namespaceMetadataService,
        virtualTableMetadataService);
  }

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  private JdbcAdmin(
      JdbcConfig config,
      RdbEngineStrategy rdbEngine,
      HikariDataSource dataSource,
      boolean requiresExplicitCommit,
      @Nullable TableMetadataService tableMetadataService,
      @Nullable NamespaceMetadataService namespaceMetadataService,
      @Nullable VirtualTableMetadataService virtualTableMetadataService) {
    this.rdbEngine = rdbEngine;
    columnCollationEnabled = config.isColumnCollationEnabled();
    createdTextCollationClause =
        columnCollationEnabled ? rdbEngine.getBinaryTextCollationClause() : "";
    this.dataSource = dataSource;
    metadataSchema = config.getMetadataSchema();
    this.requiresExplicitCommit = requiresExplicitCommit;
    this.tableMetadataService =
        tableMetadataService != null
            ? tableMetadataService
            : new TableMetadataService(
                metadataSchema, rdbEngine, createdTextCollationClause, requiresExplicitCommit);
    this.namespaceMetadataService =
        namespaceMetadataService != null
            ? namespaceMetadataService
            : new NamespaceMetadataService(
                metadataSchema, rdbEngine, createdTextCollationClause, requiresExplicitCommit);
    this.virtualTableMetadataService =
        virtualTableMetadataService != null
            ? virtualTableMetadataService
            : new VirtualTableMetadataService(
                metadataSchema, rdbEngine, createdTextCollationClause, requiresExplicitCommit);
  }

  private static boolean hasDescClusteringOrder(TableMetadata metadata) {
    return metadata.getClusteringKeyNames().stream()
        .anyMatch(c -> metadata.getClusteringOrder(c) == Order.DESC);
  }

  @VisibleForTesting
  static boolean hasDifferentClusteringOrders(TableMetadata metadata) {
    boolean hasAscOrder = false;
    boolean hasDescOrder = false;
    for (Order order : metadata.getClusteringOrders().values()) {
      if (order == Order.ASC) {
        hasAscOrder = true;
      } else {
        hasDescOrder = true;
      }
    }
    return hasAscOrder && hasDescOrder;
  }

  @Override
  public void createNamespace(String namespace, Map<String, String> options)
      throws ExecutionException {
    rdbEngine.throwIfInvalidNamespaceName(namespace);

    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            execute(
                connection,
                rdbEngine,
                rdbEngine.createSchemaSqls(namespace),
                requiresExplicitCommit);
            createMetadataSchemaIfNotExists(connection);
            createNamespacesTableIfNotExists(connection);
            namespaceMetadataService.insertIntoNamespacesTable(connection, namespace);
          });
    } catch (SQLException e) {
      throw new ExecutionException("Creating the " + namespace + " schema failed", e);
    }
  }

  @Override
  public void createTable(
      String namespace, String table, TableMetadata metadata, Map<String, String> options)
      throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            createMetadataSchemaIfNotExists(connection);
            createTableInternal(
                connection,
                namespace,
                table,
                metadata,
                false,
                getSourceKeyCollationClauses(connection, namespace, metadata, options));
            addTableMetadata(connection, namespace, table, metadata, true, false);
            if (columnCollationEnabled
                && metadata.getColumnDataTypes().containsValue(DataType.TEXT)) {
              warnAboutDatabaseTextSettings(connection, namespace, table);
            }
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          "Creating the " + getFullTableName(namespace, table) + " table failed ", e);
    }
  }

  private Map<String, String> getSourceKeyCollationClauses(
      Connection connection,
      String namespace,
      TableMetadata metadata,
      @Nullable Map<String, String> options)
      throws SQLException {
    String sourceTable = options == null ? null : options.get(COLLATION_SOURCE_TABLE);
    if (sourceTable == null || engineLacksColumnCollations()) {
      return ImmutableMap.of();
    }
    Map<String, TextColumnCollation> sourceCollations =
        rdbEngine.getTextColumnCollations(connection, namespace, sourceTable);
    // A COLLATE clause needs MAX_STRING_SIZE=EXTENDED on Oracle, so a key that already gets the
    // schema's default collation declares none when the setting is off.
    String schemaDefault =
        columnCollationEnabled ? null : rdbEngine.getSchemaDefaultCollation(connection, namespace);
    ImmutableMap.Builder<String, String> clauses = ImmutableMap.builder();
    for (String columnName :
        Iterables.concat(metadata.getPartitionKeyNames(), metadata.getClusteringKeyNames())) {
      if (metadata.getColumnDataType(columnName) == DataType.TEXT) {
        TextColumnCollation source = sourceCollations.get(columnName);
        if (schemaDefault != null
            && source != null
            && schemaDefault.equals(source.getCollation())) {
          clauses.put(columnName, "");
        } else {
          clauses.put(columnName, getCollationClauseOrCreated(sourceCollations, columnName));
        }
      }
    }
    return clauses.build();
  }

  @VisibleForTesting
  void createTableInternal(
      Connection connection,
      String schema,
      String table,
      TableMetadata metadata,
      boolean ifNotExists)
      throws SQLException {
    createTableInternal(connection, schema, table, metadata, ifNotExists, Collections.emptyMap());
  }

  @VisibleForTesting
  void createTableInternal(
      Connection connection,
      String schema,
      String table,
      TableMetadata metadata,
      boolean ifNotExists,
      Map<String, String> sourceKeyCollationClauses)
      throws SQLException {
    rdbEngine.throwIfInvalidTableName(table);

    String createTableStatement = "CREATE TABLE " + encloseFullTableName(schema, table) + "(";
    // Order the columns for their creation by (partition keys >> clustering keys >> other columns)
    LinkedHashSet<String> sortedColumnNames =
        Sets.newLinkedHashSet(
            Iterables.concat(
                metadata.getPartitionKeyNames(),
                metadata.getClusteringKeyNames(),
                metadata.getColumnNames()));
    // Add columns definition
    createTableStatement +=
        sortedColumnNames.stream()
            .map(
                columnName ->
                    enclose(columnName)
                        + " "
                        + getVendorDbColumnDefinition(
                            metadata, columnName, sourceKeyCollationClauses))
            .collect(Collectors.joining(","));

    // Add primary key definition
    createTableStatement +=
        ", "
            + rdbEngine.createTableInternalPrimaryKeyClause(
                hasDescClusteringOrder(metadata), metadata);
    createTable(
        connection,
        rdbEngine,
        createTableStatement,
        ifNotExists,
        schema,
        table,
        requiresExplicitCommit);
    createTableInternalSqlsAfterCreateTable(connection, schema, table, metadata, ifNotExists);
    createIndex(connection, schema, table, metadata, ifNotExists);
  }

  private void createTableInternalSqlsAfterCreateTable(
      Connection connection,
      String schema,
      String table,
      TableMetadata metadata,
      boolean ifNotExists)
      throws SQLException {
    String[] stmts =
        rdbEngine.createTableInternalSqlsAfterCreateTable(
            hasDifferentClusteringOrders(metadata), schema, table, metadata, ifNotExists);
    try {
      execute(
          connection,
          rdbEngine,
          stmts,
          requiresExplicitCommit,
          ifNotExists ? null : rdbEngine::throwIfDuplicatedIndexWarning);
    } catch (SQLException e) {
      if (!(ifNotExists && rdbEngine.isDuplicateIndexError(e))) {
        throw e;
      }
    }
  }

  private void createIndex(
      Connection connection,
      String schema,
      String table,
      TableMetadata metadata,
      boolean ifNotExists)
      throws SQLException {
    for (String indexedColumn : metadata.getSecondaryIndexNames()) {
      createIndex(connection, schema, table, indexedColumn, ifNotExists);
    }
  }

  @Override
  public void dropTable(String namespace, String table) throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            VirtualTableInfo virtualTableInfo =
                virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table);
            if (virtualTableInfo != null) {
              // For a virtual table

              // Drop the virtual table view
              dropVirtualTableView(connection, namespace, table);

              // Delete its metadata
              virtualTableMetadataService.deleteFromVirtualTablesTable(
                  connection, namespace, table);
              virtualTableMetadataService.deleteVirtualTablesTableIfEmpty(connection);
              return;
            }

            List<VirtualTableInfo> virtualTableInfos =
                virtualTableMetadataService.getVirtualTableInfosBySourceTable(
                    connection, namespace, table);
            if (!virtualTableInfos.isEmpty()) {
              // For a source table of virtual tables
              throw new IllegalArgumentException(
                  CoreError.SOURCE_TABLES_CANNOT_BE_DROPPED_WHILE_VIRTUAL_TABLES_EXIST.buildMessage(
                      getFullTableName(namespace, table),
                      virtualTableInfos.stream()
                          .map(v -> getFullTableName(v.getNamespaceName(), v.getTableName()))
                          .collect(Collectors.joining(","))));
            }

            // For a regular table
            dropTableInternal(connection, namespace, table);
            tableMetadataService.deleteTableMetadata(connection, namespace, table, true);
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          "Dropping the " + getFullTableName(namespace, table) + " table failed", e);
    }
  }

  private void dropTableInternal(Connection connection, String schema, String table)
      throws SQLException {
    TableMetadata tableMetadata = tableMetadataService.getTableMetadata(connection, schema, table);
    assert tableMetadata != null;
    execute(
        connection,
        rdbEngine,
        rdbEngine.dropTableInternalSqlsBeforeDropTable(schema, table, tableMetadata),
        requiresExplicitCommit);
    execute(
        connection,
        rdbEngine,
        "DROP TABLE " + encloseFullTableName(schema, table),
        requiresExplicitCommit);
  }

  @Override
  public void dropNamespace(String namespace) throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            Set<String> remainingTables = getInternalTableNames(connection, namespace);
            if (!remainingTables.isEmpty()) {
              throw new IllegalArgumentException(
                  CoreError.NAMESPACE_WITH_NON_SCALARDB_TABLES_CANNOT_BE_DROPPED.buildMessage(
                      namespace, remainingTables));
            }
            execute(
                connection,
                rdbEngine,
                rdbEngine.dropNamespaceSql(namespace),
                requiresExplicitCommit);
            namespaceMetadataService.deleteFromNamespacesTable(connection, namespace);
            namespaceMetadataService.deleteNamespacesTableIfEmpty(connection);
            deleteMetadataSchemaIfEmpty(connection);
          });
    } catch (SQLException e) {
      throw new ExecutionException("Dropping the " + namespace + " schema failed", e);
    }
  }

  private Set<String> getInternalTableNames(Connection connection, String namespace)
      throws SQLException {
    String sql = rdbEngine.getTableNamesInNamespaceSql();
    if (Strings.isNullOrEmpty(sql)) {
      return Collections.emptySet();
    }
    return executeQuery(
        connection,
        rdbEngine,
        sql,
        requiresExplicitCommit,
        ps -> ps.setString(1, namespace),
        rs -> {
          Set<String> tableNames = new HashSet<>();
          while (rs.next()) {
            tableNames.add(rs.getString(1));
          }
          return tableNames;
        });
  }

  @Override
  public void truncateTable(String namespace, String table) throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            VirtualTableInfo virtualTableInfo =
                virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table);
            if (virtualTableInfo != null) {
              // For a virtual table

              // truncate the source tables
              execute(
                  connection,
                  rdbEngine,
                  rdbEngine.truncateTableSql(
                      virtualTableInfo.getLeftSourceNamespaceName(),
                      virtualTableInfo.getLeftSourceTableName()),
                  requiresExplicitCommit);
              execute(
                  connection,
                  rdbEngine,
                  rdbEngine.truncateTableSql(
                      virtualTableInfo.getRightSourceNamespaceName(),
                      virtualTableInfo.getRightSourceTableName()),
                  requiresExplicitCommit);
              return;
            }

            // For a regular table
            String truncateTableStatement = rdbEngine.truncateTableSql(namespace, table);
            execute(connection, rdbEngine, truncateTableStatement, requiresExplicitCommit);
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          "Truncating the " + getFullTableName(namespace, table) + " table failed", e);
    }
  }

  @Nullable
  @Override
  public TableMetadata getTableMetadata(String namespace, String table) throws ExecutionException {
    try {
      return withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            rdbEngine.setConnectionToReadOnly(connection, true);

            // If it's a regular table, return its metadata
            TableMetadata tableMetadata =
                tableMetadataService.getTableMetadata(connection, namespace, table);
            if (tableMetadata != null) {
              return tableMetadata;
            }

            // If it's a virtual table, merge the source table metadata and return it
            VirtualTableInfo virtualTableInfo =
                virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table);
            if (virtualTableInfo != null) {
              TableMetadata leftSourceTableMetadata =
                  tableMetadataService.getTableMetadata(
                      connection,
                      virtualTableInfo.getLeftSourceNamespaceName(),
                      virtualTableInfo.getLeftSourceTableName());
              TableMetadata rightSourceTableMetadata =
                  tableMetadataService.getTableMetadata(
                      connection,
                      virtualTableInfo.getRightSourceNamespaceName(),
                      virtualTableInfo.getRightSourceTableName());
              assert leftSourceTableMetadata != null && rightSourceTableMetadata != null;
              return mergeSourceTableMetadata(leftSourceTableMetadata, rightSourceTableMetadata);
            }

            return null;
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          "Getting a table metadata for the "
              + getFullTableName(namespace, table)
              + " table failed",
          e);
    }
  }

  private TableMetadata mergeSourceTableMetadata(
      TableMetadata leftSourceTableMetadata, TableMetadata rightSourceTableMetadata) {
    TableMetadata.Builder builder = TableMetadata.newBuilder();

    // Add partition keys from the left source table (both tables should have the same partition
    // keys)
    for (String partitionKey : leftSourceTableMetadata.getPartitionKeyNames()) {
      builder.addPartitionKey(partitionKey);
    }

    // Add clustering keys with their ordering from the left source table (both tables should have
    // the same clustering keys)
    for (String clusteringKey : leftSourceTableMetadata.getClusteringKeyNames()) {
      builder.addClusteringKey(
          clusteringKey, leftSourceTableMetadata.getClusteringOrder(clusteringKey));
    }

    // Get primary key columns to avoid duplicates
    Set<String> primaryKeyColumns =
        Sets.newHashSet(
            Iterables.concat(
                leftSourceTableMetadata.getPartitionKeyNames(),
                leftSourceTableMetadata.getClusteringKeyNames()));

    // Add all columns from the left source table
    for (String columnName : leftSourceTableMetadata.getColumnNames()) {
      builder.addColumn(columnName, leftSourceTableMetadata.getColumnDataType(columnName));
    }

    // Add non-primary key columns from the right source table
    for (String columnName : rightSourceTableMetadata.getColumnNames()) {
      if (!primaryKeyColumns.contains(columnName)) {
        builder.addColumn(columnName, rightSourceTableMetadata.getColumnDataType(columnName));
      }
    }

    // Add secondary indexes from both tables
    for (String secondaryIndex : leftSourceTableMetadata.getSecondaryIndexNames()) {
      builder.addSecondaryIndex(secondaryIndex);
    }
    for (String secondaryIndex : rightSourceTableMetadata.getSecondaryIndexNames()) {
      builder.addSecondaryIndex(secondaryIndex);
    }

    return builder.build();
  }

  @VisibleForTesting
  TableMetadata getImportTableMetadata(
      String namespace, String table, Map<String, DataType> overrideColumnsType)
      throws ExecutionException {
    try {
      return withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            rdbEngine.setConnectionToReadOnly(connection, true);

            String catalogName = rdbEngine.getCatalogName(namespace);
            String schemaName = rdbEngine.getSchemaName(namespace);

            if (!internalTableExists(connection, namespace, table)) {
              throw new IllegalArgumentException(
                  CoreError.TABLE_NOT_FOUND.buildMessage(getFullTableName(namespace, table)));
            }

            TableMetadata.Builder builder = TableMetadata.newBuilder();

            DatabaseMetaData metadata = connection.getMetaData();
            ResultSet resultSet = metadata.getPrimaryKeys(catalogName, schemaName, table);
            List<Map.Entry<Integer, String>> primaryKeyColumns = new ArrayList<>();
            while (resultSet.next()) {
              primaryKeyColumns.add(
                  new AbstractMap.SimpleImmutableEntry<>(
                      resultSet.getInt(JDBC_COL_KEY_SEQ),
                      resultSet.getString(JDBC_COL_COLUMN_NAME)));
            }

            if (primaryKeyColumns.isEmpty()) {
              throw new IllegalStateException(
                  CoreError.JDBC_IMPORT_TABLE_WITHOUT_PRIMARY_KEY.buildMessage(
                      getFullTableName(namespace, table)));
            }

            // The JDBC specification orders these rows by the column name, so sort them by the
            // position of the column in the primary key
            primaryKeyColumns.sort(Map.Entry.comparingByKey());
            for (Map.Entry<Integer, String> primaryKeyColumn : primaryKeyColumns) {
              builder.addPartitionKey(primaryKeyColumn.getValue());
            }

            // Some JDBC drivers do not report generated columns and auto-increment columns
            // reliably through the standard JDBC metadata, so let the engine check them first
            throwIfImportColumnAttributesNotSupported(
                connection,
                namespace,
                table,
                primaryKeyColumns.stream().map(Map.Entry::getValue).collect(Collectors.toSet()));

            resultSet = metadata.getColumns(catalogName, schemaName, table, "%");
            while (resultSet.next()) {
              String columnName = resultSet.getString(JDBC_COL_COLUMN_NAME);
              throwIfGeneratedOrAutoIncrementColumn(resultSet, namespace, table, columnName);
              DataType overrideDataType = overrideColumnsType.get(columnName);
              DataType dataType =
                  rdbEngine.getDataTypeForScalarDb(
                      getJdbcType(resultSet.getInt(JDBC_COL_DATA_TYPE)),
                      resultSet.getString(JDBC_COL_TYPE_NAME),
                      resultSet.getInt(JDBC_COL_COLUMN_SIZE),
                      resultSet.getInt(JDBC_COL_DECIMAL_DIGITS),
                      getFullTableName(namespace, table) + " " + columnName,
                      overrideDataType);
              builder.addColumn(columnName, dataType);
            }

            TableMetadata tableMetadata = builder.build();
            if (columnCollationEnabled) {
              warnAboutImportedTextColumns(connection, namespace, table, tableMetadata);
              if (rdbEngine.checksDatabaseEncodingOnImport()
                  && tableMetadata.getColumnDataTypes().containsValue(DataType.TEXT)) {
                warnAboutDatabaseTextSettings(connection, namespace, table);
              }
            }
            return tableMetadata;
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          "Getting a table metadata for the "
              + getFullTableName(namespace, table)
              + " table failed",
          e);
    }
  }

  private void throwIfImportColumnAttributesNotSupported(
      Connection connection, String namespace, String table, Set<String> primaryKeyColumnNames)
      throws SQLException {
    String sql = rdbEngine.importColumnAttributesSql();
    if (sql == null) {
      return;
    }
    executeQuery(
        connection,
        rdbEngine,
        sql,
        requiresExplicitCommit,
        ps -> {
          ps.setString(1, namespace);
          ps.setString(2, table);
        },
        rs -> {
          while (rs.next()) {
            rdbEngine.validateImportColumnAttributes(rs, namespace, table, primaryKeyColumnNames);
          }
          return null;
        });
  }

  /**
   * Throws an exception if the column at the current row of the result set of {@link
   * DatabaseMetaData#getColumns(String, String, String, String)} is a generated column or an
   * auto-increment column.
   *
   * <p>ScalarDB writes values to all the columns explicitly. For example, Consensus Commit writes
   * the before image back to all the non-primary-key columns when rolling back a record, which the
   * underlying database rejects for generated columns. Similarly, ScalarDB always specifies the
   * primary key, so the values of auto-increment columns are never generated by the underlying
   * database, and some databases reject writing an explicit value to such columns.
   */
  private void throwIfGeneratedOrAutoIncrementColumn(
      ResultSet resultSet, String namespace, String table, String columnName) throws SQLException {
    // Check auto-increment columns first since some JDBC drivers (e.g., Db2) report them as
    // generated columns as well
    if (isYes(resultSet.getString(JDBC_COL_IS_AUTOINCREMENT))) {
      throw new IllegalArgumentException(
          CoreError.JDBC_IMPORT_AUTO_INCREMENT_COLUMN_NOT_SUPPORTED.buildMessage(
              getFullTableName(namespace, table), columnName));
    }
    if (isYes(resultSet.getString(JDBC_COL_IS_GENERATEDCOLUMN))) {
      throw new IllegalArgumentException(
          CoreError.JDBC_IMPORT_GENERATED_COLUMN_NOT_SUPPORTED.buildMessage(
              getFullTableName(namespace, table), columnName));
    }
  }

  private static boolean isYes(@Nullable String value) {
    return "YES".equalsIgnoreCase(value);
  }

  private void warnAboutImportedTextColumns(
      Connection connection, String namespace, String table, TableMetadata tableMetadata) {
    String fullTableName = getFullTableName(namespace, table);
    try {
      Map<String, TextColumnCollation> collations =
          rdbEngine.getTextColumnCollations(connection, namespace, table);
      buildImportTextColumnWarnings(fullTableName, tableMetadata, collations, rdbEngine)
          .forEach(logger::warn);
    } catch (SQLException | RuntimeException e) {
      logger.debug("Reading the text column collations of the {} table failed", fullTableName, e);
    }
  }

  private void warnAboutDatabaseTextSettings(
      Connection connection, String namespace, String table) {
    if (!tablesCheckedForDatabaseTextSettings.add(getFullTableName(namespace, table))) {
      return;
    }
    try {
      for (DatabaseTextIssue issue : rdbEngine.getDatabaseTextIssues(connection)) {
        logger.warn(buildDatabaseTextWarning(issue, getFullTableName(namespace, table)));
      }
    } catch (SQLException | RuntimeException e) {
      logger.debug("Reading the database text settings failed", e);
    }
  }

  @VisibleForTesting
  static String buildDatabaseTextWarning(DatabaseTextIssue issue, String fullTableName) {
    switch (issue.getKind()) {
      case PARTIAL_CHARACTER_SET:
        return String.format(
            "The database encoding is %s, so TEXT columns of the %s table cannot store every Unicode character, the database rejects or replaces a value that holds a character outside it, and it can order the values it stores differently from ScalarDB",
            issue.getSetting(), fullTableName);
      case ENCODING_BYTE_ORDER:
        return String.format(
            "The database encoding is %s, so the database orders the TEXT values of the %s table by the bytes of that encoding, not by Unicode code point like ScalarDB",
            issue.getSetting(), fullTableName);
      case NON_BINARY_COLLATION:
        return String.format(
            "The database collation is %s, not binary, so the database can order and compare the TEXT values of the %s table differently from ScalarDB",
            issue.getSetting(), fullTableName);
      default:
        throw new AssertionError();
    }
  }

  @VisibleForTesting
  static List<String> buildImportTextColumnWarnings(
      String fullTableName,
      TableMetadata metadata,
      Map<String, TextColumnCollation> collations,
      RdbEngineStrategy rdbEngine) {
    List<String> nonBinary = new ArrayList<>();
    List<String> partialCharset = new ArrayList<>();
    for (Map.Entry<String, TextColumnCollation> entry : collations.entrySet()) {
      if (metadata.getColumnDataType(entry.getKey()) != DataType.TEXT) {
        continue;
      }
      TextColumnCollation collation = entry.getValue();
      TextColumnCollationKind kind = rdbEngine.classify(collation);
      if (kind != TextColumnCollationKind.CODE_POINT_ORDER) {
        nonBinary.add(
            entry.getKey()
                + " (collation "
                + collation.getCollation()
                + (collation.getResolvedDefault() == null
                    ? ""
                    : " resolved to " + collation.getResolvedDefault())
                + (collation.getCharset() == null
                    ? ""
                    : ", character set " + collation.getCharset())
                + ")");
      }
      if (kind == TextColumnCollationKind.PARTIAL_CHARACTER_SET) {
        partialCharset.add(entry.getKey() + " (character set " + collation.getCharset() + ")");
      }
    }
    List<String> warnings = new ArrayList<>();
    if (!nonBinary.isEmpty()) {
      warnings.add(
          String.format(
              "The %s table has TEXT columns whose collation and character set do not order TEXT values by Unicode code point, so the database can order and compare their values differently from ScalarDB: %s",
              fullTableName, String.join(", ", nonBinary)));
    }
    if (!partialCharset.isEmpty()) {
      warnings.add(
          String.format(
              "The %s table has TEXT columns whose character set cannot store every Unicode character, so the database rejects or replaces a value that holds a character outside it: %s",
              fullTableName, String.join(", ", partialCharset)));
    }
    return warnings;
  }

  @Override
  public void importTable(
      String namespace,
      String table,
      Map<String, String> options,
      Map<String, DataType> overrideColumnsType)
      throws ExecutionException {
    rdbEngine.throwIfImportNotSupported();

    try {
      TableMetadata tableMetadata = getImportTableMetadata(namespace, table, overrideColumnsType);
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            // The transaction admin adds a TEXT column right after the import, and a registered
            // table cannot be imported again, so the import fails before registering the table
            if (columnCollationEnabled) {
              rdbEngine.throwIfCollationClausesRejected(connection);
            }
            createMetadataSchemaIfNotExists(connection);
            createNamespacesTableIfNotExists(connection);
            upsertIntoNamespacesTable(connection, namespace);
            addTableMetadata(connection, namespace, table, tableMetadata, true, false);
          });
    } catch (SQLException | ExecutionException e) {
      throw new ExecutionException(
          String.format("Importing the %s table failed", getFullTableName(namespace, table)), e);
    }
  }

  @Override
  public Set<String> getNamespaceTableNames(String namespace) throws ExecutionException {
    try {
      return withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            rdbEngine.setConnectionToReadOnly(connection, true);

            // Get both regular and virtual table names
            Set<String> tableNames = new HashSet<>();
            tableNames.addAll(tableMetadataService.getNamespaceTableNames(connection, namespace));
            tableNames.addAll(
                virtualTableMetadataService.getNamespaceTableNames(connection, namespace));
            return tableNames;
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          "Getting the list of tables of the " + namespace + " schema failed", e);
    }
  }

  @Override
  public boolean namespaceExists(String namespace) throws ExecutionException {
    try {
      return withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            rdbEngine.setConnectionToReadOnly(connection, true);
            return namespaceMetadataService.namespaceExists(connection, namespace);
          });
    } catch (SQLException e) {
      throw new ExecutionException("Checking if the " + namespace + " schema exists failed", e);
    }
  }

  @Override
  public void close() {
    dataSource.close();
  }

  /**
   * Get the vendor DB column definition of a column: the vendor DB data type that is equivalent to
   * the ScalarDB data type, followed by the collation clause for a TEXT column
   *
   * @param metadata a table metadata
   * @param columnName a column name
   * @return a vendor DB column definition
   */
  private String getVendorDbColumnDefinition(TableMetadata metadata, String columnName) {
    return getVendorDbColumnDefinition(metadata, columnName, Collections.emptyMap());
  }

  private String getVendorDbColumnDefinition(
      TableMetadata metadata, String columnName, Map<String, String> sourceKeyCollationClauses) {
    String bareType = getVendorDbColumnType(metadata, columnName);
    if (metadata.getColumnDataType(columnName) != DataType.TEXT) {
      return bareType;
    }
    return appendCollationClause(
        bareType, sourceKeyCollationClauses.getOrDefault(columnName, createdTextCollationClause));
  }

  private String getVendorDbColumnType(TableMetadata metadata, String columnName) {
    DataType scalarDbColumnType = metadata.getColumnDataType(columnName);

    String dataType = rdbEngine.getDataTypeForEngine(scalarDbColumnType);
    if (metadata.getPartitionKeyNames().contains(columnName)
        || metadata.getClusteringKeyNames().contains(columnName)) {
      String keyDataType = rdbEngine.getDataTypeForKey(scalarDbColumnType);
      return Optional.ofNullable(keyDataType).orElse(dataType);
    } else if (metadata.getSecondaryIndexNames().contains(columnName)) {
      String indexDataType = rdbEngine.getDataTypeForSecondaryIndex(scalarDbColumnType);
      return Optional.ofNullable(indexDataType).orElse(dataType);
    } else {
      return dataType;
    }
  }

  @Override
  public void createIndex(
      String namespace, String table, String columnName, Map<String, String> options)
      throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            VirtualTableInfo virtualTableInfo =
                virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table);
            if (virtualTableInfo != null) {
              // For a virtual table

              TableMetadata leftSourceTableMetadata =
                  tableMetadataService.getTableMetadata(
                      connection,
                      virtualTableInfo.getLeftSourceNamespaceName(),
                      virtualTableInfo.getLeftSourceTableName());
              if (leftSourceTableMetadata.getColumnNames().contains(columnName)) {
                // If the column exists in the left source table, create the index there
                createIndexInternal(
                    connection,
                    virtualTableInfo.getLeftSourceNamespaceName(),
                    virtualTableInfo.getLeftSourceTableName(),
                    columnName,
                    leftSourceTableMetadata.getColumnDataType(columnName));
              }

              TableMetadata rightSourceTableMetadata =
                  tableMetadataService.getTableMetadata(
                      connection,
                      virtualTableInfo.getRightSourceNamespaceName(),
                      virtualTableInfo.getRightSourceTableName());
              if (rightSourceTableMetadata.getColumnNames().contains(columnName)) {
                // If the column exists in the right source table, create the index there
                createIndexInternal(
                    connection,
                    virtualTableInfo.getRightSourceNamespaceName(),
                    virtualTableInfo.getRightSourceTableName(),
                    columnName,
                    rightSourceTableMetadata.getColumnDataType(columnName));
              }

              return;
            }

            // For a regular table
            TableMetadata tableMetadata =
                tableMetadataService.getTableMetadata(connection, namespace, table);
            createIndexInternal(
                connection,
                namespace,
                table,
                columnName,
                tableMetadata.getColumnDataType(columnName));
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          String.format(
              "Creating the secondary index on the %s column for the %s table failed",
              columnName, getFullTableName(namespace, table)),
          e);
    }
  }

  private void createIndexInternal(
      Connection connection, String namespace, String table, String columnName, DataType dataType)
      throws SQLException {
    alterToIndexColumnTypeIfNecessary(connection, namespace, table, columnName, dataType);
    createIndex(connection, namespace, table, columnName, false);
    tableMetadataService.updateTableMetadata(connection, namespace, table, columnName, true);
  }

  private void alterToIndexColumnTypeIfNecessary(
      Connection connection, String namespace, String table, String columnName, DataType dataType)
      throws SQLException {
    String columnTypeForKey = rdbEngine.getDataTypeForSecondaryIndex(dataType);
    if (columnTypeForKey == null) {
      // The column type does not need to be altered to be compatible with being secondary index
      return;
    }

    String columnDefinition =
        getColumnDefinitionForRedefinition(
            connection, namespace, table, columnName, dataType, dataType, columnTypeForKey);
    String[] sqls = rdbEngine.alterColumnTypeSql(namespace, table, columnName, columnDefinition);
    execute(connection, rdbEngine, sqls, requiresExplicitCommit);
  }

  private void alterToRegularColumnTypeIfNecessary(
      Connection connection, String namespace, String table, String columnName, DataType dataType)
      throws SQLException {
    String columnTypeForKey = rdbEngine.getDataTypeForSecondaryIndex(dataType);
    if (columnTypeForKey == null) {
      // The column type is already the type for a regular column. It was not altered to be
      // compatible with being a secondary index, so no alteration is necessary.
      return;
    }

    String columnDefinition =
        getColumnDefinitionForRedefinition(
            connection,
            namespace,
            table,
            columnName,
            dataType,
            dataType,
            rdbEngine.getDataTypeForEngine(dataType));
    String[] sqls = rdbEngine.alterColumnTypeSql(namespace, table, columnName, columnDefinition);
    execute(connection, rdbEngine, sqls, requiresExplicitCommit);
  }

  // Reads the engine's own clause, not the created-column clause, so that turning off the column
  // collation setting keeps copying source key collations and restating a redefined column's
  // collation.
  private boolean engineLacksColumnCollations() {
    return rdbEngine.getBinaryTextCollationClause().isEmpty();
  }

  private String getColumnDefinitionForRedefinition(
      Connection connection,
      String namespace,
      String table,
      String columnName,
      DataType currentType,
      DataType newType,
      String bareType)
      throws SQLException {
    if (newType != DataType.TEXT || engineLacksColumnCollations()) {
      return bareType;
    }
    if (currentType != DataType.TEXT) {
      return appendCollationClause(bareType, createdTextCollationClause);
    }
    String sql = rdbEngine.textColumnCollationSql();
    if (sql == null) {
      return bareType;
    }
    TextColumnCollation current =
        executeQuery(
            connection,
            rdbEngine,
            sql,
            requiresExplicitCommit,
            ps -> {
              ps.setString(1, namespace);
              ps.setString(2, table);
              ps.setString(3, columnName);
            },
            rs -> rs.next() ? new TextColumnCollation(rs.getString(1), rs.getString(2)) : null);
    return current == null
        ? bareType
        : appendCollationClause(bareType, rdbEngine.getCollationClause(current));
  }

  private String getCollationClauseOrCreated(
      Map<String, TextColumnCollation> collations, String columnName) {
    TextColumnCollation current = collations.get(columnName);
    return current == null ? createdTextCollationClause : rdbEngine.getCollationClause(current);
  }

  @Override
  public void dropIndex(String namespace, String table, String columnName)
      throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            VirtualTableInfo virtualTableInfo =
                virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table);
            if (virtualTableInfo != null) {
              // For a virtual table

              TableMetadata leftSourceTableMetadata =
                  tableMetadataService.getTableMetadata(
                      connection,
                      virtualTableInfo.getLeftSourceNamespaceName(),
                      virtualTableInfo.getLeftSourceTableName());
              if (leftSourceTableMetadata.getColumnNames().contains(columnName)) {
                // If the column exists in the left source table, drop the index there
                dropIndexInternal(
                    connection,
                    virtualTableInfo.getLeftSourceNamespaceName(),
                    virtualTableInfo.getLeftSourceTableName(),
                    columnName,
                    leftSourceTableMetadata.getColumnDataType(columnName));
              }

              TableMetadata rightSourceTableMetadata =
                  tableMetadataService.getTableMetadata(
                      connection,
                      virtualTableInfo.getRightSourceNamespaceName(),
                      virtualTableInfo.getRightSourceTableName());
              if (rightSourceTableMetadata.getColumnNames().contains(columnName)) {
                // If the column exists in the right source table, drop the index there
                dropIndexInternal(
                    connection,
                    virtualTableInfo.getRightSourceNamespaceName(),
                    virtualTableInfo.getRightSourceTableName(),
                    columnName,
                    rightSourceTableMetadata.getColumnDataType(columnName));
              }

              return;
            }

            // For a regular table
            TableMetadata tableMetadata =
                tableMetadataService.getTableMetadata(connection, namespace, table);
            dropIndexInternal(
                connection,
                namespace,
                table,
                columnName,
                tableMetadata.getColumnDataType(columnName));
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          String.format(
              "Dropping the secondary index on the %s column for the %s table failed",
              columnName, getFullTableName(namespace, table)),
          e);
    }
  }

  private void dropIndexInternal(
      Connection connection, String namespace, String table, String columnName, DataType dataType)
      throws SQLException {
    dropIndex(connection, namespace, table, columnName);
    alterToRegularColumnTypeIfNecessary(connection, namespace, table, columnName, dataType);
    tableMetadataService.updateTableMetadata(connection, namespace, table, columnName, false);
  }

  @Override
  public void repairNamespace(String namespace, Map<String, String> options)
      throws ExecutionException {
    rdbEngine.throwIfInvalidNamespaceName(namespace);

    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            createSchemaIfNotExists(connection, namespace);
            createMetadataSchemaIfNotExists(connection);
            createNamespacesTableIfNotExists(connection);
            upsertIntoNamespacesTable(connection, namespace);
          });
    } catch (SQLException e) {
      throw new ExecutionException(String.format("Repairing the %s schema failed", namespace), e);
    }
  }

  @Override
  public void repairTable(
      String namespace, String table, TableMetadata metadata, Map<String, String> options)
      throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            throwIfVirtualTableOrSourceTable(connection, namespace, table, "repairTable()");

            createMetadataSchemaIfNotExists(connection);
            createTableInternal(connection, namespace, table, metadata, true);
            if (tableMetadataAlreadyUpToDate(connection, namespace, table, metadata)) {
              logger.debug(
                  "The metadata for the {} table is already up to date; skipping the metadata update",
                  getFullTableName(namespace, table));
            } else {
              addTableMetadata(connection, namespace, table, metadata, true, true);
            }
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          "Repairing the " + getFullTableName(namespace, table) + " table failed ", e);
    }
  }

  /**
   * Returns whether the stored table metadata already equals the desired metadata. Fails open: if
   * reading the current metadata throws (e.g. the metadata is corrupt and cannot be parsed), this
   * returns {@code false} so the caller rewrites the metadata rather than skipping the repair.
   */
  private boolean tableMetadataAlreadyUpToDate(
      Connection connection, String namespace, String table, TableMetadata metadata) {
    try {
      return metadata.equals(tableMetadataService.getTableMetadata(connection, namespace, table));
    } catch (Exception e) {
      logger.debug(
          "Failed to read the stored metadata for the {} table; proceeding with the metadata update",
          getFullTableName(namespace, table),
          e);
      return false;
    }
  }

  @Override
  public void addNewColumnToTable(
      String namespace, String table, String columnName, DataType columnType)
      throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            throwIfVirtualTableOrSourceTable(connection, namespace, table, "addNewColumnToTable()");

            TableMetadata currentTableMetadata =
                tableMetadataService.getTableMetadata(connection, namespace, table);
            TableMetadata updatedTableMetadata =
                TableMetadata.newBuilder(currentTableMetadata)
                    .addColumn(columnName, columnType)
                    .build();
            String addNewColumnStatement =
                "ALTER TABLE "
                    + encloseFullTableName(namespace, table)
                    + " ADD "
                    + enclose(columnName)
                    + " "
                    + getVendorDbColumnDefinition(updatedTableMetadata, columnName);
            execute(connection, rdbEngine, addNewColumnStatement, requiresExplicitCommit);
            addTableMetadata(connection, namespace, table, updatedTableMetadata, false, true);
            if (columnCollationEnabled && columnType == DataType.TEXT) {
              warnAboutDatabaseTextSettings(connection, namespace, table);
            }
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          String.format(
              "Adding the new %s column to the %s table failed",
              columnName, getFullTableName(namespace, table)),
          e);
    }
  }

  @Override
  public void dropColumnFromTable(String namespace, String table, String columnName)
      throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            throwIfVirtualTableOrSourceTable(connection, namespace, table, "dropColumnFromTable()");

            TableMetadata currentTableMetadata =
                tableMetadataService.getTableMetadata(connection, namespace, table);

            // Some RDB engines require dropping the index before dropping the column
            if (rdbEngine.requiresExplicitDropIndexBeforeDropColumn()
                && currentTableMetadata.getSecondaryIndexNames().contains(columnName)) {
              dropIndex(connection, namespace, table, columnName);
            }

            TableMetadata updatedTableMetadata =
                TableMetadata.newBuilder(currentTableMetadata)
                    .removeColumn(columnName)
                    .removeSecondaryIndex(columnName)
                    .build();
            String[] dropColumnStatements = rdbEngine.dropColumnSql(namespace, table, columnName);

            execute(connection, rdbEngine, dropColumnStatements, requiresExplicitCommit);
            addTableMetadata(connection, namespace, table, updatedTableMetadata, false, true);
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          String.format(
              "Dropping the %s column from the %s table failed",
              columnName, getFullTableName(namespace, table)),
          e);
    }
  }

  @Override
  public void renameColumn(
      String namespace, String table, String oldColumnName, String newColumnName)
      throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            throwIfVirtualTableOrSourceTable(connection, namespace, table, "renameColumn()");

            TableMetadata currentTableMetadata =
                tableMetadataService.getTableMetadata(connection, namespace, table);
            assert currentTableMetadata != null;
            rdbEngine.throwIfRenameColumnNotSupported(oldColumnName, currentTableMetadata);
            TableMetadata.Builder tableMetadataBuilder =
                TableMetadata.newBuilder(currentTableMetadata)
                    .renameColumn(oldColumnName, newColumnName);
            if (currentTableMetadata.getPartitionKeyNames().contains(oldColumnName)) {
              tableMetadataBuilder.renamePartitionKey(oldColumnName, newColumnName);
            }
            if (currentTableMetadata.getClusteringKeyNames().contains(oldColumnName)) {
              tableMetadataBuilder.renameClusteringKey(oldColumnName, newColumnName);
            }
            if (currentTableMetadata.getSecondaryIndexNames().contains(oldColumnName)) {
              tableMetadataBuilder.renameSecondaryIndex(oldColumnName, newColumnName);
            }
            TableMetadata updatedTableMetadata = tableMetadataBuilder.build();

            String columnDefinition = getVendorDbColumnType(updatedTableMetadata, newColumnName);
            if (rdbEngine.renameColumnRestatesType()) {
              DataType dataType = currentTableMetadata.getColumnDataType(oldColumnName);
              columnDefinition =
                  getColumnDefinitionForRedefinition(
                      connection,
                      namespace,
                      table,
                      oldColumnName,
                      dataType,
                      dataType,
                      columnDefinition);
            }
            String renameColumnStatement =
                rdbEngine.renameColumnSql(
                    namespace, table, oldColumnName, newColumnName, columnDefinition);
            execute(connection, rdbEngine, renameColumnStatement, requiresExplicitCommit);

            if (currentTableMetadata.getSecondaryIndexNames().contains(oldColumnName)) {
              renameIndexInternal(
                  connection, namespace, table, oldColumnName, table, newColumnName);
            }

            addTableMetadata(connection, namespace, table, updatedTableMetadata, false, true);
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          String.format(
              "Renaming the %s column to %s in the %s table failed",
              oldColumnName, newColumnName, getFullTableName(namespace, table)),
          e);
    }
  }

  @Override
  public void alterColumnType(
      String namespace, String table, String columnName, DataType newColumnType)
      throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            throwIfVirtualTableOrSourceTable(connection, namespace, table, "alterColumnType()");

            TableMetadata currentTableMetadata =
                tableMetadataService.getTableMetadata(connection, namespace, table);
            assert currentTableMetadata != null;
            DataType currentColumnType = currentTableMetadata.getColumnDataType(columnName);
            rdbEngine.throwIfAlterColumnTypeNotSupported(currentColumnType, newColumnType);

            TableMetadata updatedTableMetadata =
                TableMetadata.newBuilder(currentTableMetadata)
                    .removeColumn(columnName)
                    .addColumn(columnName, newColumnType)
                    .build();
            String newStorageColumnDefinition =
                getColumnDefinitionForRedefinition(
                    connection,
                    namespace,
                    table,
                    columnName,
                    currentColumnType,
                    newColumnType,
                    getVendorDbColumnType(updatedTableMetadata, columnName));
            String[] alterColumnTypeStatements =
                rdbEngine.alterColumnTypeSql(
                    namespace, table, columnName, newStorageColumnDefinition);

            execute(connection, rdbEngine, alterColumnTypeStatements, requiresExplicitCommit);
            addTableMetadata(connection, namespace, table, updatedTableMetadata, false, true);
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          String.format(
              "Altering the %s column type to %s in the %s table failed",
              columnName, newColumnType, getFullTableName(namespace, table)),
          e);
    }
  }

  @Override
  public void renameTable(String namespace, String oldTableName, String newTableName)
      throws ExecutionException {
    rdbEngine.throwIfInvalidTableName(newTableName);

    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            throwIfVirtualTableOrSourceTable(connection, namespace, oldTableName, "renameTable()");

            TableMetadata tableMetadata =
                tableMetadataService.getTableMetadata(connection, namespace, oldTableName);
            assert tableMetadata != null;

            String renameTableStatement =
                rdbEngine.renameTableSql(namespace, oldTableName, newTableName);
            execute(connection, rdbEngine, renameTableStatement, requiresExplicitCommit);

            tableMetadataService.deleteTableMetadata(connection, namespace, oldTableName, false);

            for (String indexedColumnName : tableMetadata.getSecondaryIndexNames()) {
              renameIndexInternal(
                  connection,
                  namespace,
                  oldTableName,
                  indexedColumnName,
                  newTableName,
                  indexedColumnName);
            }

            addTableMetadata(connection, namespace, newTableName, tableMetadata, false, false);
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          String.format(
              "Renaming the %s table to %s failed",
              getFullTableName(namespace, oldTableName), getFullTableName(namespace, newTableName)),
          e);
    }
  }

  private void renameIndexInternal(
      Connection connection,
      String schema,
      String oldTable,
      String oldColumn,
      String newTable,
      String newColumn)
      throws SQLException {
    String oldIndexName = getIndexName(schema, oldTable, oldColumn);
    String newIndexName = getIndexName(schema, newTable, newColumn);
    String[] sqls =
        rdbEngine.renameIndexSqls(schema, newTable, newColumn, oldIndexName, newIndexName);
    try {
      execute(connection, rdbEngine, sqls, requiresExplicitCommit);
    } catch (SQLException e) {
      if (!rdbEngine.isUndefinedIndexError(e)) {
        throw e;
      }
      // Fallback: the index may have been created with the original long name before the shortening
      // logic was introduced. Some databases (e.g., PostgreSQL) silently truncate long index names,
      // so retrying with the original long name allows the database to match the truncated name.
      String originalIndexName = getFullIndexName(schema, oldTable, oldColumn);
      if (originalIndexName.equals(oldIndexName)) {
        throw e;
      }
      String[] fallbackSqls =
          rdbEngine.renameIndexSqls(schema, newTable, newColumn, originalIndexName, newIndexName);
      execute(connection, rdbEngine, fallbackSqls, requiresExplicitCommit);
    }
  }

  @VisibleForTesting
  void createIndex(
      Connection connection, String schema, String table, String indexedColumn, boolean ifNotExists)
      throws SQLException {
    String indexName = getIndexName(schema, table, indexedColumn);
    String createIndexStatement = rdbEngine.createIndexSql(schema, table, indexName, indexedColumn);
    if (ifNotExists) {
      createIndexStatement = rdbEngine.tryAddIfNotExistsToCreateIndexSql(createIndexStatement);
    }
    try {
      execute(
          connection,
          rdbEngine,
          createIndexStatement,
          requiresExplicitCommit,
          ifNotExists ? null : rdbEngine::throwIfDuplicatedIndexWarning);
    } catch (SQLException e) {
      // Suppress the exception thrown when the index already exists
      if (!(ifNotExists && rdbEngine.isDuplicateIndexError(e))) {
        throw e;
      }
    }
  }

  private void dropIndex(Connection connection, String schema, String table, String indexedColumn)
      throws SQLException {
    String indexName = getIndexName(schema, table, indexedColumn);
    String sql = rdbEngine.dropIndexSql(schema, table, indexName);
    try {
      execute(connection, rdbEngine, sql, requiresExplicitCommit);
    } catch (SQLException e) {
      if (!rdbEngine.isUndefinedIndexError(e)) {
        throw e;
      }
      // Fallback: the index may have been created with the original long name before the shortening
      // logic was introduced. Some databases (e.g., PostgreSQL) silently truncate long index names,
      // so retrying with the original long name allows the database to match the truncated name.
      String originalIndexName = getFullIndexName(schema, table, indexedColumn);
      if (originalIndexName.equals(indexName)) {
        throw e;
      }
      String fallbackSql = rdbEngine.dropIndexSql(schema, table, originalIndexName);
      execute(connection, rdbEngine, fallbackSql, requiresExplicitCommit);
    }
  }

  @VisibleForTesting
  static String getIndexName(String schema, String table, String indexedColumn) {
    return shortenIndexNameIfNeeded(
        getFullIndexName(schema, table, indexedColumn), INDEX_NAME_PREFIX + "_");
  }

  private static String getFullIndexName(String schema, String table, String indexedColumn) {
    return String.join("_", INDEX_NAME_PREFIX, schema, table, indexedColumn);
  }

  @Override
  public Set<String> getNamespaceNames() throws ExecutionException {
    try {
      return withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            rdbEngine.setConnectionToReadOnly(connection, true);
            return namespaceMetadataService.getNamespaceNames(connection);
          });
    } catch (SQLException e) {
      throw new ExecutionException("Getting the existing schema names failed", e);
    }
  }

  @Override
  public void upgrade(Map<String, String> options) throws ExecutionException {
    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            Set<String> namespaceNamesOfExistingTables = new HashSet<>();

            // Get namespaces of existing tables (both regular and virtual tables)
            namespaceNamesOfExistingTables.addAll(
                tableMetadataService.getNamespaceNamesOfExistingTables(connection));
            namespaceNamesOfExistingTables.addAll(
                virtualTableMetadataService.getNamespaceNamesOfExistingTables(connection));

            if (namespaceNamesOfExistingTables.isEmpty()) {
              // No existing tables, so no need to upgrade
              return;
            }

            createMetadataSchemaIfNotExists(connection);
            createNamespacesTableIfNotExists(connection);
            for (String namespace : namespaceNamesOfExistingTables) {
              upsertIntoNamespacesTable(connection, namespace);
            }
          });
    } catch (SQLException e) {
      throw new ExecutionException("Upgrading the ScalarDB environment failed", e);
    }
  }

  @Override
  public StorageInfo getStorageInfo(String namespace) throws ExecutionException {
    try {
      boolean consistentVirtualTableReadGuaranteed =
          withConnection(
              dataSource,
              requiresExplicitCommit,
              connection -> {
                int isolationLevel = connection.getTransactionIsolation();
                return isolationLevel
                    >= rdbEngine.getMinimumIsolationLevelForConsistentVirtualTableRead();
              });

      return new StorageInfoImpl(
          "jdbc",
          StorageInfo.MutationAtomicityUnit.STORAGE,
          // No limit on the number of mutations
          Integer.MAX_VALUE,
          consistentVirtualTableReadGuaranteed,
          // One IN-list statement per group of Gets (see JdbcCrudService#multiGet(List,
          // Connection))
          true);
    } catch (SQLException e) {
      throw new ExecutionException("Getting the transaction isolation level failed", e);
    }
  }

  @Override
  public void createVirtualTable(
      String namespace,
      String table,
      String leftSourceNamespace,
      String leftSourceTable,
      String rightSourceNamespace,
      String rightSourceTable,
      VirtualTableJoinType joinType,
      Map<String, String> options)
      throws ExecutionException {
    rdbEngine.throwIfInvalidTableName(table);

    try {
      withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            // Create View
            createVirtualTableView(
                connection,
                namespace,
                table,
                leftSourceNamespace,
                leftSourceTable,
                rightSourceNamespace,
                rightSourceTable,
                joinType);

            // Add metadata
            createMetadataSchemaIfNotExists(connection);
            virtualTableMetadataService.createVirtualTablesTableIfNotExists(connection);
            virtualTableMetadataService.insertIntoVirtualTablesTable(
                connection,
                namespace,
                table,
                leftSourceNamespace,
                leftSourceTable,
                rightSourceNamespace,
                rightSourceTable,
                joinType,
                "");
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          "Creating the virtual table "
              + getFullTableName(namespace, table)
              + " from source tables "
              + getFullTableName(leftSourceNamespace, leftSourceTable)
              + " and "
              + getFullTableName(rightSourceNamespace, rightSourceTable)
              + " failed",
          e);
    }
  }

  // The join needs source keys with the same collation: SQL Server (Msg 468) and Oracle (ORA-43915)
  // reject the view otherwise, and PostgreSQL creates it but fails every read
  private void throwIfSourceKeyCollationsDiffer(
      Connection connection,
      String leftSourceNamespace,
      String leftSourceTable,
      String rightSourceNamespace,
      String rightSourceTable,
      TableMetadata sourceTableMetadata)
      throws SQLException {
    if (engineLacksColumnCollations()) {
      return;
    }
    Map<String, TextColumnCollation> leftCollations =
        rdbEngine.getTextColumnCollations(connection, leftSourceNamespace, leftSourceTable);
    Map<String, TextColumnCollation> rightCollations =
        rdbEngine.getTextColumnCollations(connection, rightSourceNamespace, rightSourceTable);
    for (String key :
        Iterables.concat(
            sourceTableMetadata.getPartitionKeyNames(),
            sourceTableMetadata.getClusteringKeyNames())) {
      TextColumnCollation left = leftCollations.get(key);
      TextColumnCollation right = rightCollations.get(key);
      if (left != null && right != null && !left.getCollation().equals(right.getCollation())) {
        throw new IllegalArgumentException(
            CoreError.JDBC_VIRTUAL_TABLE_SOURCE_KEYS_HAVE_DIFFERENT_COLLATIONS.buildMessage(
                key,
                getFullTableName(leftSourceNamespace, leftSourceTable),
                left.getCollation(),
                getFullTableName(rightSourceNamespace, rightSourceTable),
                right.getCollation()));
      }
    }
  }

  @SuppressFBWarnings("SQL_NONCONSTANT_STRING_PASSED_TO_EXECUTE")
  private void createVirtualTableView(
      Connection connection,
      String namespace,
      String table,
      String leftSourceNamespace,
      String leftSourceTable,
      String rightSourceNamespace,
      String rightSourceTable,
      VirtualTableJoinType joinType)
      throws SQLException {
    TableMetadata leftSourceTableMetadata =
        tableMetadataService.getTableMetadata(connection, leftSourceNamespace, leftSourceTable);
    TableMetadata rightSourceTableMetadata =
        tableMetadataService.getTableMetadata(connection, rightSourceNamespace, rightSourceTable);
    assert leftSourceTableMetadata != null && rightSourceTableMetadata != null;
    throwIfSourceKeyCollationsDiffer(
        connection,
        leftSourceNamespace,
        leftSourceTable,
        rightSourceNamespace,
        rightSourceTable,
        leftSourceTableMetadata);

    StringBuilder createViewSql = new StringBuilder("CREATE VIEW ");
    createViewSql.append(encloseFullTableName(namespace, table));
    createViewSql.append(" AS SELECT ");

    // Add primary key columns from the left source table
    for (String pkColumn : leftSourceTableMetadata.getPartitionKeyNames()) {
      createViewSql.append("t1.").append(enclose(pkColumn));
      createViewSql.append(" AS ").append(enclose(pkColumn)).append(", ");
    }
    for (String pkColumn : leftSourceTableMetadata.getClusteringKeyNames()) {
      createViewSql.append("t1.").append(enclose(pkColumn));
      createViewSql.append(" AS ").append(enclose(pkColumn)).append(", ");
    }

    // Get primary key columns (same for both tables)
    Set<String> primaryKeyColumns =
        Sets.newHashSet(
            Iterables.concat(
                leftSourceTableMetadata.getPartitionKeyNames(),
                leftSourceTableMetadata.getClusteringKeyNames()));

    // Add non-primary key columns from the left source table
    for (String column : leftSourceTableMetadata.getColumnNames()) {
      if (!primaryKeyColumns.contains(column)) {
        createViewSql.append("t1.").append(enclose(column));
        createViewSql.append(" AS ").append(enclose(column)).append(", ");
      }
    }

    // Add non-primary key columns from the right source table
    for (String column : rightSourceTableMetadata.getColumnNames()) {
      if (!primaryKeyColumns.contains(column)) {
        createViewSql.append("t2.").append(enclose(column));
        createViewSql.append(" AS ").append(enclose(column)).append(", ");
      }
    }

    // Remove trailing comma and space
    createViewSql.setLength(createViewSql.length() - 2);

    // Add FROM clause
    createViewSql.append(" FROM ");
    createViewSql.append(encloseFullTableName(leftSourceNamespace, leftSourceTable));
    createViewSql.append(" t1 ");

    // Add JOIN type based on joinType parameter
    switch (joinType) {
      case INNER:
        createViewSql.append("INNER JOIN ");
        break;
      case LEFT_OUTER:
        createViewSql.append("LEFT OUTER JOIN ");
        break;
      default:
        throw new AssertionError("Unexpected join type: " + joinType);
    }

    createViewSql.append(encloseFullTableName(rightSourceNamespace, rightSourceTable));
    createViewSql.append(" t2 ON ");

    // Add JOIN conditions for partition keys
    boolean firstCondition = true;
    for (String pkColumn : leftSourceTableMetadata.getPartitionKeyNames()) {
      if (!firstCondition) {
        createViewSql.append(" AND ");
      }
      createViewSql.append("t1.").append(enclose(pkColumn));
      createViewSql.append(" = ");
      createViewSql.append("t2.").append(enclose(pkColumn));
      firstCondition = false;
    }

    // Add JOIN conditions for clustering keys
    for (String ckColumn : leftSourceTableMetadata.getClusteringKeyNames()) {
      if (!firstCondition) {
        createViewSql.append(" AND ");
      }
      createViewSql.append("t1.").append(enclose(ckColumn));
      createViewSql.append(" = ");
      createViewSql.append("t2.").append(enclose(ckColumn));
      firstCondition = false;
    }

    execute(connection, rdbEngine, createViewSql.toString(), requiresExplicitCommit);
  }

  private void dropVirtualTableView(Connection connection, String namespace, String table)
      throws SQLException {
    String dropViewStatement = "DROP VIEW " + encloseFullTableName(namespace, table);
    execute(connection, rdbEngine, dropViewStatement, requiresExplicitCommit);
  }

  @Override
  public Optional<VirtualTableInfo> getVirtualTableInfo(String namespace, String table)
      throws ExecutionException {
    try {
      return withConnection(
          dataSource,
          requiresExplicitCommit,
          connection -> {
            rdbEngine.setConnectionToReadOnly(connection, true);
            return Optional.ofNullable(
                virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table));
          });
    } catch (SQLException e) {
      throw new ExecutionException(
          "Getting virtual table info for the "
              + getFullTableName(namespace, table)
              + " table failed",
          e);
    }
  }

  private void throwIfVirtualTableOrSourceTable(
      Connection connection, String namespace, String table, String method) throws SQLException {
    VirtualTableInfo virtualTableInfo =
        virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table);
    if (virtualTableInfo != null) {
      throw new UnsupportedOperationException(
          "Currently, " + method + " is not supported for virtual tables and their source tables");
    }

    List<VirtualTableInfo> virtualTableInfos =
        virtualTableMetadataService.getVirtualTableInfosBySourceTable(connection, namespace, table);
    if (!virtualTableInfos.isEmpty()) {
      throw new UnsupportedOperationException(
          "Currently, " + method + " is not supported for virtual tables and their source tables");
    }
  }

  @VisibleForTesting
  void addTableMetadata(
      Connection connection,
      String namespace,
      String table,
      TableMetadata metadata,
      boolean createMetadataTable,
      boolean overwriteMetadata)
      throws SQLException {
    tableMetadataService.addTableMetadata(
        connection, namespace, table, metadata, createMetadataTable, overwriteMetadata);
  }

  @VisibleForTesting
  void createTableMetadataTableIfNotExists(Connection connection) throws SQLException {
    tableMetadataService.createTableMetadataTableIfNotExists(connection);
  }

  @VisibleForTesting
  void createNamespacesTableIfNotExists(Connection connection) throws SQLException {
    namespaceMetadataService.createNamespacesTableIfNotExists(connection);
  }

  @VisibleForTesting
  void upsertIntoNamespacesTable(Connection connection, String namespace) throws SQLException {
    namespaceMetadataService.upsertIntoNamespacesTable(connection, namespace);
  }

  @VisibleForTesting
  void createMetadataSchemaIfNotExists(Connection connection) throws SQLException {
    createSchemaIfNotExists(connection, metadataSchema);
  }

  private void deleteMetadataSchemaIfEmpty(Connection connection) throws SQLException {
    Set<String> internalTableNames = getInternalTableNames(connection, metadataSchema);
    if (!internalTableNames.isEmpty()) {
      return;
    }

    String sql = rdbEngine.deleteMetadataSchemaSql(metadataSchema);
    execute(connection, rdbEngine, sql, requiresExplicitCommit);
  }

  /**
   * Creates a table. With {@code ifNotExists}, an already existing table is not an error. That
   * includes Oracle rejecting the column collation of a table that exists, which happens before
   * Oracle checks for the duplicate name when MAX_STRING_SIZE is STANDARD.
   */
  static void createTable(
      Connection connection,
      RdbEngineStrategy rdbEngine,
      String createTableStatement,
      boolean ifNotExists,
      String schema,
      String table,
      boolean requiresExplicitCommit)
      throws SQLException {
    String stmt = createTableStatement;
    if (ifNotExists) {
      stmt = rdbEngine.tryAddIfNotExistsToCreateTableSql(createTableStatement);
    }
    try {
      execute(connection, rdbEngine, stmt, requiresExplicitCommit);
    } catch (SQLException e) {
      if (!ifNotExists) {
        throw e;
      }
      // Suppress the exception thrown when the table already exists
      if (rdbEngine.isDuplicateTableError(e)) {
        return;
      }
      if (rdbEngine.isCollationClauseRejectedError(e)
          && internalTableExists(connection, rdbEngine, schema, table, requiresExplicitCommit)) {
        return;
      }
      throw e;
    }
  }

  private boolean internalTableExists(Connection connection, String namespace, String table)
      throws SQLException {
    return internalTableExists(connection, rdbEngine, namespace, table, requiresExplicitCommit);
  }

  public static boolean internalTableExists(
      Connection connection,
      RdbEngineStrategy rdbEngine,
      String schema,
      String table,
      boolean requiresExplicitCommit)
      throws SQLException {
    return executeQuery(
        connection,
        rdbEngine,
        rdbEngine.internalTableExistsCheckSql(),
        requiresExplicitCommit,
        ps -> rdbEngine.bindInternalTableExistsCheckParams(ps, schema, table),
        ResultSet::next);
  }

  private void createSchemaIfNotExists(Connection connection, String schema) throws SQLException {
    String[] sqls = rdbEngine.createSchemaIfNotExistsSqls(schema);
    try {
      execute(connection, rdbEngine, sqls, requiresExplicitCommit);
    } catch (SQLException e) {
      // Suppress exceptions indicating the duplicate metadata schema
      if (!rdbEngine.isDuplicateSchemaError(e)) {
        throw e;
      }
    }
  }

  private String enclose(String name) {
    return rdbEngine.enclose(name);
  }

  private String encloseFullTableName(String schema, String table) {
    return rdbEngine.encloseFullTableName(schema, table);
  }

  static void withConnection(
      DataSource dataSource,
      boolean requiresExplicitCommit,
      ThrowableConsumer<Connection, SQLException> consumer)
      throws SQLException {
    withConnection(
        dataSource,
        requiresExplicitCommit,
        connection -> {
          consumer.accept(connection);
          return null;
        });
  }

  static <T> T withConnection(
      DataSource dataSource,
      boolean requiresExplicitCommit,
      ThrowableFunction<Connection, T, SQLException> function)
      throws SQLException {
    try (Connection connection = dataSource.getConnection()) {
      if (requiresExplicitCommit) {
        connection.setAutoCommit(false);
      }
      try {
        return function.apply(connection);
      } catch (SQLException e) {
        if (requiresExplicitCommit) {
          try {
            connection.rollback();
          } catch (SQLException rollbackEx) {
            e.addSuppressed(rollbackEx);
          }
        }
        throw e;
      }
    }
  }

  static String appendCollationClause(String type, String collationClause) {
    return collationClause.isEmpty() ? type : type + " " + collationClause;
  }

  static void execute(
      Connection connection,
      RdbEngineStrategy rdbEngine,
      String sql,
      boolean requiresExplicitCommit)
      throws SQLException {
    execute(connection, rdbEngine, sql, requiresExplicitCommit, null);
  }

  static void execute(
      Connection connection,
      RdbEngineStrategy rdbEngine,
      String sql,
      boolean requiresExplicitCommit,
      @Nullable SqlWarningHandler handler)
      throws SQLException {
    if (Strings.isNullOrEmpty(sql)) {
      return;
    }

    try (Statement stmt = connection.createStatement()) {
      try {
        executeWithConflictRetry(
            connection,
            rdbEngine,
            requiresExplicitCommit,
            sql,
            () -> {
              stmt.execute(sql);
              return null;
            });
      } catch (SQLException e) {
        rdbEngine.throwIfCollationClauseRejectedError(e);
        throw e;
      }

      // Outside the retry region on purpose: the handler runs after the commit has succeeded, so an
      // exception raised here must never trigger a re-execution of an already committed statement.
      throwSqlWarningIfNeeded(handler, stmt);
    }
  }

  /**
   * Executes a catalog statement, retrying it when the engine reports a conflict error.
   *
   * <p>The retried region covers the statement execution <em>and</em> the commit, because a
   * conflict can surface at either point. The explicit {@code commit()} below runs only for engines
   * that require one, which today means Oracle at SERIALIZABLE; on an autocommit connection the
   * commit happens inside the statement call, so a conflict raised at commit time (PostgreSQL
   * raises {@code 40001} there) falls in the same region. Conversely, once the commit succeeds the
   * loop is left immediately, which guarantees that a committed statement is never re-executed.
   *
   * <p>These helpers do not run only under the admin operations. {@link JdbcDatabase} builds a
   * {@link JdbcAdmin} over the table metadata pool and hands it to {@link
   * com.scalar.db.common.TableMetadataManager}, whose cache loader calls {@code getTableMetadata()}
   * on a miss and blocks the calling thread while it reloads. Retrying a single statement is safe
   * on both paths because one statement is one transaction on either: the two pools are both
   * created non-transactional and apply {@code requiresExplicitCommit} the same way, so with
   * explicit commit the failed transaction is rolled back below, and with autocommit the driver has
   * already ended it.
   *
   * <p>Of the two, the data path is the less exposed: the statement it runs is a non-locking read
   * of the catalog, which takes no row locks to contend over, so the errors reported only after a
   * lock wait, discussed below, are effectively out of reach there.
   *
   * <p>No backoff is applied. The conflicts this retry exists for consume no wait before they are
   * reported: an index leaf block split has completed by the time the retry runs, and a deadlock
   * victim is rolled back as soon as the server detects the cycle. Waiting therefore does not
   * improve the odds.
   *
   * <p>{@link RdbEngineStrategy#isConflict(SQLException)} also matches errors that are reported
   * only after a lock wait has already elapsed (MySQL 1205, SQLite 5 and 6, Db2 -911 raised on
   * timeout), for which a retry re-enters the same wait. Those are deliberately not excluded here:
   * with {@code innodb_deadlock_detect} disabled, MySQL never reports 1213 and a deadlock surfaces
   * as 1205 instead, so excluding it would stop retrying the very case this helper exists for.
   *
   * <p>What would make those waits add up is sustained contention on the catalog tables, and that
   * cannot originate from either path: catalog statements are committed one at a time, so no lock
   * is held across statements. It indicates a leaked or external transaction, which is a bug to
   * surface rather than a condition to absorb -- hence the per-attempt warning below and no
   * elapsed-time bound on the loop.
   */
  private static <T> T executeWithConflictRetry(
      Connection connection,
      RdbEngineStrategy rdbEngine,
      boolean requiresExplicitCommit,
      String sql,
      ThrowableSupplier<T, SQLException> action)
      throws SQLException {
    int attempt = 0;
    while (true) {
      try {
        T result = action.get();
        if (requiresExplicitCommit) {
          connection.commit();
        }
        return result;
      } catch (SQLException e) {
        if (!rdbEngine.isConflict(e)) {
          throw e;
        }
        if (attempt >= MAX_CONFLICT_RETRY_COUNT) {
          logger.warn(
              "Giving up on a conflicting statement after {} retries. SQL: {}, error code: {}",
              attempt,
              sql,
              e.getErrorCode());
          throw e;
        }
        if (requiresExplicitCommit) {
          // Only engines that require an explicit commit reach this branch, which today means
          // Oracle at SERIALIZABLE, where the transaction is already rolled back once the conflict
          // error is returned. The call is kept for engines that keep the transaction alive after a
          // conflict, and is harmless when it has already ended.
          try {
            connection.rollback();
          } catch (SQLException rollbackEx) {
            e.addSuppressed(rollbackEx);
            throw e;
          }
        }
        attempt++;
        logger.warn(
            "Retrying a conflicting statement (attempt {}). SQL: {}, error code: {}",
            attempt,
            sql,
            e.getErrorCode());
      }
    }
  }

  private static void throwSqlWarningIfNeeded(SqlWarningHandler handler, Statement stmt)
      throws SQLException {
    if (handler == null) {
      return;
    }

    SQLWarning warning = stmt.getWarnings();
    while (warning != null) {
      handler.throwSqlWarningIfNeeded(warning);
      warning = warning.getNextWarning();
    }
  }

  static void execute(
      Connection connection,
      RdbEngineStrategy rdbEngine,
      String[] sqls,
      boolean requiresExplicitCommit)
      throws SQLException {
    execute(connection, rdbEngine, sqls, requiresExplicitCommit, null);
  }

  static void execute(
      Connection connection,
      RdbEngineStrategy rdbEngine,
      String[] sqls,
      boolean requiresExplicitCommit,
      @Nullable SqlWarningHandler warningHandler)
      throws SQLException {
    for (String sql : sqls) {
      execute(connection, rdbEngine, sql, requiresExplicitCommit, warningHandler);
    }
  }

  /**
   * Executes an update statement, retrying it when the engine reports a conflict error.
   *
   * <p>Because a conflict retry re-runs the whole action, {@code paramSetter} must be free of side
   * effects and safe to run more than once. The retry re-applies it to the same {@link
   * PreparedStatement}.
   */
  static void executeUpdate(
      Connection connection,
      RdbEngineStrategy rdbEngine,
      String sql,
      boolean requiresExplicitCommit,
      ThrowableConsumer<PreparedStatement, SQLException> paramSetter)
      throws SQLException {
    try (PreparedStatement ps = connection.prepareStatement(sql)) {
      executeWithConflictRetry(
          connection,
          rdbEngine,
          requiresExplicitCommit,
          sql,
          () -> {
            paramSetter.accept(ps);
            ps.executeUpdate();
            return null;
          });
    }
  }

  /**
   * Executes a query, retrying it when the engine reports a conflict error.
   *
   * <p>Because a conflict retry re-runs the whole action, {@code resultMapper} must be free of side
   * effects and safe to run more than once. The retry re-runs it against a new {@link ResultSet}.
   * Build any collection it returns inside the lambda rather than appending to one captured from
   * the enclosing scope, which a retry would fill twice.
   */
  static <T> T executeQuery(
      Connection connection,
      RdbEngineStrategy rdbEngine,
      String sql,
      boolean requiresExplicitCommit,
      ThrowableFunction<ResultSet, T, SQLException> resultMapper)
      throws SQLException {
    try (Statement stmt = connection.createStatement()) {
      return executeWithConflictRetry(
          connection,
          rdbEngine,
          requiresExplicitCommit,
          sql,
          () -> {
            try (ResultSet rs = stmt.executeQuery(sql)) {
              return resultMapper.apply(rs);
            }
          });
    }
  }

  /**
   * Executes a query with bound parameters, retrying it when the engine reports a conflict error.
   *
   * <p>Because a conflict retry re-runs the whole action, {@code paramSetter} and {@code
   * resultMapper} must be free of side effects and safe to run more than once. The retry re-applies
   * the former to the same {@link PreparedStatement} and re-runs the latter against a new {@link
   * ResultSet}. Build any collection it returns inside the lambda rather than appending to one
   * captured from the enclosing scope, which a retry would fill twice.
   */
  static <T> T executeQuery(
      Connection connection,
      RdbEngineStrategy rdbEngine,
      String sql,
      boolean requiresExplicitCommit,
      ThrowableConsumer<PreparedStatement, SQLException> paramSetter,
      ThrowableFunction<ResultSet, T, SQLException> resultMapper)
      throws SQLException {
    try (PreparedStatement ps = connection.prepareStatement(sql)) {
      return executeWithConflictRetry(
          connection,
          rdbEngine,
          requiresExplicitCommit,
          sql,
          () -> {
            paramSetter.accept(ps);
            try (ResultSet rs = ps.executeQuery()) {
              return resultMapper.apply(rs);
            }
          });
    }
  }

  @FunctionalInterface
  interface SqlWarningHandler {
    void throwSqlWarningIfNeeded(SQLWarning warning) throws SQLException;
  }
}

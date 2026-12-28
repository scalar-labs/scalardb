package com.scalar.db.storage.jdbc;

import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Inject;
import com.scalar.db.api.ConditionBuilder;
import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DeleteBuilder;
import com.scalar.db.api.DeleteIf;
import com.scalar.db.api.DeleteIfExists;
import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.Get;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.MutationCondition;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.PutBuilder;
import com.scalar.db.api.PutIf;
import com.scalar.db.api.PutIfExists;
import com.scalar.db.api.PutIfNotExists;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.ScanAll;
import com.scalar.db.api.Scanner;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.api.VirtualTableInfo;
import com.scalar.db.api.VirtualTableJoinType;
import com.scalar.db.common.AbstractDistributedStorage;
import com.scalar.db.common.CoreError;
import com.scalar.db.common.ListScanner;
import com.scalar.db.common.StorageInfoProvider;
import com.scalar.db.common.TableMetadataManager;
import com.scalar.db.common.VirtualTableInfoManager;
import com.scalar.db.common.checker.OperationChecker;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.storage.NoMutationException;
import com.scalar.db.exception.storage.RetriableExecutionException;
import com.scalar.db.io.Column;
import com.scalar.db.util.ScalarDbUtils;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A storage implementation with JDBC for {@link DistributedStorage}.
 *
 * <p>Note that the consistency in an operation is always LINEARIZABLE in this implementation. Even
 * if consistency is specified in an operation, it will be ignored.
 *
 * @author Toshihiro Suzuki
 */
@ThreadSafe
public class JdbcDatabase extends AbstractDistributedStorage {
  private static final Logger logger = LoggerFactory.getLogger(JdbcDatabase.class);

  private final RdbEngineStrategy rdbEngine;
  private final HikariDataSource dataSource;
  private final HikariDataSource tableMetadataDataSource;
  private final TableMetadataManager tableMetadataManager;
  private final VirtualTableInfoManager virtualTableInfoManager;
  private final JdbcCrudService jdbcCrudService;
  private final boolean requiresExplicitCommit;
  private final int scanFetchSize;

  @Inject
  public JdbcDatabase(DatabaseConfig databaseConfig) {
    super(databaseConfig);
    JdbcConfig config = new JdbcConfig(databaseConfig);

    rdbEngine = RdbEngineFactory.create(config);
    dataSource = JdbcUtils.initDataSource(config, rdbEngine);
    requiresExplicitCommit = JdbcUtils.requiresExplicitCommit(dataSource, rdbEngine);
    scanFetchSize = databaseConfig.getScanFetchSize();

    tableMetadataDataSource = JdbcUtils.initDataSourceForTableMetadata(config, rdbEngine);
    JdbcAdmin jdbcAdmin = new JdbcAdmin(tableMetadataDataSource, config, requiresExplicitCommit);
    tableMetadataManager =
        new TableMetadataManager(jdbcAdmin, databaseConfig.getMetadataCacheExpirationTimeSecs());
    OperationChecker operationChecker =
        new JdbcOperationChecker(
            databaseConfig, tableMetadataManager, new StorageInfoProvider(jdbcAdmin), rdbEngine);

    jdbcCrudService =
        new JdbcCrudService(
            tableMetadataManager, operationChecker, rdbEngine, databaseConfig.getScanFetchSize());

    virtualTableInfoManager =
        new VirtualTableInfoManager(jdbcAdmin, databaseConfig.getMetadataCacheExpirationTimeSecs());
  }

  @VisibleForTesting
  JdbcDatabase(
      DatabaseConfig databaseConfig,
      RdbEngineStrategy rdbEngine,
      HikariDataSource dataSource,
      HikariDataSource tableMetadataDataSource,
      TableMetadataManager tableMetadataManager,
      VirtualTableInfoManager virtualTableInfoManager,
      JdbcCrudService jdbcCrudService,
      boolean requiresExplicitCommit) {
    super(databaseConfig);
    this.dataSource = dataSource;
    this.tableMetadataDataSource = tableMetadataDataSource;
    this.jdbcCrudService = jdbcCrudService;
    this.rdbEngine = rdbEngine;
    this.tableMetadataManager = tableMetadataManager;
    this.virtualTableInfoManager = virtualTableInfoManager;
    this.requiresExplicitCommit = requiresExplicitCommit;
    this.scanFetchSize = databaseConfig.getScanFetchSize();
  }

  @Override
  public Optional<Result> get(Get get) throws ExecutionException {
    get = copyAndSetTargetToIfNot(get);
    Connection connection = null;
    try {
      connection = dataSource.getConnection();
      if (requiresExplicitCommit) {
        connection.setAutoCommit(false);
      }
      rdbEngine.setConnectionToReadOnly(connection, true);
      Optional<Result> result = jdbcCrudService.get(get, connection);
      if (requiresExplicitCommit) {
        connection.commit();
      }
      return result;
    } catch (SQLException e) {
      try {
        if (connection != null && requiresExplicitCommit) {
          connection.rollback();
        }
      } catch (SQLException ex) {
        e.addSuppressed(ex);
      }
      throw new ExecutionException(
          CoreError.JDBC_ERROR_OCCURRED_IN_SELECTION.buildMessage(e.getMessage()), e);
    } finally {
      close(connection);
    }
  }

  @Override
  public Scanner scan(Scan scan) throws ExecutionException {
    scan = copyAndSetTargetToIfNot(scan);
    boolean requiresTransaction = requiresTransaction(scan);
    boolean inTransaction = false;
    Connection connection = null;
    try {
      connection = dataSource.getConnection();
      if (requiresTransaction && canBeProbedInAutocommit(scan)) {
        rdbEngine.setConnectionToReadOnly(connection, true);
        List<Result> results = jdbcCrudService.scan(scan, connection, scanFetchSize + 1);
        if (results.size() <= scanFetchSize) {
          close(connection);
          return new ListScanner(results);
        }
        connection.setAutoCommit(false);
        inTransaction = true;
        return jdbcCrudService.getScanner(scan, connection);
      }
      if (requiresTransaction) {
        connection.setAutoCommit(false);
        inTransaction = true;
      }
      rdbEngine.setConnectionToReadOnly(connection, true);
      return jdbcCrudService.getScanner(scan, connection);
    } catch (SQLException e) {
      try {
        if (connection != null && inTransaction) {
          connection.rollback();
        }
      } catch (SQLException ex) {
        e.addSuppressed(ex);
      }

      close(connection);
      throw new ExecutionException(
          CoreError.JDBC_ERROR_OCCURRED_IN_SELECTION.buildMessage(e.getMessage()), e);
    } catch (Exception e) {
      try {
        if (connection != null && inTransaction) {
          connection.rollback();
        }
      } catch (SQLException ex) {
        e.addSuppressed(ex);
      }

      close(connection);
      throw e;
    }
  }

  // A scan that would be read in a transaction is first read in autocommit, and the driver stops
  // reading its records at one more than the fetch size. If it returns at most the fetch size of
  // records, they are all the records of the scan, and it needs no transaction. Otherwise, it is
  // read again in a transaction. When the engine requires an explicit commit, no scan is read this
  // way, because a read in autocommit could return records from an old snapshot. The first read
  // does not add a limit to the query: with a small limit, the database may plan the query
  // differently, for example to read the whole table instead of an index for a value that few
  // records have. With a fetch size below 1, no scan is read this way, because only a scan without
  // records would fit in the first read, and neither with a fetch size of Integer.MAX_VALUE,
  // because one more than it does not fit in an int. A cross-partition scan is not read this way
  // either: to return its first records, the database may need to read most of the table, to sort
  // the records or to find the ones that match the conditions, and it would read it again if the
  // scan does not fit
  private boolean canBeProbedInAutocommit(Scan scan) {
    return !requiresExplicitCommit
        && scanFetchSize > 0
        && scanFetchSize < Integer.MAX_VALUE
        && !(scan instanceof ScanAll);
  }

  // Reading all the records of a scan needs a transaction when the engine requires an explicit
  // commit, or when the driver reads the records of a query one fetch at a time only in a
  // transaction, as the PostgreSQL one does, and the scan may need more than one fetch
  private boolean requiresTransaction(Scan scan) {
    return requiresExplicitCommit
        || (rdbEngine.requiresTransactionToFetchIncrementally()
            && (scan.getLimit() <= 0 || scan.getLimit() > scanFetchSize));
  }

  @Override
  public void put(Put put) throws ExecutionException {
    put = copyAndSetTargetToIfNot(put);

    VirtualTableInfo virtualTableInfo = getVirtualTableInfo(put);
    if (virtualTableInfo != null) {
      // For a virtual table
      List<Mutation> dividedMutations = dividePutForSourceTables(put, virtualTableInfo);
      mutateInternal(dividedMutations);
      return;
    }

    // For a regular table
    Connection connection = null;
    try {
      connection = dataSource.getConnection();
      if (requiresExplicitCommit) {
        connection.setAutoCommit(false);
      }
      if (!jdbcCrudService.put(put, connection)) {
        throw new NoMutationException(
            CoreError.NO_MUTATION_APPLIED.buildMessage(), Collections.singletonList(put));
      }
      if (requiresExplicitCommit) {
        connection.commit();
      }
    } catch (SQLException e) {
      try {
        if (connection != null && requiresExplicitCommit) {
          connection.rollback();
        }
      } catch (SQLException ex) {
        e.addSuppressed(ex);
      }
      if (rdbEngine.isConflict(e)) {
        // A conflict, such as a row lock wait timeout or a serialization failure, can occur. Throw
        // RetriableExecutionException in that case.
        throw new RetriableExecutionException(
            CoreError.JDBC_TRANSACTION_CONFLICT_OCCURRED_IN_MUTATION.buildMessage(e.getMessage()),
            e);
      }
      throw new ExecutionException(
          CoreError.JDBC_ERROR_OCCURRED_IN_MUTATION.buildMessage(e.getMessage()), e);
    } finally {
      close(connection);
    }
  }

  @Override
  public void put(List<Put> puts) throws ExecutionException {
    mutate(puts);
  }

  @Override
  public void delete(Delete delete) throws ExecutionException {
    delete = copyAndSetTargetToIfNot(delete);

    VirtualTableInfo virtualTableInfo = getVirtualTableInfo(delete);
    if (virtualTableInfo != null) {
      // For a virtual table
      List<Delete> dividedDeletes = divideDeleteForSourceTables(delete, virtualTableInfo);
      mutateInternal(dividedDeletes);
      return;
    }

    Connection connection = null;
    try {
      connection = dataSource.getConnection();
      if (requiresExplicitCommit) {
        connection.setAutoCommit(false);
      }
      if (!jdbcCrudService.delete(delete, connection)) {
        throw new NoMutationException(
            CoreError.NO_MUTATION_APPLIED.buildMessage(), Collections.singletonList(delete));
      }
      if (requiresExplicitCommit) {
        connection.commit();
      }
    } catch (SQLException e) {
      try {
        if (connection != null && requiresExplicitCommit) {
          connection.rollback();
        }
      } catch (SQLException ex) {
        e.addSuppressed(ex);
      }
      if (rdbEngine.isConflict(e)) {
        // A conflict, such as a row lock wait timeout or a serialization failure, can occur. Throw
        // RetriableExecutionException in that case.
        throw new RetriableExecutionException(
            CoreError.JDBC_TRANSACTION_CONFLICT_OCCURRED_IN_MUTATION.buildMessage(e.getMessage()),
            e);
      }
      throw new ExecutionException(
          CoreError.JDBC_ERROR_OCCURRED_IN_MUTATION.buildMessage(e.getMessage()), e);
    } finally {
      close(connection);
    }
  }

  @Override
  public void delete(List<Delete> deletes) throws ExecutionException {
    mutate(deletes);
  }

  @Override
  public void mutate(List<? extends Mutation> mutations) throws ExecutionException {
    if (mutations.size() == 1) {
      Mutation mutation = mutations.get(0);
      if (mutation instanceof Put) {
        put((Put) mutation);
        return;
      } else if (mutation instanceof Delete) {
        delete((Delete) mutation);
        return;
      }
    }

    mutations = copyAndSetTargetToIfNot(mutations);

    List<Mutation> convertedMutations = new ArrayList<>();
    for (Mutation mutation : mutations) {
      VirtualTableInfo virtualTableInfo = getVirtualTableInfo(mutation);
      if (virtualTableInfo != null) {
        // For a virtual table
        if (mutation instanceof Put) {
          Put put = (Put) mutation;
          List<Mutation> dividedMutations = dividePutForSourceTables(put, virtualTableInfo);
          convertedMutations.addAll(dividedMutations);
        } else {
          assert mutation instanceof Delete;
          Delete delete = (Delete) mutation;
          List<Delete> dividedDeletes = divideDeleteForSourceTables(delete, virtualTableInfo);
          convertedMutations.addAll(dividedDeletes);
        }
      } else {
        // For a regular table
        convertedMutations.add(mutation);
      }
    }

    mutateInternal(convertedMutations);
  }

  private void mutateInternal(List<? extends Mutation> mutations) throws ExecutionException {
    Connection connection = null;
    try {
      connection = dataSource.getConnection();
      connection.setAutoCommit(false);
    } catch (SQLException e) {
      close(connection);
      throw new ExecutionException(
          CoreError.JDBC_ERROR_OCCURRED_IN_MUTATION.buildMessage(e.getMessage()), e);
    } catch (Exception e) {
      close(connection);
      throw e;
    }

    try {
      if (!jdbcCrudService.mutate(mutations, connection)) {
        try {
          connection.rollback();
        } catch (SQLException e) {
          throw new ExecutionException(
              CoreError.JDBC_ERROR_OCCURRED_IN_MUTATION.buildMessage(e.getMessage()), e);
        }
        throw new NoMutationException(CoreError.NO_MUTATION_APPLIED.buildMessage(), mutations);
      } else {
        connection.commit();
      }
    } catch (SQLException e) {
      try {
        connection.rollback();
      } catch (SQLException sqlException) {
        throw new ExecutionException(
            CoreError.JDBC_ERROR_OCCURRED_IN_MUTATION.buildMessage(e.getMessage()), e);
      }
      if (rdbEngine.isConflict(e)) {
        // A conflict, such as a row lock wait timeout or a serialization failure, can occur. Throw
        // RetriableExecutionException in that case.
        throw new RetriableExecutionException(
            CoreError.JDBC_TRANSACTION_CONFLICT_OCCURRED_IN_MUTATION.buildMessage(e.getMessage()),
            e);
      }
      throw new ExecutionException(
          CoreError.JDBC_ERROR_OCCURRED_IN_MUTATION.buildMessage(e.getMessage()), e);
    } finally {
      close(connection);
    }
  }

  @Nullable
  private VirtualTableInfo getVirtualTableInfo(Operation operation) throws ExecutionException {
    assert operation.forNamespace().isPresent() && operation.forTable().isPresent();
    return virtualTableInfoManager.getVirtualTableInfo(
        operation.forNamespace().get(), operation.forTable().get());
  }

  private List<Mutation> dividePutForSourceTables(Put put, VirtualTableInfo virtualTableInfo)
      throws ExecutionException {
    TableMetadata leftSourceTableMetadata =
        tableMetadataManager.getTableMetadata(
            virtualTableInfo.getLeftSourceNamespaceName(),
            virtualTableInfo.getLeftSourceTableName());
    TableMetadata rightSourceTableMetadata =
        tableMetadataManager.getTableMetadata(
            virtualTableInfo.getRightSourceNamespaceName(),
            virtualTableInfo.getRightSourceTableName());
    assert leftSourceTableMetadata != null && rightSourceTableMetadata != null;

    // In a LEFT_OUTER join, a right-side record whose non-primary-key columns are all NULL and the
    // absence of a right-side record look the same through the virtual table. By default, the two
    // are treated as the same. This behavior is controlled by the operation attribute
    boolean isAllNullRightRecordTreatedAsAbsent =
        virtualTableInfo.getJoinType() == VirtualTableJoinType.LEFT_OUTER
            && JdbcOperationAttributes
                .isLeftOuterVirtualTablePutTreatingAllNullRightRecordAsAbsentEnabled(put);

    Map<String, Column<?>> columns = put.getColumns();

    // Build Put for the left source table
    PutBuilder.BuildableFromExisting putBuilderForLeftSourceTable =
        Put.newBuilder(put)
            .namespace(virtualTableInfo.getLeftSourceNamespaceName())
            .table(virtualTableInfo.getLeftSourceTableName())
            .clearValues()
            .clearCondition();

    // Add columns that belong to the left source table
    for (String columnName : leftSourceTableMetadata.getColumnNames()) {
      if (columns.containsKey(columnName)) {
        putBuilderForLeftSourceTable.value(columns.get(columnName));
      }
    }

    // Build Put for the right source table
    PutBuilder.BuildableFromExisting putBuilderForRightSourceTable =
        Put.newBuilder(put)
            .namespace(virtualTableInfo.getRightSourceNamespaceName())
            .table(virtualTableInfo.getRightSourceTableName())
            .clearValues()
            .clearCondition();

    // Add columns that belong to the right source table
    for (String columnName : rightSourceTableMetadata.getColumnNames()) {
      if (columns.containsKey(columnName)) {
        putBuilderForRightSourceTable.value(columns.get(columnName));
      }
    }

    // Handle conditions
    if (put.getCondition().isPresent()) {
      MutationCondition condition = put.getCondition().get();
      if (condition instanceof PutIfExists || condition instanceof PutIfNotExists) {
        // For PutIfExists/PutIfNotExists, apply based on the join type
        if (virtualTableInfo.getJoinType() == VirtualTableJoinType.INNER) {
          // For INNER join, apply the condition to both source tables
          putBuilderForLeftSourceTable.condition(condition);
          putBuilderForRightSourceTable.condition(condition);
        } else {
          // For LEFT_OUTER join, apply the condition only to the left source table
          putBuilderForLeftSourceTable.condition(condition);
        }
      } else if (condition instanceof PutIf) {
        // For PutIf, divide the conditional expressions based on which table the columns belong to
        PutIf putIf = (PutIf) condition;
        List<ConditionalExpression> leftExpressions = new ArrayList<>();
        List<ConditionalExpression> rightExpressions = new ArrayList<>();

        for (ConditionalExpression expression : putIf.getExpressions()) {
          String columnName = expression.getColumn().getName();
          if (leftSourceTableMetadata.getColumnNames().contains(columnName)) {
            leftExpressions.add(expression);
          } else if (rightSourceTableMetadata.getColumnNames().contains(columnName)) {
            rightExpressions.add(expression);
          }
        }

        if (!leftExpressions.isEmpty()) {
          putBuilderForLeftSourceTable.condition(ConditionBuilder.putIf(leftExpressions));
        }
        if (!rightExpressions.isEmpty()) {
          if (isAllNullRightRecordTreatedAsAbsent
              && isAllIsNullOnRightColumnsInLeftOuterJoin(virtualTableInfo, rightExpressions)) {
            // In a LEFT_OUTER join, when all conditions on the right source table columns are
            // IS_NULL, we cannot distinguish whether we should check for the existence of a
            // right-side record with NULL values or for the case where the right-side record does
            // not exist at all. Therefore, this behavior is controlled by the operation attribute.
            // By default, we convert the condition to PutIfNotExists, assuming that the more common
            // use case is to check that the right-side record does not exist.
            putBuilderForRightSourceTable.condition(ConditionBuilder.putIfNotExists());

            // A PutIf condition is satisfied only when the virtual record exists, but
            // PutIfNotExists on the right source table is also satisfied when the left-side record
            // does not exist. So, when no condition on the left source table columns requires the
            // left-side record, check that it exists with PutIfExists. The check is skipped only
            // when the RDB engine cannot execute it for the left source table
            if (leftExpressions.isEmpty()
                && isConditionalPutWithoutValuesSupported(leftSourceTableMetadata)) {
              putBuilderForLeftSourceTable.condition(ConditionBuilder.putIfExists());
            }
          } else {
            putBuilderForRightSourceTable.condition(ConditionBuilder.putIf(rightExpressions));
          }
        }
      }
    }

    Put putForLeftSourceTable = putBuilderForLeftSourceTable.build();
    Put putForRightSourceTable = putBuilderForRightSourceTable.build();

    List<Mutation> mutations = new ArrayList<>(2);
    mutations.add(putForLeftSourceTable);
    if (isAllNullRightRecordTreatedAsAbsent) {
      getMutationForRightSourceTableTreatingAllNullRecordAsAbsent(
              putForRightSourceTable, rightSourceTableMetadata)
          .ifPresent(mutations::add);
    } else {
      mutations.add(putForRightSourceTable);
    }
    return mutations;
  }

  /**
   * Returns the mutation for the right source table of a LEFT_OUTER virtual table, treating a
   * right-side record whose non-primary-key columns are all NULL as the same as the absence of a
   * right-side record. The returned mutation makes the physical state of the right source table
   * match this treatment.
   *
   * @param putForRightSourceTable the put for the right source table divided from the put for the
   *     virtual table
   * @param rightSourceTableMetadata the metadata of the right source table
   * @return the mutation for the right source table, or empty if nothing needs to be written to it
   */
  private Optional<Mutation> getMutationForRightSourceTableTreatingAllNullRecordAsAbsent(
      Put putForRightSourceTable, TableMetadata rightSourceTableMetadata) {
    Map<String, Column<?>> columns = putForRightSourceTable.getColumns();
    Optional<MutationCondition> condition = putForRightSourceTable.getCondition();

    List<String> nonPrimaryKeyColumnNames = new ArrayList<>();
    for (String columnName : rightSourceTableMetadata.getColumnNames()) {
      if (!rightSourceTableMetadata.getPartitionKeyNames().contains(columnName)
          && !rightSourceTableMetadata.getClusteringKeyNames().contains(columnName)) {
        nonPrimaryKeyColumnNames.add(columnName);
      }
    }

    if (nonPrimaryKeyColumnNames.stream().noneMatch(columns::containsKey)) {
      // The put changes no right-side column. Without a condition, writing it would at most create
      // a right-side record whose non-primary-key columns are all NULL, which is the same as the
      // absence of the record. So, skip it. With a condition, write it to check the condition. When
      // the condition is the converted PutIfNotExists, this creates such a record as in the case
      // of PutIfNotExists below
      return condition.isPresent() ? Optional.of(putForRightSourceTable) : Optional.empty();
    }

    boolean setsAllNonPrimaryKeyColumnsToNull =
        nonPrimaryKeyColumnNames.stream()
            .allMatch(c -> columns.containsKey(c) && columns.get(c).hasNullValue());
    if (!setsAllNonPrimaryKeyColumnsToNull) {
      return Optional.of(putForRightSourceTable);
    }

    if (condition.isPresent() && condition.get() instanceof PutIfNotExists) {
      // The condition was converted from IS_NULL conditions to check that the right-side record
      // does not exist. A delete cannot check that, so keep the put. When the right-side record
      // does not exist, the put creates a right-side record whose non-primary-key columns are all
      // NULL, and a later put whose condition is converted in the same way fails on the record
      return Optional.of(putForRightSourceTable);
    }

    // The put makes the right-side record the same as its absence. So, delete the record instead
    assert putForRightSourceTable.forNamespace().isPresent()
        && putForRightSourceTable.forTable().isPresent();
    DeleteBuilder.Buildable deleteBuilder =
        Delete.newBuilder()
            .namespace(putForRightSourceTable.forNamespace().get())
            .table(putForRightSourceTable.forTable().get())
            .partitionKey(putForRightSourceTable.getPartitionKey())
            .consistency(putForRightSourceTable.getConsistency())
            .attributes(putForRightSourceTable.getAttributes());
    putForRightSourceTable.getClusteringKey().ifPresent(deleteBuilder::clusteringKey);
    if (condition.isPresent()) {
      // Other than the one above, only a PutIf condition with the conditions on the right source
      // table columns is applied to the right source table in a LEFT_OUTER join
      assert condition.get() instanceof PutIf;
      deleteBuilder.condition(ConditionBuilder.deleteIf(condition.get().getExpressions()));
    }
    return Optional.of(deleteBuilder.build());
  }

  /**
   * Returns whether a conditional put that specifies only primary key values can be executed for
   * the table. Such a put becomes an UPDATE statement that assigns a column to itself. For a table
   * that has only primary key columns, the column is a primary key column, which some RDB engines
   * do not allow.
   *
   * @param tableMetadata the metadata of the table
   * @return whether a conditional put that specifies only primary key values can be executed
   */
  private boolean isConditionalPutWithoutValuesSupported(TableMetadata tableMetadata) {
    if (rdbEngine.isPrimaryKeyColumnAssignableInUpdate()) {
      return true;
    }
    return tableMetadata.getColumnNames().size()
        > tableMetadata.getPartitionKeyNames().size()
            + tableMetadata.getClusteringKeyNames().size();
  }

  private List<Delete> divideDeleteForSourceTables(Delete delete, VirtualTableInfo virtualTableInfo)
      throws ExecutionException {
    TableMetadata leftSourceTableMetadata =
        tableMetadataManager.getTableMetadata(
            virtualTableInfo.getLeftSourceNamespaceName(),
            virtualTableInfo.getLeftSourceTableName());
    TableMetadata rightSourceTableMetadata =
        tableMetadataManager.getTableMetadata(
            virtualTableInfo.getRightSourceNamespaceName(),
            virtualTableInfo.getRightSourceTableName());
    assert leftSourceTableMetadata != null && rightSourceTableMetadata != null;

    // Build Delete for the left source table
    DeleteBuilder.BuildableFromExisting deleteBuilderForLeftSourceTable =
        Delete.newBuilder(delete)
            .namespace(virtualTableInfo.getLeftSourceNamespaceName())
            .table(virtualTableInfo.getLeftSourceTableName())
            .clearCondition();

    // Build Delete for the right source table
    DeleteBuilder.BuildableFromExisting deleteBuilderForRightSourceTable =
        Delete.newBuilder(delete)
            .namespace(virtualTableInfo.getRightSourceNamespaceName())
            .table(virtualTableInfo.getRightSourceTableName())
            .clearCondition();

    // Handle conditions
    if (delete.getCondition().isPresent()) {
      MutationCondition condition = delete.getCondition().get();
      if (condition instanceof DeleteIfExists) {
        // For DeleteIfExists, apply based on the join type
        if (virtualTableInfo.getJoinType() == VirtualTableJoinType.INNER) {
          // For INNER join, apply the condition to both source tables
          deleteBuilderForLeftSourceTable.condition(condition);
          deleteBuilderForRightSourceTable.condition(condition);
        } else {
          // For LEFT_OUTER join, apply the condition only to the left source table
          deleteBuilderForLeftSourceTable.condition(condition);
        }
      } else if (condition instanceof DeleteIf) {
        // For DeleteIf, divide the conditional expressions based on which table the columns belong
        // to
        DeleteIf deleteIf = (DeleteIf) condition;
        List<ConditionalExpression> leftExpressions = new ArrayList<>();
        List<ConditionalExpression> rightExpressions = new ArrayList<>();

        for (ConditionalExpression expression : deleteIf.getExpressions()) {
          String columnName = expression.getColumn().getName();
          if (leftSourceTableMetadata.getColumnNames().contains(columnName)) {
            leftExpressions.add(expression);
          } else if (rightSourceTableMetadata.getColumnNames().contains(columnName)) {
            rightExpressions.add(expression);
          }
        }

        if (!leftExpressions.isEmpty()) {
          deleteBuilderForLeftSourceTable.condition(ConditionBuilder.deleteIf(leftExpressions));
        }
        if (!rightExpressions.isEmpty()) {
          if (isAllIsNullOnRightColumnsInLeftOuterJoin(virtualTableInfo, rightExpressions)
              && !JdbcOperationAttributes
                  .isLeftOuterVirtualTableDeleteIfIsNullOnRightColumnsAllowed(delete)) {
            // In a LEFT_OUTER join, when all conditions on the right source table columns are
            // IS_NULL, we cannot distinguish whether we should check for the existence of a
            // right-side record with NULL values or for the case where the right-side record does
            // not exist at all. This makes the delete operation semantically ambiguous. Therefore,
            // this behavior is controlled by the operation attribute. By default, we disallow this
            // operation to prevent unintended behavior.
            assert delete.forNamespace().isPresent() && delete.forTable().isPresent();
            throw new IllegalArgumentException(
                CoreError
                    .DELETE_IF_IS_NULL_FOR_RIGHT_SOURCE_TABLE_NOT_ALLOWED_FOR_LEFT_OUTER_VIRTUAL_TABLES
                    .buildMessage(
                        ScalarDbUtils.getFullTableName(
                            delete.forNamespace().get(), delete.forTable().get())));
          } else {
            deleteBuilderForRightSourceTable.condition(ConditionBuilder.deleteIf(rightExpressions));
          }
        }
      }
    }

    Delete deleteForLeftSourceTable = deleteBuilderForLeftSourceTable.build();
    Delete deleteForRightSourceTable = deleteBuilderForRightSourceTable.build();
    return Arrays.asList(deleteForLeftSourceTable, deleteForRightSourceTable);
  }

  private boolean isAllIsNullOnRightColumnsInLeftOuterJoin(
      VirtualTableInfo virtualTableInfo, List<ConditionalExpression> rightExpressions) {
    return virtualTableInfo.getJoinType() == VirtualTableJoinType.LEFT_OUTER
        && rightExpressions.stream()
            .allMatch(e -> e.getOperator() == ConditionalExpression.Operator.IS_NULL);
  }

  private void close(Connection connection) {
    try {
      if (connection != null) {
        connection.close();
      }
    } catch (SQLException e) {
      logger.warn("Failed to close the connection", e);
    }
  }

  @Override
  public void close() {
    dataSource.close();
    tableMetadataDataSource.close();
  }
}

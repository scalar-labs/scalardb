package com.scalar.db.storage.jdbc;

import static com.google.common.base.Preconditions.checkArgument;

import com.google.common.annotations.VisibleForTesting;
import com.scalar.db.api.Delete;
import com.scalar.db.api.Get;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Put;
import com.scalar.db.api.PutIfNotExists;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.ScanAll;
import com.scalar.db.api.Scanner;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.common.CoreError;
import com.scalar.db.common.TableMetadataManager;
import com.scalar.db.common.checker.OperationChecker;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.io.Key;
import com.scalar.db.storage.jdbc.query.InsertQuery;
import com.scalar.db.storage.jdbc.query.Query;
import com.scalar.db.storage.jdbc.query.QueryBuilder;
import com.scalar.db.storage.jdbc.query.SelectQuery;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.concurrent.ThreadSafe;

/**
 * A service class to perform CRUD operations.
 *
 * @author Toshihiro Suzuki
 */
@SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION")
@ThreadSafe
public class JdbcCrudService {

  private static final Comparator<Mutation> RECORD_ORDER =
      Comparator.<Mutation, String>comparing(m -> m.forNamespace().get())
          .thenComparing(m -> m.forTable().get())
          .thenComparing(Mutation::getPartitionKey)
          .thenComparing(
              m -> m.getClusteringKey().orElse(null),
              Comparator.nullsFirst(Comparator.<Key>naturalOrder()));

  private final TableMetadataManager tableMetadataManager;
  private final OperationChecker operationChecker;
  private final RdbEngineStrategy rdbEngine;
  private final QueryBuilder queryBuilder;
  private final int scanFetchSize;

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public JdbcCrudService(
      TableMetadataManager tableMetadataManager,
      OperationChecker operationChecker,
      RdbEngineStrategy rdbEngine,
      int scanFetchSize) {
    this(
        tableMetadataManager,
        operationChecker,
        rdbEngine,
        new QueryBuilder(rdbEngine),
        scanFetchSize);
  }

  @VisibleForTesting
  JdbcCrudService(
      TableMetadataManager tableMetadataManager,
      OperationChecker operationChecker,
      RdbEngineStrategy rdbEngine,
      QueryBuilder queryBuilder,
      int scanFetchSize) {
    this.tableMetadataManager = Objects.requireNonNull(tableMetadataManager);
    this.operationChecker = Objects.requireNonNull(operationChecker);
    this.rdbEngine = Objects.requireNonNull(rdbEngine);
    this.queryBuilder = Objects.requireNonNull(queryBuilder);
    this.scanFetchSize = scanFetchSize;
  }

  public Optional<Result> get(Get get, Connection connection)
      throws SQLException, ExecutionException {
    operationChecker.check(get);
    TableMetadata tableMetadata = tableMetadataManager.getTableMetadata(get);

    SelectQuery selectQuery =
        queryBuilder
            .select(get.getProjections())
            .from(get.forNamespace().get(), get.forTable().get(), tableMetadata)
            .where(get.getPartitionKey(), get.getClusteringKey(), get.getConjunctions())
            .build();

    try (PreparedStatement preparedStatement = connection.prepareStatement(selectQuery.sql())) {
      selectQuery.bind(preparedStatement);
      try (ResultSet resultSet = preparedStatement.executeQuery()) {
        if (resultSet.next()) {
          Optional<Result> ret =
              Optional.of(
                  new ResultInterpreter(get.getProjections(), tableMetadata, rdbEngine)
                      .interpret(resultSet));
          if (resultSet.next()) {
            throw new IllegalArgumentException(
                CoreError.GET_OPERATION_USED_FOR_NON_EXACT_MATCH_SELECTION.buildMessage(get));
          }
          return ret;
        }
        return Optional.empty();
      }
    }
  }

  public Scanner getScanner(Scan scan, Connection connection)
      throws SQLException, ExecutionException {
    return getScanner(scan, connection, true);
  }

  @SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION_EXCEPTION_EDGE")
  public Scanner getScanner(
      Scan scan, Connection connection, boolean commitAndCloseConnectionOnScannerClose)
      throws SQLException, ExecutionException {
    operationChecker.check(scan);

    TableMetadata tableMetadata = tableMetadataManager.getTableMetadata(scan);

    SelectQuery selectQuery = buildSelectQuery(scan, tableMetadata);
    PreparedStatement preparedStatement = connection.prepareStatement(selectQuery.sql());
    selectQuery.bind(preparedStatement);
    preparedStatement.setFetchSize(scanFetchSize);
    ResultSet resultSet = preparedStatement.executeQuery();
    return new ScannerImpl(
        new ResultInterpreter(scan.getProjections(), tableMetadata, rdbEngine),
        connection,
        preparedStatement,
        resultSet,
        commitAndCloseConnectionOnScannerClose);
  }

  public List<Result> scan(Scan scan, Connection connection)
      throws SQLException, ExecutionException {
    operationChecker.check(scan);

    TableMetadata tableMetadata = tableMetadataManager.getTableMetadata(scan);

    SelectQuery selectQuery = buildSelectQuery(scan, tableMetadata);
    try (PreparedStatement preparedStatement = connection.prepareStatement(selectQuery.sql())) {
      selectQuery.bind(preparedStatement);
      try (ResultSet resultSet = preparedStatement.executeQuery()) {
        List<Result> ret = new ArrayList<>();
        ResultInterpreter resultInterpreter =
            new ResultInterpreter(scan.getProjections(), tableMetadata, rdbEngine);
        while (resultSet.next()) {
          ret.add(resultInterpreter.interpret(resultSet));
        }
        return ret;
      }
    }
  }

  private SelectQuery buildSelectQuery(Scan scan, TableMetadata tableMetadata) {
    if (scan instanceof ScanAll) {
      return buildSelectQuery((ScanAll) scan, tableMetadata);
    }

    return queryBuilder
        .select(scan.getProjections())
        .from(scan.forNamespace().get(), scan.forTable().get(), tableMetadata)
        .where(
            scan.getPartitionKey(),
            scan.getStartClusteringKey(),
            scan.getStartInclusive(),
            scan.getEndClusteringKey(),
            scan.getEndInclusive(),
            scan.getConjunctions())
        .orderBy(scan.getOrderings())
        .limit(scan.getLimit())
        .build();
  }

  private SelectQuery buildSelectQuery(ScanAll scan, TableMetadata tableMetadata) {
    return queryBuilder
        .select(scan.getProjections())
        .from(scan.forNamespace().get(), scan.forTable().get(), tableMetadata)
        .where(scan.getConjunctions())
        .orderBy(scan.getOrderings())
        .limit(scan.getLimit())
        .build();
  }

  public boolean put(Put put, Connection connection) throws SQLException, ExecutionException {
    operationChecker.check(put);
    return executeSingleMutation(put, connection);
  }

  public boolean delete(Delete delete, Connection connection)
      throws SQLException, ExecutionException {
    operationChecker.check(delete);
    return executeSingleMutation(delete, connection);
  }

  private boolean executeSingleMutation(Mutation mutation, Connection connection)
      throws SQLException, ExecutionException {
    TableMetadata tableMetadata = tableMetadataManager.getTableMetadata(mutation);
    Query mutationQuery = buildMutationQuery(mutation, tableMetadata);
    return executeSingleMutationQuery(mutationQuery, connection);
  }

  public boolean mutate(List<? extends Mutation> mutations, Connection connection)
      throws SQLException, ExecutionException {
    checkArgument(!mutations.isEmpty(), CoreError.EMPTY_MUTATIONS_SPECIFIED.buildMessage());
    operationChecker.check(mutations);

    if (mutations.size() == 1) {
      return executeSingleMutation(mutations.get(0), connection);
    }

    // Execute the mutations in the order of their records, so that callers that write the same
    // records lock them in the same order. Only consecutive mutations with the same SQL are grouped
    // for batching, because grouping the others would make the order depend on the SQL
    List<Mutation> sortedMutations = new ArrayList<>(mutations);
    sortedMutations.sort(RECORD_ORDER);
    List<List<Query>> groups = new ArrayList<>();
    String lastSql = null;
    for (Mutation mutation : sortedMutations) {
      TableMetadata tableMetadata = tableMetadataManager.getTableMetadata(mutation);
      Query query =
          isPutIfNotExists(mutation)
              ? buildInsertQuery((Put) mutation, tableMetadata)
              : buildMutationQuery(mutation, tableMetadata);
      String sql = query.sql();
      if (!sql.equals(lastSql)) {
        groups.add(new ArrayList<>());
        lastSql = sql;
      }
      groups.get(groups.size() - 1).add(query);
    }

    for (List<Query> group : groups) {
      if (!executeGroup(group, connection)) {
        return false;
      }
    }

    return true;
  }

  private boolean executeGroup(List<Query> queries, Connection connection) throws SQLException {
    // The queries have the same SQL, so either all or none of them are for PutIfNotExists
    if (queries.get(0) instanceof InsertQuery) {
      return executeInserts(queries, connection);
    }

    return executeBatch(queries, connection);
  }

  private static boolean isPutIfNotExists(Mutation mutation) {
    return mutation.getCondition().filter(c -> c instanceof PutIfNotExists).isPresent();
  }

  private boolean executeBatch(List<Query> queries, Connection connection) throws SQLException {
    if (queries.size() == 1) {
      return executeSingleMutationQuery(queries.get(0), connection);
    }

    try (PreparedStatement preparedStatement = connection.prepareStatement(queries.get(0).sql())) {
      for (Query query : queries) {
        query.bind(preparedStatement);
        preparedStatement.addBatch();
      }

      int[] results = preparedStatement.executeBatch();

      for (int i = 0; i < results.length; i++) {
        Query query = queries.get(i);
        boolean isConditional = query instanceof ConditionalMutationQuery;
        if (isConditional && results[i] <= 0) {
          return false;
        }
      }
    }

    return true;
  }

  /**
   * Executes the INSERTs for PutIfNotExists that have the same SQL, in a batch if there are more
   * than one of them.
   */
  private boolean executeInserts(List<Query> queries, Connection connection) throws SQLException {
    try (PreparedStatement preparedStatement = connection.prepareStatement(queries.get(0).sql())) {
      int[] updateCounts;
      if (queries.size() == 1) {
        queries.get(0).bind(preparedStatement);
        updateCounts = new int[] {preparedStatement.executeUpdate()};
      } else {
        for (Query query : queries) {
          query.bind(preparedStatement);
          preparedStatement.addBatch();
        }
        updateCounts = preparedStatement.executeBatch();
      }

      // An INSERT can skip its record without an error, for example, because of a trigger or the
      // IGNORE_DUP_KEY option of SQL Server. A negative count is not a skipped record, because JDBC
      // allows a driver to return SUCCESS_NO_INFO, which is negative, for a batch
      return Arrays.stream(updateCounts).noneMatch(updateCount -> updateCount == 0);
    } catch (SQLException e) {
      // A duplicate key error means that the condition of PutIfNotExists is not met
      if (rdbEngine.isDuplicateKeyError(e)) {
        return false;
      }

      throw e;
    }
  }

  private boolean executeSingleMutationQuery(Query mutationQuery, Connection connection)
      throws SQLException {
    try (PreparedStatement preparedStatement = connection.prepareStatement(mutationQuery.sql())) {
      mutationQuery.bind(preparedStatement);
      int updateCount = preparedStatement.executeUpdate();

      // For conditional mutations, we need to check whether the mutation was applied
      if (mutationQuery instanceof ConditionalMutationQuery) {
        return updateCount > 0;
      }

      return true;
    } catch (SQLException e) {
      // For conditional mutations, we need to handle the exception
      if (mutationQuery instanceof ConditionalMutationQuery) {
        return ((ConditionalMutationQuery) mutationQuery).handleSQLException(e);
      }

      throw e;
    }
  }

  private InsertQuery buildInsertQuery(Put put, TableMetadata tableMetadata) {
    return queryBuilder
        .insertInto(put.forNamespace().get(), put.forTable().get(), tableMetadata)
        .values(put.getPartitionKey(), put.getClusteringKey(), put.getColumns())
        .build();
  }

  private Query buildMutationQuery(Mutation mutation, TableMetadata tableMetadata) {
    assert mutation instanceof Put || mutation instanceof Delete;

    if (mutation.getCondition().isPresent()) {
      return new ConditionalMutationQuery(mutation, tableMetadata, rdbEngine, queryBuilder);
    }

    if (mutation instanceof Put) {
      Put put = (Put) mutation;
      return queryBuilder
          .upsertInto(put.forNamespace().get(), put.forTable().get(), tableMetadata)
          .values(put.getPartitionKey(), put.getClusteringKey(), put.getColumns())
          .build();
    } else {
      Delete delete = (Delete) mutation;
      return queryBuilder
          .deleteFrom(delete.forNamespace().get(), delete.forTable().get(), tableMetadata)
          .where(delete.getPartitionKey(), delete.getClusteringKey())
          .build();
    }
  }
}

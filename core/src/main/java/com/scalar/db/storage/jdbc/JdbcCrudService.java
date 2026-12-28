package com.scalar.db.storage.jdbc;

import static com.google.common.base.Preconditions.checkArgument;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;
import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.ConditionalExpression.Operator;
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
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.Key;
import com.scalar.db.storage.jdbc.query.InsertQuery;
import com.scalar.db.storage.jdbc.query.MultiRowMutationQuery;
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
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.ToLongFunction;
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
    return scan(scan, connection, 0);
  }

  /**
   * Reads at most the specified number of the records of a scan. The query has the limit of the
   * scan, and the driver stops reading the records when it has read the specified number of them.
   *
   * @param scan a scan
   * @param connection a connection
   * @param maxRows the maximum number of records to read, or 0 to read all of them
   * @return the records
   * @throws SQLException if a database access error occurs
   * @throws ExecutionException if reading the table metadata fails
   */
  public List<Result> scan(Scan scan, Connection connection, int maxRows)
      throws SQLException, ExecutionException {
    operationChecker.check(scan);

    TableMetadata tableMetadata = tableMetadataManager.getTableMetadata(scan);

    SelectQuery selectQuery = buildSelectQuery(scan, tableMetadata);
    try (PreparedStatement preparedStatement = connection.prepareStatement(selectQuery.sql())) {
      selectQuery.bind(preparedStatement);
      preparedStatement.setMaxRows(maxRows);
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
    List<MutationGroup> groups = new ArrayList<>();
    String lastSql = null;
    for (Mutation mutation : sortedMutations) {
      TableMetadata tableMetadata = tableMetadataManager.getTableMetadata(mutation);
      // A PutIfNotExists is grouped by the SQL of the INSERT for its record, which is the same for
      // the records with values for the same columns of the same table. Each group of them is
      // inserted with statements built from all its records
      Query query =
          isPutIfNotExists(mutation)
              ? insertInto(Collections.singletonList((Put) mutation), tableMetadata).build()
              : buildMutationQuery(mutation, tableMetadata);
      String sql = query.sql();
      if (!sql.equals(lastSql)) {
        groups.add(new MutationGroup());
        lastSql = sql;
      }
      groups.get(groups.size() - 1).add(mutation, query);
    }

    for (MutationGroup group : groups) {
      if (!executeGroup(group, connection)) {
        return false;
      }
    }

    return true;
  }

  private boolean executeGroup(MutationGroup group, Connection connection)
      throws SQLException, ExecutionException {
    // The queries have the same SQL, so either all or none of them are for PutIfNotExists
    if (group.queries.get(0) instanceof InsertQuery) {
      return insertRecords(group.getPuts(), connection);
    }

    if (group.mutations.size() > 1
        && group.isConditional()
        && group.hasDistinctKeys()
        && !group.hasNullChecks()
        && supportsMultiRowUpdateAndDelete(group.mutations)) {
      return updateOrDeleteRecords(group.mutations, connection);
    }

    return executeBatch(group.queries, connection);
  }

  /**
   * Returns true if the database can update or delete the records of the given conditional
   * mutations, which have the same SQL, with statements for multiple records.
   */
  private boolean supportsMultiRowUpdateAndDelete(List<Mutation> mutations) {
    if (rdbEngine.supportsUpdateAndDeleteWithArrays()) {
      return true;
    }
    if (getMaxRowsOfMultiRowUpdateAndDelete(mutations.get(0)) <= 1) {
      return false;
    }
    for (Mutation mutation : mutations) {
      for (Column<?> value : MultiRowMutationQuery.getComparedValues(mutation)) {
        if (!rdbEngine.supportsComparisonWithValueInSubquery(value)) {
          return false;
        }
      }
    }
    return true;
  }

  private int getMaxRowsOfMultiRowUpdateAndDelete(Mutation mutation) {
    return rdbEngine.getMaxRowsOfMultiRowUpdateAndDelete(
        MultiRowMutationQuery.toRow(mutation).size());
  }

  /**
   * Updates or deletes the records of conditional mutations that have the same SQL and different
   * keys, with a statement that takes arrays, or with statements that take the values of multiple
   * records as rows of a subquery.
   */
  private boolean updateOrDeleteRecords(List<Mutation> mutations, Connection connection)
      throws SQLException, ExecutionException {
    TableMetadata tableMetadata = tableMetadataManager.getTableMetadata(mutations.get(0));
    List<List<Mutation>> chunks =
        rdbEngine.supportsUpdateAndDeleteWithArrays()
            ? Collections.singletonList(mutations)
            : splitIntoChunks(
                mutations,
                getMaxRowsOfMultiRowUpdateAndDelete(mutations.get(0)),
                rdbEngine.getMaxTextAndBlobLengthOfMultiRowUpdateAndDelete(),
                m -> getTextAndBlobLength(MultiRowMutationQuery.toRow(m)));
    for (List<Mutation> chunk : chunks) {
      MultiRowMutationQuery query = new MultiRowMutationQuery(rdbEngine, tableMetadata, chunk);
      try (PreparedStatement preparedStatement = connection.prepareStatement(query.sql())) {
        query.bind(preparedStatement);
        // The statement updates or deletes each record at most once, so the mutations are applied
        // only if it updates or deletes as many records as there are mutations
        if (query.execute(preparedStatement) != chunk.size()) {
          return false;
        }
      }
    }
    return true;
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
   * Inserts the records of PutIfNotExists that have values for the same columns of the same table,
   * with INSERT statements that have multiple rows of values or take arrays if the database
   * supports them.
   */
  private boolean insertRecords(List<Put> puts, Connection connection)
      throws SQLException, ExecutionException {
    TableMetadata tableMetadata = tableMetadataManager.getTableMetadata(puts.get(0));
    if (puts.size() > 1 && rdbEngine.supportsInsertWithArrays()) {
      InsertQuery query = insertInto(puts, tableMetadata).buildWithArrays();
      return executeInserts(Collections.singletonList(query), puts.size(), connection);
    }

    int maxRows = rdbEngine.getMaxRowsOfMultiRowInsert(getValueCount(puts.get(0)));
    // Statements with the same number of rows have the same SQL. Only consecutive ones are executed
    // in a batch to save round trips, so that the records are inserted in the given order
    List<InsertQuery> queries = new ArrayList<>();
    int rowCount = 0;
    for (List<Put> chunk :
        splitIntoChunks(
            puts,
            maxRows,
            rdbEngine.getMaxTextAndBlobLengthOfMultiRowInsert(),
            JdbcCrudService::getTextAndBlobLength)) {
      if (!queries.isEmpty() && chunk.size() != rowCount) {
        if (!executeInserts(queries, rowCount, connection)) {
          return false;
        }
        queries = new ArrayList<>();
      }
      queries.add(insertInto(chunk, tableMetadata).build());
      rowCount = chunk.size();
    }
    return executeInserts(queries, rowCount, connection);
  }

  /**
   * Splits the mutations into chunks, each of which has at most the given number of mutations and
   * at most the given total length of the TEXT and BLOB values, unless it has only one mutation.
   */
  private static <T extends Mutation> List<List<T>> splitIntoChunks(
      List<T> mutations, int maxRows, int maxLength, ToLongFunction<T> textAndBlobLength) {
    List<List<T>> chunks = new ArrayList<>();
    List<T> chunk = new ArrayList<>();
    long length = 0;
    for (T mutation : mutations) {
      long mutationLength = textAndBlobLength.applyAsLong(mutation);
      if (!chunk.isEmpty() && (chunk.size() >= maxRows || length + mutationLength > maxLength)) {
        chunks.add(chunk);
        chunk = new ArrayList<>();
        length = 0;
      }
      chunk.add(mutation);
      length += mutationLength;
    }
    chunks.add(chunk);
    return chunks;
  }

  /** Returns the number of the values that the INSERT statement for the Put has. */
  private static int getValueCount(Put put) {
    return put.getPartitionKey().size()
        + put.getClusteringKey().map(Key::size).orElse(0)
        + put.getColumns().size();
  }

  private static long getTextAndBlobLength(Put put) {
    return getTextAndBlobLength(
        Iterables.concat(
            put.getPartitionKey().getColumns(),
            put.getClusteringKey().map(Key::getColumns).orElse(Collections.emptyList()),
            put.getColumns().values()));
  }

  private static long getTextAndBlobLength(Iterable<Column<?>> values) {
    long length = 0;
    for (Column<?> value : values) {
      if (value.hasNullValue()) {
        continue;
      }
      if (value.getDataType() == DataType.TEXT) {
        length += value.getTextValue().length();
      } else if (value.getDataType() == DataType.BLOB) {
        length += value.getBlobValueAsByteBuffer().remaining();
      }
    }
    return length;
  }

  /**
   * Executes the INSERTs for PutIfNotExists that have the same SQL, in a batch if there are more
   * than one of them. Each INSERT has the specified number of rows.
   */
  private boolean executeInserts(List<InsertQuery> queries, int rowCount, Connection connection)
      throws SQLException {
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

      // An INSERT can skip records without an error, for example, because of a trigger or the
      // IGNORE_DUP_KEY option of SQL Server. A negative count does not mean skipped records,
      // because JDBC allows a driver to return SUCCESS_NO_INFO, which is negative, for a batch
      return Arrays.stream(updateCounts)
          .noneMatch(updateCount -> updateCount >= 0 && updateCount < rowCount);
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

  private InsertQuery.Builder insertInto(List<Put> puts, TableMetadata tableMetadata) {
    Put first = puts.get(0);
    InsertQuery.Builder builder =
        queryBuilder.insertInto(first.forNamespace().get(), first.forTable().get(), tableMetadata);
    for (Put put : puts) {
      builder.values(put.getPartitionKey(), put.getClusteringKey(), put.getColumns());
    }
    return builder;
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

  /**
   * Consecutive mutations that have the same SQL when each of them is executed with its own
   * statement.
   */
  private static final class MutationGroup {
    private final List<Mutation> mutations = new ArrayList<>();
    private final List<Query> queries = new ArrayList<>();

    private void add(Mutation mutation, Query query) {
      mutations.add(mutation);
      queries.add(query);
    }

    /**
     * Returns true if all the mutations are conditional. A delete with DeleteIfExists has the same
     * SQL as a delete without a condition, so a group can have both.
     */
    private boolean isConditional() {
      for (Query query : queries) {
        if (!(query instanceof ConditionalMutationQuery)) {
          return false;
        }
      }
      return true;
    }

    /**
     * Returns true if no two mutations have the same key. The mutations are in the order of their
     * records, so mutations with the same key are next to each other.
     */
    private boolean hasDistinctKeys() {
      for (int i = 1; i < mutations.size(); i++) {
        if (RECORD_ORDER.compare(mutations.get(i - 1), mutations.get(i)) == 0) {
          return false;
        }
      }
      return true;
    }

    /**
     * Returns true if the mutations have IS NULL or IS NOT NULL conditions. The mutations have the
     * same SQL, so they have the same operators as the first one.
     */
    private boolean hasNullChecks() {
      return mutations
          .get(0)
          .getCondition()
          .map(
              condition ->
                  condition.getExpressions().stream()
                      .map(ConditionalExpression::getOperator)
                      .anyMatch(o -> o == Operator.IS_NULL || o == Operator.IS_NOT_NULL))
          .orElse(false);
    }

    /** Returns the mutations as Puts. The mutations must be Puts. */
    private List<Put> getPuts() {
      List<Put> result = new ArrayList<>(mutations.size());
      for (Mutation mutation : mutations) {
        result.add((Put) mutation);
      }
      return result;
    }
  }
}

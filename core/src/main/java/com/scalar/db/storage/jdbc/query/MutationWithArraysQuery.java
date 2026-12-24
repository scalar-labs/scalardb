package com.scalar.db.storage.jdbc.query;

import static com.scalar.db.storage.jdbc.query.QueryUtils.getConditionString;
import static com.scalar.db.storage.jdbc.query.QueryUtils.getSelfAssignmentColumnName;

import com.google.common.collect.ImmutableList;
import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.Delete;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Put;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.Column;
import com.scalar.db.storage.jdbc.RdbEngineStrategy;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import javax.annotation.concurrent.ThreadSafe;

/**
 * A query that updates or deletes records with a statement that takes an array of the values of
 * each parameter, in the form of {@code UPDATE table t1 SET column1=t2.p1, ... FROM unnest(?, ?,
 * ...) AS t2(p1, p2, ...) WHERE t1.key1=t2.p2 AND ...} or {@code DELETE FROM table t1 USING
 * unnest(?, ?, ...) AS t2(p1, p2, ...) WHERE t1.key1=t2.p1 AND ...}. Each record has a row of
 * values in the arrays: the values to set for an update, the values of the primary key, and the
 * values of the conditions.
 *
 * <p>The mutations must be conditional puts that update records or conditional deletes, and must
 * have the same SQL when each of them is executed with its own statement, so that they set the same
 * columns and have the same conditions with different values. They must not have the same primary
 * key, because such a statement updates or deletes a record only once. They must not have IS NULL
 * or IS NOT NULL conditions, because the statement could read the table first through an index on
 * the column of such a condition, and lock the records in the order of the index.
 *
 * <p>The SQL starts with statements that set planner settings until the end of the transaction, so
 * the query must be executed in a transaction, with {@link #execute}.
 */
@ThreadSafe
public class MutationWithArraysQuery implements Query {

  private static final String TARGET_ALIAS = "t1";
  private static final String SOURCE_ALIAS = "t2";

  /**
   * Settings that make the statement lock the records in the order of the arrays. Callers that
   * write the same records pass them in the same order, so that they don't cause deadlocks. A hash
   * join or a merge join can read the table first and lock the records in another order, such as
   * their physical order, which is what PostgreSQL chooses for a small table. A nested loop reads
   * the arrays first, unless PostgreSQL estimates that the table has only one record to join. The
   * table is then read first, and without sequential scans it is read through an index, which is
   * that of the primary key unless a column with an equality condition has an index.
   *
   * <p>They are sent together with the statement, because an additional round trip would cost more
   * than the statement saves for a small number of records.
   */
  private static final ImmutableList<String> PLANNER_SETTINGS =
      ImmutableList.of(
          "SET LOCAL enable_hashjoin=off",
          "SET LOCAL enable_mergejoin=off",
          "SET LOCAL enable_seqscan=off");

  private final RdbEngineStrategy rdbEngine;
  private final TableMetadata tableMetadata;
  private final String sql;
  private final ImmutableList<ImmutableList<Column<?>>> rows;

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public MutationWithArraysQuery(
      RdbEngineStrategy rdbEngine,
      TableMetadata tableMetadata,
      List<? extends Mutation> mutations) {
    assert !mutations.isEmpty();
    this.rdbEngine = rdbEngine;
    this.tableMetadata = tableMetadata;
    sql = String.join(";", PLANNER_SETTINGS) + ";" + makeSql(mutations.get(0));
    ImmutableList.Builder<ImmutableList<Column<?>>> builder = ImmutableList.builder();
    for (Mutation mutation : mutations) {
      builder.add(toRow(mutation));
    }
    rows = builder.build();
  }

  @Override
  public String sql() {
    return sql;
  }

  @Override
  public void bind(PreparedStatement preparedStatement) throws SQLException {
    PreparedStatementBinder binder =
        new PreparedStatementBinder(preparedStatement, tableMetadata, rdbEngine);
    for (int i = 0; i < rows.get(0).size(); i++) {
      List<Column<?>> valuesOfParameter = new ArrayList<>(rows.size());
      for (List<Column<?>> row : rows) {
        valuesOfParameter.add(row.get(i));
      }
      binder.bindArrayForMutations(valuesOfParameter);
      binder.throwSQLExceptionIfOccurred();
    }
  }

  /**
   * Executes the statement prepared with the SQL of this query, to which the values are bound.
   *
   * @param preparedStatement the prepared statement
   * @return the number of records that the statement updated or deleted
   * @throws SQLException if the execution fails
   */
  public int execute(PreparedStatement preparedStatement) throws SQLException {
    preparedStatement.execute();
    // The results of the planner settings come before that of the UPDATE or DELETE statement
    for (int i = 0; i < PLANNER_SETTINGS.size(); i++) {
      preparedStatement.getMoreResults();
    }
    return preparedStatement.getUpdateCount();
  }

  private String makeSql(Mutation mutation) {
    String table =
        rdbEngine.encloseFullTableName(mutation.forNamespace().get(), mutation.forTable().get())
            + " "
            + TARGET_ALIAS;
    List<String> assignments = new ArrayList<>();
    List<String> conditions = new ArrayList<>();
    int parameterCount = 0;

    if (mutation instanceof Put) {
      for (String columnName : ((Put) mutation).getColumns().keySet()) {
        assignments.add(rdbEngine.enclose(columnName) + "=" + parameter(parameterCount++));
      }
      if (assignments.isEmpty()) {
        // An UPDATE statement needs at least one assignment. Assign a column to itself so that the
        // statement leaves the values unchanged and is still a write to the matched records
        String columnName = getSelfAssignmentColumnName(tableMetadata);
        assignments.add(rdbEngine.enclose(columnName) + "=" + target(columnName));
      }
    }

    for (Column<?> column : mutation.getPartitionKey().getColumns()) {
      conditions.add(target(column.getName()) + "=" + parameter(parameterCount++));
    }
    if (mutation.getClusteringKey().isPresent()) {
      for (Column<?> column : mutation.getClusteringKey().get().getColumns()) {
        conditions.add(target(column.getName()) + "=" + parameter(parameterCount++));
      }
    }
    for (ConditionalExpression expression : getExpressions(mutation)) {
      conditions.add(
          getConditionString(
              target(expression.getColumn().getName()),
              expression.getOperator(),
              parameter(parameterCount++)));
    }

    String source = makeSourceSqlString(parameterCount);
    String where = " WHERE " + String.join(" AND ", conditions);
    if (mutation instanceof Put) {
      return "UPDATE "
          + table
          + " SET "
          + String.join(",", assignments)
          + " FROM "
          + source
          + where;
    }
    assert mutation instanceof Delete;
    return "DELETE FROM " + table + " USING " + source + where;
  }

  private String makeSourceSqlString(int parameterCount) {
    List<String> parameterNames = new ArrayList<>(parameterCount);
    for (int i = 0; i < parameterCount; i++) {
      parameterNames.add(rdbEngine.enclose(parameterName(i)));
    }
    return "unnest("
        + String.join(",", Collections.nCopies(parameterCount, "?"))
        + ") AS "
        + SOURCE_ALIAS
        + "("
        + String.join(",", parameterNames)
        + ")";
  }

  private String target(String columnName) {
    return TARGET_ALIAS + "." + rdbEngine.enclose(columnName);
  }

  private String parameter(int index) {
    return SOURCE_ALIAS + "." + rdbEngine.enclose(parameterName(index));
  }

  private static String parameterName(int index) {
    return "p" + (index + 1);
  }

  private static ImmutableList<Column<?>> toRow(Mutation mutation) {
    ImmutableList.Builder<Column<?>> row = ImmutableList.builder();
    if (mutation instanceof Put) {
      row.addAll(((Put) mutation).getColumns().values());
    }
    row.addAll(mutation.getPartitionKey().getColumns());
    mutation.getClusteringKey().ifPresent(k -> row.addAll(k.getColumns()));
    for (ConditionalExpression expression : getExpressions(mutation)) {
      row.add(expression.getColumn());
    }
    return row.build();
  }

  private static List<ConditionalExpression> getExpressions(Mutation mutation) {
    assert mutation.getCondition().isPresent();
    return mutation.getCondition().get().getExpressions();
  }
}

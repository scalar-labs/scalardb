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
 * A query that updates or deletes multiple records of a table with one statement. Each record has a
 * row of values: the values to set for an update, the values of the primary key, and the values of
 * the conditions.
 *
 * <p>If {@link RdbEngineStrategy#supportsUpdateAndDeleteWithArrays} returns true, the statement
 * takes an array of the values of each parameter, in the form of {@code UPDATE table t1 SET
 * column1=t2.p1, ... FROM unnest(?, ?, ...) AS t2(p1, p2, ...) WHERE t1.key1=t2.p2 AND ...} or
 * {@code DELETE FROM table t1 USING unnest(?, ?, ...) AS t2(p1, p2, ...) WHERE t1.key1=t2.p1 AND
 * ...}. Otherwise, it takes the rows of values in a subquery, in the form of {@code UPDATE (SELECT
 * ? AS p1, ? AS p2, ... UNION ALL SELECT ?, ?, ...) t2 STRAIGHT_JOIN table t1 FORCE INDEX (PRIMARY)
 * ON t1.key1=t2.p2 AND ... SET t1.column1=t2.p1, ... WHERE ...} or {@code DELETE table FROM (SELECT
 * ? AS p1, ... UNION ALL SELECT ?, ...) t2 STRAIGHT_JOIN table FORCE INDEX (PRIMARY) ON
 * table.key1=t2.p1 AND ... WHERE ...}, which the database must support if {@link
 * RdbEngineStrategy#getMaxRowsOfMultiRowUpdateAndDelete} returns more than 1.
 *
 * <p>The mutations must be conditional puts that update records or conditional deletes, and must
 * have the same SQL when each of them is executed with its own statement, so that they set the same
 * columns and have the same conditions with different values. They must not have the same primary
 * key, because such a statement updates or deletes a record only once. They must not have IS NULL
 * or IS NOT NULL conditions, because the statement with arrays could read the table first through
 * an index on the column of such a condition, and lock the records in the order of the index.
 *
 * <p>With arrays, the SQL starts with statements that set planner settings until the end of the
 * transaction, so the query must be executed in a transaction. The query must be executed with
 * {@link #execute}.
 */
@ThreadSafe
public class MultiRowMutationQuery implements Query {

  private static final String TARGET_ALIAS = "t1";

  /**
   * Settings that make the statement with arrays lock the records in the order of the arrays.
   * Callers that write the same records pass them in the same order, so that they don't cause
   * deadlocks. A hash join or a merge join can read the table first and lock the records in another
   * order, such as their physical order, which is what PostgreSQL chooses for a small table. A
   * nested loop reads the arrays first, unless PostgreSQL estimates that the table has only one
   * record to join. The table is then read first, and without sequential scans it is read through
   * an index, which is that of the primary key unless a column with an equality condition has an
   * index.
   *
   * <p>They are sent together with the statement, because an additional round trip would cost more
   * than the statement saves for a small number of records.
   */
  private static final ImmutableList<String> PLANNER_SETTINGS =
      ImmutableList.of(
          "SET LOCAL enable_hashjoin=off",
          "SET LOCAL enable_mergejoin=off",
          "SET LOCAL enable_seqscan=off");

  /**
   * A comment that makes MariaDB Connector/J write the values into the statement with a subquery
   * even if the useServerPrepStmts option is set. A parameter that is a column of the subquery has
   * no type when the server prepares the statement, so the server would convert its values to a
   * type that can be too short for them. For example, MySQL would drop the fractional seconds of
   * TIMESTAMP values, and MariaDB would truncate long TEXT values, both without an error. The SQL
   * must start with the comment.
   */
  private static final String CLIENT_PREPARE_HINT = "/*client prepare*/";

  private final RdbEngineStrategy rdbEngine;
  private final TableMetadata tableMetadata;
  private final boolean withArrays;
  private final String sourceAlias;
  private final ImmutableList<ImmutableList<Column<?>>> rows;
  private final String sql;

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public MultiRowMutationQuery(
      RdbEngineStrategy rdbEngine,
      TableMetadata tableMetadata,
      List<? extends Mutation> mutations) {
    assert !mutations.isEmpty();
    this.rdbEngine = rdbEngine;
    this.tableMetadata = tableMetadata;
    withArrays = rdbEngine.supportsUpdateAndDeleteWithArrays();
    // A DELETE statement with a subquery refers to the table by its name, so the subquery has an
    // alias other than the table's name
    sourceAlias = mutations.get(0).forTable().get().equalsIgnoreCase("t2") ? "t3" : "t2";
    ImmutableList.Builder<ImmutableList<Column<?>>> builder = ImmutableList.builder();
    for (Mutation mutation : mutations) {
      builder.add(toRow(mutation));
    }
    rows = builder.build();
    String statement = makeSql(mutations.get(0));
    sql =
        withArrays
            ? String.join(";", PLANNER_SETTINGS) + ";" + statement
            : CLIENT_PREPARE_HINT + statement;
  }

  @Override
  public String sql() {
    return sql;
  }

  @Override
  public void bind(PreparedStatement preparedStatement) throws SQLException {
    PreparedStatementBinder binder =
        new PreparedStatementBinder(preparedStatement, tableMetadata, rdbEngine);
    if (withArrays) {
      for (int i = 0; i < rows.get(0).size(); i++) {
        List<Column<?>> valuesOfParameter = new ArrayList<>(rows.size());
        for (List<Column<?>> row : rows) {
          valuesOfParameter.add(row.get(i));
        }
        binder.bindArrayForMutations(valuesOfParameter);
      }
    } else {
      for (List<Column<?>> row : rows) {
        binder.bind(row);
      }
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
    if (!withArrays) {
      return preparedStatement.executeUpdate();
    }
    preparedStatement.execute();
    // The results of the planner settings come before that of the UPDATE or DELETE statement
    for (int i = 0; i < PLANNER_SETTINGS.size(); i++) {
      preparedStatement.getMoreResults();
    }
    return preparedStatement.getUpdateCount();
  }

  private String makeSql(Mutation mutation) {
    boolean update = mutation instanceof Put;
    assert update || mutation instanceof Delete;
    String fullTableName =
        rdbEngine.encloseFullTableName(mutation.forNamespace().get(), mutation.forTable().get());
    // MySQL rejects a DELETE statement that refers to the table to delete from by its alias unless
    // the connection has a default database, so such a statement refers to the table by its name
    String target = !withArrays && !update ? fullTableName : TARGET_ALIAS;
    List<String> assignments = new ArrayList<>();
    List<String> keyConditions = new ArrayList<>();
    List<String> otherConditions = new ArrayList<>();
    int parameterCount = 0;

    if (update) {
      for (String columnName : ((Put) mutation).getColumns().keySet()) {
        assignments.add(assignee(columnName) + "=" + parameter(parameterCount++));
      }
      if (assignments.isEmpty()) {
        // An UPDATE statement needs at least one assignment. Assign a column to itself so that the
        // statement leaves the values unchanged and is still a write to the matched records
        String columnName = getSelfAssignmentColumnName(tableMetadata);
        assignments.add(assignee(columnName) + "=" + column(target, columnName));
      }
    }

    for (Column<?> column : mutation.getPartitionKey().getColumns()) {
      keyConditions.add(column(target, column.getName()) + "=" + parameter(parameterCount++));
    }
    if (mutation.getClusteringKey().isPresent()) {
      for (Column<?> column : mutation.getClusteringKey().get().getColumns()) {
        keyConditions.add(column(target, column.getName()) + "=" + parameter(parameterCount++));
      }
    }
    for (ConditionalExpression expression : getExpressions(mutation)) {
      otherConditions.add(
          getConditionString(
              column(target, expression.getColumn().getName()),
              expression.getOperator(),
              parameter(parameterCount++)));
    }

    String source = makeSourceSqlString(parameterCount);
    if (withArrays) {
      List<String> conditions = new ArrayList<>(keyConditions);
      conditions.addAll(otherConditions);
      String where = " WHERE " + String.join(" AND ", conditions);
      if (update) {
        return "UPDATE "
            + fullTableName
            + " "
            + TARGET_ALIAS
            + " SET "
            + String.join(",", assignments)
            + " FROM "
            + source
            + where;
      }
      return "DELETE FROM " + fullTableName + " " + TARGET_ALIAS + " USING " + source + where;
    }

    // Read the subquery first and then the table through its primary key, so that the statement
    // locks only the records of the rows, in the order of the rows. Without STRAIGHT_JOIN, MySQL
    // and MariaDB scan a small table first and lock all its records, which causes deadlocks. FORCE
    // INDEX keeps them from scanning a table of a few records for each row
    String joinedTable =
        source
            + " STRAIGHT_JOIN "
            + fullTableName
            + (update ? " " + TARGET_ALIAS : "")
            + " FORCE INDEX (PRIMARY) ON "
            + String.join(" AND ", keyConditions);
    String where =
        otherConditions.isEmpty() ? "" : " WHERE " + String.join(" AND ", otherConditions);
    if (update) {
      return "UPDATE " + joinedTable + " SET " + String.join(",", assignments) + where;
    }
    return "DELETE " + fullTableName + " FROM " + joinedTable + where;
  }

  private String makeSourceSqlString(int parameterCount) {
    List<String> parameterNames = new ArrayList<>(parameterCount);
    for (int i = 0; i < parameterCount; i++) {
      parameterNames.add(rdbEngine.enclose(parameterName(i)));
    }
    if (withArrays) {
      return "unnest("
          + String.join(",", Collections.nCopies(parameterCount, "?"))
          + ") AS "
          + sourceAlias
          + "("
          + String.join(",", parameterNames)
          + ")";
    }

    List<String> firstRow = new ArrayList<>(parameterCount);
    for (String parameterName : parameterNames) {
      firstRow.add("? AS " + parameterName);
    }
    List<String> selects = new ArrayList<>(rows.size());
    selects.add("SELECT " + String.join(",", firstRow));
    String otherRow = "SELECT " + String.join(",", Collections.nCopies(parameterCount, "?"));
    for (int i = 1; i < rows.size(); i++) {
      selects.add(otherRow);
    }
    return "(" + String.join(" UNION ALL ", selects) + ") " + sourceAlias;
  }

  private String assignee(String columnName) {
    // An UPDATE statement with a subquery can assign values to the columns of the subquery too,
    // which can have the same names as the columns of the table, such as p1
    return withArrays ? rdbEngine.enclose(columnName) : column(TARGET_ALIAS, columnName);
  }

  private String column(String qualifier, String columnName) {
    return qualifier + "." + rdbEngine.enclose(columnName);
  }

  private String parameter(int index) {
    return column(sourceAlias, parameterName(index));
  }

  private static String parameterName(int index) {
    return "p" + (index + 1);
  }

  /**
   * Returns the values that the statement takes for a mutation, in the order of its parameters.
   *
   * @param mutation a mutation
   * @return the values
   */
  public static ImmutableList<Column<?>> toRow(Mutation mutation) {
    ImmutableList.Builder<Column<?>> row = ImmutableList.builder();
    if (mutation instanceof Put) {
      row.addAll(((Put) mutation).getColumns().values());
    }
    row.addAll(getComparedValues(mutation));
    return row.build();
  }

  /**
   * Returns the values that the statement compares the columns of the table with for a mutation,
   * which are those of the primary key and the conditions.
   *
   * @param mutation a mutation
   * @return the values
   */
  public static ImmutableList<Column<?>> getComparedValues(Mutation mutation) {
    ImmutableList.Builder<Column<?>> values = ImmutableList.builder();
    values.addAll(mutation.getPartitionKey().getColumns());
    mutation.getClusteringKey().ifPresent(k -> values.addAll(k.getColumns()));
    for (ConditionalExpression expression : getExpressions(mutation)) {
      values.add(expression.getColumn());
    }
    return values.build();
  }

  private static List<ConditionalExpression> getExpressions(Mutation mutation) {
    assert mutation.getCondition().isPresent();
    return mutation.getCondition().get().getExpressions();
  }
}

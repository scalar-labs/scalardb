package com.scalar.db.storage.jdbc.query;

import com.google.common.collect.ImmutableList;
import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.ConditionalExpression.Operator;
import com.scalar.db.api.Delete;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Put;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.Column;
import com.scalar.db.storage.jdbc.RdbEngineStrategy;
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
 * key, because such a statement updates or deletes a record only once.
 */
@ThreadSafe
public class MutationWithArraysQuery implements Query {

  private static final String TARGET_ALIAS = "t1";
  private static final String SOURCE_ALIAS = "t2";

  private final RdbEngineStrategy rdbEngine;
  private final TableMetadata tableMetadata;
  private final String sql;
  private final ImmutableList<ImmutableList<Column<?>>> rows;

  public MutationWithArraysQuery(
      RdbEngineStrategy rdbEngine,
      TableMetadata tableMetadata,
      List<? extends Mutation> mutations) {
    assert !mutations.isEmpty();
    this.rdbEngine = rdbEngine;
    this.tableMetadata = tableMetadata;
    sql = makeSql(mutations.get(0));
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
        String columnName = UpdateQuery.getSelfAssignmentColumnName(tableMetadata);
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
      String column = target(expression.getColumn().getName());
      if (expression.getOperator() == Operator.IS_NULL) {
        conditions.add(column + " IS NULL");
      } else if (expression.getOperator() == Operator.IS_NOT_NULL) {
        conditions.add(column + " IS NOT NULL");
      } else {
        conditions.add(
            column + getOperatorString(expression.getOperator()) + parameter(parameterCount++));
      }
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
      if (expression.getOperator() != Operator.IS_NULL
          && expression.getOperator() != Operator.IS_NOT_NULL) {
        row.add(expression.getColumn());
      }
    }
    return row.build();
  }

  private static List<ConditionalExpression> getExpressions(Mutation mutation) {
    assert mutation.getCondition().isPresent();
    return mutation.getCondition().get().getExpressions();
  }

  private static String getOperatorString(Operator operator) {
    switch (operator) {
      case EQ:
        return "=";
      case NE:
        return "<>";
      case GT:
        return ">";
      case GTE:
        return ">=";
      case LT:
        return "<";
      case LTE:
        return "<=";
      default:
        throw new AssertionError();
    }
  }
}

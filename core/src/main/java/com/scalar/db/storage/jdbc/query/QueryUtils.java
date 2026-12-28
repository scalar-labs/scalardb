package com.scalar.db.storage.jdbc.query;

import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.Key;
import com.scalar.db.storage.jdbc.RdbEngineStrategy;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

final class QueryUtils {

  private QueryUtils() {}

  static String getConditionString(
      String columnName, ConditionalExpression.Operator operator, RdbEngineStrategy rdbEngine) {
    return getConditionString(rdbEngine.enclose(columnName), operator, "?");
  }

  /**
   * Returns true if a condition with the operator has a value to bind. The conditions with IS NULL
   * and IS NOT NULL have no placeholder in the SQL.
   */
  static boolean takesValue(ConditionalExpression.Operator operator) {
    return operator != ConditionalExpression.Operator.IS_NULL
        && operator != ConditionalExpression.Operator.IS_NOT_NULL;
  }

  /**
   * Returns a condition that compares the column with the value. The column is enclosed and can be
   * qualified with an alias, and the value is a placeholder or a column, such as {@code ?} or
   * {@code t2.p1}.
   */
  static String getConditionString(
      String column, ConditionalExpression.Operator operator, String value) {
    switch (operator) {
      case EQ:
        return column + "=" + value;
      case NE:
        return column + "<>" + value;
      case GT:
        return column + ">" + value;
      case GTE:
        return column + ">=" + value;
      case LT:
        return column + "<" + value;
      case LTE:
        return column + "<=" + value;
      case IS_NULL:
        return column + " IS NULL";
      case IS_NOT_NULL:
        return column + " IS NOT NULL";
      default:
        throw new AssertionError();
    }
  }

  /**
   * Returns the conditions on the primary key followed by the other conditions, connected with AND,
   * such as {@code "pk"=? AND "ck"=? AND "v1">?}.
   */
  static String getPrimaryKeyAndConditionsString(
      Key partitionKey,
      Optional<Key> clusteringKey,
      List<ConditionalExpression> otherConditions,
      RdbEngineStrategy rdbEngine) {
    List<String> conditions = new ArrayList<>();
    partitionKey.getColumns().forEach(v -> conditions.add(rdbEngine.enclose(v.getName()) + "=?"));
    clusteringKey.ifPresent(
        k -> k.getColumns().forEach(v -> conditions.add(rdbEngine.enclose(v.getName()) + "=?")));
    otherConditions.forEach(
        c ->
            conditions.add(
                getConditionString(c.getColumn().getName(), c.getOperator(), rdbEngine)));
    return String.join(" AND ", conditions);
  }

  /**
   * Returns the names of the primary key columns and the other columns, followed by a placeholder
   * for each of them, such as {@code ("pk","ck","v1") VALUES (?,?,?)}.
   */
  static String getColumnsAndValuesString(
      Key partitionKey,
      Optional<Key> clusteringKey,
      Collection<String> otherColumnNames,
      RdbEngineStrategy rdbEngine) {
    List<String> names = new ArrayList<>();
    partitionKey.getColumns().forEach(v -> names.add(v.getName()));
    clusteringKey.ifPresent(k -> k.getColumns().forEach(v -> names.add(v.getName())));
    names.addAll(otherColumnNames);
    return "("
        + names.stream().map(rdbEngine::enclose).collect(Collectors.joining(","))
        + ") VALUES ("
        + names.stream().map(n -> "?").collect(Collectors.joining(","))
        + ")";
  }

  static String getSelfAssignmentColumnName(TableMetadata tableMetadata) {
    // Prefer a non-primary-key column because some databases restrict or specially handle updates
    // to primary key columns. For example, Spanner rejects an update to a primary key column even
    // when the value does not change. A primary key column is used only when the table has no
    // other column
    for (String columnName : tableMetadata.getColumnNames()) {
      if (!tableMetadata.getPartitionKeyNames().contains(columnName)
          && !tableMetadata.getClusteringKeyNames().contains(columnName)) {
        return columnName;
      }
    }
    return tableMetadata.getPartitionKeyNames().iterator().next();
  }
}

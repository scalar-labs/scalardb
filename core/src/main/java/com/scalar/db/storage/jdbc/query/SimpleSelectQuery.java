package com.scalar.db.storage.jdbc.query;

import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.ConditionalExpression.Operator;
import com.scalar.db.api.LikeExpression;
import com.scalar.db.api.Scan;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.Column;
import com.scalar.db.io.Key;
import com.scalar.db.storage.jdbc.RdbEngineStrategy;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.concurrent.ThreadSafe;

@ThreadSafe
public class SimpleSelectQuery implements SelectQuery {

  private final List<String> projections;
  private final RdbEngineStrategy rdbEngine;
  private final String schema;
  private final String table;
  private final TableMetadata tableMetadata;
  private final Optional<Key> partitionKey;
  private final Optional<Key> clusteringKey;
  private final Optional<Key> commonClusteringKey;
  private final Optional<Column<?>> startColumn;
  private final boolean startInclusive;
  private final Optional<Column<?>> endColumn;
  private final boolean endInclusive;
  private final List<Scan.Ordering> orderings;
  private final boolean isRangeQuery;
  private final Optional<String> indexedColumn;
  private final boolean isConditionalQuery;
  private final boolean isCrossPartitionQuery;
  private final MergedConjunctions conjunctions;

  SimpleSelectQuery(Builder builder) {
    projections = builder.projections;
    rdbEngine = builder.rdbEngine;
    schema = builder.schema;
    table = builder.table;
    tableMetadata = builder.tableMetadata;
    partitionKey = builder.partitionKey;
    clusteringKey = builder.clusteringKey;
    commonClusteringKey = builder.commonClusteringKey;
    startColumn = builder.startColumn;
    startInclusive = builder.startInclusive;
    endColumn = builder.endColumn;
    endInclusive = builder.endInclusive;
    orderings = builder.orderings;
    isRangeQuery = builder.isRangeQuery;
    indexedColumn = builder.indexedColumn;
    isConditionalQuery = builder.isConditionalQuery;
    isCrossPartitionQuery = builder.isCrossPartitionQuery;
    conjunctions = MergedConjunctions.of(builder.conjunctions, rdbEngine);
  }

  @Override
  public String sql() {
    StringBuilder builder =
        new StringBuilder("SELECT ")
            .append(rdbEngine.getProjectionsSqlForSelectQuery(tableMetadata, projections))
            .append(" FROM ")
            .append(rdbEngine.encloseFullTableName(schema, table));
    if (isCrossPartitionQuery) {
      // for cross-partition scan
      builder.append(crossPartitionConditionSqlString());
      builder.append(crossPartitionOrderBySqlString());
    } else {
      // for multi-dimensional map scan
      if (isConditionalQuery) {
        builder.append(" WHERE ");
        builder.append(conditionSqlString());
      }
      builder.append(orderBySqlString());
    }

    return builder.toString();
  }

  private String conditionSqlString() {
    List<String> conditions = new ArrayList<>();
    partitionKey.ifPresent(
        k -> k.getColumns().forEach(v -> conditions.add(rdbEngine.enclose(v.getName()) + "=?")));
    clusteringKey.ifPresent(
        k -> k.getColumns().forEach(v -> conditions.add(rdbEngine.enclose(v.getName()) + "=?")));
    commonClusteringKey.ifPresent(
        k -> k.getColumns().forEach(v -> conditions.add(rdbEngine.enclose(v.getName()) + "=?")));
    startColumn.ifPresent(
        c -> conditions.add(rdbEngine.enclose(c.getName()) + (startInclusive ? ">=?" : ">?")));
    endColumn.ifPresent(
        c -> conditions.add(rdbEngine.enclose(c.getName()) + (endInclusive ? "<=?" : "<?")));

    String conjunctionsSqlString = conjunctionsSqlString();
    if (conjunctionsSqlString.isEmpty()) {
      return String.join(" AND ", conditions);
    } else {
      return "(" + String.join(" AND ", conditions) + ") AND (" + conjunctionsSqlString + ")";
    }
  }

  private String crossPartitionConditionSqlString() {
    String conjunctionsSqlString = conjunctionsSqlString();
    return conjunctionsSqlString.isEmpty() ? "" : " WHERE " + conjunctionsSqlString;
  }

  private String conjunctionsSqlString() {
    String disjunctsSqlString =
        conjunctions.getDisjuncts().stream()
            .map(this::andSqlString)
            .collect(Collectors.joining(" OR "));
    if (conjunctions.getCommonConditions().isEmpty()) {
      return disjunctsSqlString;
    }

    String commonConditionsSqlString = andSqlString(conjunctions.getCommonConditions());
    return disjunctsSqlString.isEmpty()
        ? commonConditionsSqlString
        : commonConditionsSqlString + " AND (" + disjunctsSqlString + ")";
  }

  private String andSqlString(List<Set<ConditionalExpression>> conditions) {
    return conditions.stream().map(this::convert).collect(Collectors.joining(" AND "));
  }

  private String convert(Set<ConditionalExpression> alternatives) {
    ConditionalExpression condition = alternatives.iterator().next();
    String column = rdbEngine.enclose(condition.getColumn().getName());
    if (alternatives.size() == 1) {
      return column + convert(condition);
    }
    if (isComparedWithArray(condition)) {
      return column + "=ANY(?)";
    }
    return column + " IN (" + String.join(",", Collections.nCopies(alternatives.size(), "?")) + ")";
  }

  private boolean isComparedWithArray(ConditionalExpression condition) {
    return rdbEngine.supportsComparisonWithArray(condition.getColumn().getDataType());
  }

  private String convert(ConditionalExpression condition) {
    switch (condition.getOperator()) {
      case EQ:
        return "=?";
      case NE:
        return "!=?";
      case GT:
        return ">?";
      case GTE:
        return ">=?";
      case LT:
        return "<?";
      case LTE:
        return "<=?";
      case IS_NULL:
        return " IS NULL";
      case IS_NOT_NULL:
        return " IS NOT NULL";
      case LIKE:
      case NOT_LIKE:
        return convert((LikeExpression) condition);
      default:
        throw new AssertionError("Unknown operator: " + condition.getOperator());
    }
  }

  private String convert(LikeExpression condition) {
    StringBuilder builder =
        new StringBuilder(
            condition.getOperator().equals(Operator.LIKE) ? " LIKE ?" : " NOT LIKE ?");
    if (rdbEngine.getEscape(condition) != null) {
      builder.append(" ESCAPE ?");
    }
    return builder.toString();
  }

  private String orderBySqlString() {
    if (!isRangeQuery
        || indexedColumn.isPresent()
        || tableMetadata.getClusteringKeyNames().isEmpty()) {
      return "";
    }

    List<Scan.Ordering> orderingList = new ArrayList<>(orderings);

    Boolean reverse = null;
    int i = 0;
    for (String clusteringKeyName : tableMetadata.getClusteringKeyNames()) {
      if (i < orderings.size()) {
        Scan.Ordering ordering = orderings.get(i++);
        if (reverse == null) {
          reverse =
              ordering.getOrder() != tableMetadata.getClusteringOrder(ordering.getColumnName());
        }
      } else {
        Scan.Ordering.Order order = tableMetadata.getClusteringOrder(clusteringKeyName);

        if (reverse != null && reverse) {
          if (order == Scan.Ordering.Order.ASC) {
            order = Scan.Ordering.Order.DESC;
          } else {
            order = Scan.Ordering.Order.ASC;
          }
        }
        orderingList.add(
            order == Scan.Ordering.Order.ASC
                ? Scan.Ordering.asc(clusteringKeyName)
                : Scan.Ordering.desc(clusteringKeyName));
      }
    }

    return " ORDER BY "
        + orderingList.stream()
            .map(
                o ->
                    rdbEngine.getOrderingColumnSql(schema, table, o.getColumnName())
                        + " "
                        + o.getOrder())
            .collect(Collectors.joining(","));
  }

  private String crossPartitionOrderBySqlString() {
    if (orderings.isEmpty()) {
      return "";
    }

    return " ORDER BY "
        + orderings.stream()
            .map(
                o ->
                    rdbEngine.getOrderingColumnSql(schema, table, o.getColumnName())
                        + " "
                        + o.getOrder())
            .collect(Collectors.joining(","));
  }

  @Override
  public void bind(PreparedStatement preparedStatement) throws SQLException {
    PreparedStatementBinder binder =
        new PreparedStatementBinder(preparedStatement, tableMetadata, rdbEngine);
    if (partitionKey.isPresent()) {
      for (Column<?> column : partitionKey.get().getColumns()) {
        column.accept(binder);
        binder.throwSQLExceptionIfOccurred();
      }
    }

    if (clusteringKey.isPresent()) {
      for (Column<?> column : clusteringKey.get().getColumns()) {
        column.accept(binder);
        binder.throwSQLExceptionIfOccurred();
      }
    }

    if (commonClusteringKey.isPresent()) {
      for (Column<?> column : commonClusteringKey.get().getColumns()) {
        column.accept(binder);
        binder.throwSQLExceptionIfOccurred();
      }
    }

    if (startColumn.isPresent()) {
      startColumn.get().accept(binder);
      binder.throwSQLExceptionIfOccurred();
    }

    if (endColumn.isPresent()) {
      endColumn.get().accept(binder);
      binder.throwSQLExceptionIfOccurred();
    }

    bind(conjunctions.getCommonConditions(), binder);
    for (List<Set<ConditionalExpression>> disjunct : conjunctions.getDisjuncts()) {
      bind(disjunct, binder);
    }
  }

  private void bind(List<Set<ConditionalExpression>> conditions, PreparedStatementBinder binder)
      throws SQLException {
    for (Set<ConditionalExpression> alternatives : conditions) {
      ConditionalExpression condition = alternatives.iterator().next();
      if (alternatives.size() > 1 && isComparedWithArray(condition)) {
        binder.bindArray(
            alternatives.stream()
                .map(ConditionalExpression::getColumn)
                .collect(Collectors.toList()));
      } else if (alternatives.size() > 1) {
        for (ConditionalExpression alternative : alternatives) {
          alternative.getColumn().accept(binder);
          binder.throwSQLExceptionIfOccurred();
        }
      } else if (condition.getOperator().equals(Operator.LIKE)
          || condition.getOperator().equals(Operator.NOT_LIKE)) {
        binder.bindLikeClause((LikeExpression) condition);
      } else if (!condition.getColumn().hasNullValue()) {
        condition.getColumn().accept(binder);
      }
      binder.throwSQLExceptionIfOccurred();
    }
  }
}

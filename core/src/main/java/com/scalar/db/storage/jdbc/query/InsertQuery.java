package com.scalar.db.storage.jdbc.query;

import com.google.common.collect.ImmutableList;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.Column;
import com.scalar.db.io.Key;
import com.scalar.db.storage.jdbc.RdbEngineStrategy;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import javax.annotation.concurrent.ThreadSafe;

/**
 * A query that inserts records with an INSERT statement that has a row of values for each record,
 * in the form of {@code INSERT INTO table (...) VALUES (?, ...), (?, ...), ...}.
 */
@ThreadSafe
public class InsertQuery implements Query {

  private final RdbEngineStrategy rdbEngine;
  private final String schema;
  private final String table;
  private final TableMetadata tableMetadata;
  // The values of each record, all of which are for the same columns in the same order
  private final ImmutableList<ImmutableList<Column<?>>> rows;

  InsertQuery(Builder builder) {
    rdbEngine = builder.rdbEngine;
    schema = builder.schema;
    table = builder.table;
    tableMetadata = builder.tableMetadata;
    rows = builder.rows.build();
  }

  @Override
  public String sql() {
    String row = "(" + String.join(",", Collections.nCopies(rows.get(0).size(), "?")) + ")";
    return insertIntoSqlString()
        + " VALUES "
        + String.join(",", Collections.nCopies(rows.size(), row));
  }

  /** Returns the part of the SQL up to the column names, such as {@code INSERT INTO t (c1,c2)}. */
  String insertIntoSqlString() {
    return "INSERT INTO "
        + rdbEngine.encloseFullTableName(schema, table)
        + " ("
        + rows.get(0).stream()
            .map(c -> rdbEngine.enclose(c.getName()))
            .collect(Collectors.joining(","))
        + ")";
  }

  /** Returns the values of each record, in the order of the columns in the SQL. */
  List<ImmutableList<Column<?>>> getRows() {
    return rows;
  }

  PreparedStatementBinder createBinder(PreparedStatement preparedStatement) {
    return new PreparedStatementBinder(preparedStatement, tableMetadata, rdbEngine);
  }

  @Override
  public void bind(PreparedStatement preparedStatement) throws SQLException {
    PreparedStatementBinder binder = createBinder(preparedStatement);
    for (List<Column<?>> row : rows) {
      for (Column<?> column : row) {
        column.accept(binder);
        binder.throwSQLExceptionIfOccurred();
      }
    }
  }

  public static class Builder {
    private final RdbEngineStrategy rdbEngine;
    private final String schema;
    private final String table;
    private final TableMetadata tableMetadata;
    private final ImmutableList.Builder<ImmutableList<Column<?>>> rows = ImmutableList.builder();

    Builder(RdbEngineStrategy rdbEngine, String schema, String table, TableMetadata tableMetadata) {
      this.rdbEngine = rdbEngine;
      this.schema = schema;
      this.table = table;
      this.tableMetadata = tableMetadata;
    }

    /**
     * Adds the values of a record to insert. The records of a query have values for the same
     * columns, in the same order.
     *
     * @param partitionKey the partition key of the record
     * @param clusteringKey the clustering key of the record
     * @param columns the values of the other columns of the record
     * @return this builder
     */
    public Builder values(
        Key partitionKey, Optional<Key> clusteringKey, Map<String, Column<?>> columns) {
      ImmutableList.Builder<Column<?>> row = ImmutableList.builder();
      row.addAll(partitionKey.getColumns());
      clusteringKey.ifPresent(k -> row.addAll(k.getColumns()));
      row.addAll(columns.values());
      rows.add(row.build());
      return this;
    }

    public InsertQuery build() {
      return new InsertQuery(this);
    }

    /**
     * Builds a query that inserts the records with an INSERT statement that takes an array of the
     * values of each column. This method is called only if {@link
     * RdbEngineStrategy#supportsMutationsWithArrays} returns true.
     *
     * @return the query
     */
    public InsertWithArraysQuery buildWithArrays() {
      return new InsertWithArraysQuery(this);
    }
  }
}

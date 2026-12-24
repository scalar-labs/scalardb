package com.scalar.db.storage.jdbc.query;

import com.google.common.collect.ImmutableList;
import com.scalar.db.io.Column;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import javax.annotation.concurrent.ThreadSafe;

/**
 * A query that inserts records with an INSERT statement that takes an array of the values of each
 * column, in the form of {@code INSERT INTO table (column1, column2, ...) SELECT * FROM unnest(?,
 * ?, ...)}.
 */
@ThreadSafe
public class InsertWithArraysQuery extends InsertQuery {

  InsertWithArraysQuery(Builder builder) {
    super(builder);
  }

  @Override
  public String sql() {
    return insertIntoSqlString()
        + " SELECT * FROM unnest("
        + String.join(",", Collections.nCopies(getRows().get(0).size(), "?"))
        + ")";
  }

  @Override
  public void bind(PreparedStatement preparedStatement) throws SQLException {
    List<ImmutableList<Column<?>>> rows = getRows();
    PreparedStatementBinder binder = createBinder(preparedStatement);
    for (int i = 0; i < rows.get(0).size(); i++) {
      List<Column<?>> valuesOfColumn = new ArrayList<>(rows.size());
      for (List<Column<?>> row : rows) {
        valuesOfColumn.add(row.get(i));
      }
      binder.bindArrayForMutations(valuesOfColumn);
      binder.throwSQLExceptionIfOccurred();
    }
  }
}

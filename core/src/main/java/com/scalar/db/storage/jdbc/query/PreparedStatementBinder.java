package com.scalar.db.storage.jdbc.query;

import com.scalar.db.api.LikeExpression;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.BigIntColumn;
import com.scalar.db.io.BlobColumn;
import com.scalar.db.io.BooleanColumn;
import com.scalar.db.io.Column;
import com.scalar.db.io.ColumnVisitor;
import com.scalar.db.io.DataType;
import com.scalar.db.io.DateColumn;
import com.scalar.db.io.DoubleColumn;
import com.scalar.db.io.FloatColumn;
import com.scalar.db.io.IntColumn;
import com.scalar.db.io.TextColumn;
import com.scalar.db.io.TimeColumn;
import com.scalar.db.io.TimestampColumn;
import com.scalar.db.io.TimestampTZColumn;
import com.scalar.db.storage.jdbc.RdbEngineStrategy;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import javax.annotation.concurrent.NotThreadSafe;

@NotThreadSafe
public class PreparedStatementBinder implements ColumnVisitor {

  private final PreparedStatement preparedStatement;
  private final TableMetadata tableMetadata;
  private final RdbEngineStrategy rdbEngine;
  private int index = 1;
  private SQLException sqlException;

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public PreparedStatementBinder(
      PreparedStatement preparedStatement,
      TableMetadata tableMetadata,
      RdbEngineStrategy rdbEngine) {
    this.preparedStatement = preparedStatement;
    this.tableMetadata = tableMetadata;
    this.rdbEngine = rdbEngine;
  }

  /**
   * Binds the value of the column to the next parameter. Unlike {@code column.accept(binder)}, this
   * throws the exception if the binding fails.
   *
   * @param column the column
   * @throws SQLException if the binding fails
   */
  public void bind(Column<?> column) throws SQLException {
    column.accept(this);
    throwSQLExceptionIfOccurred();
  }

  /**
   * Binds the values of the columns to the next parameters, in order.
   *
   * @param columns the columns
   * @throws SQLException if the binding fails
   */
  public void bind(Iterable<? extends Column<?>> columns) throws SQLException {
    for (Column<?> column : columns) {
      bind(column);
    }
  }

  private void throwSQLExceptionIfOccurred() throws SQLException {
    if (sqlException != null) {
      throw sqlException;
    }
  }

  @Override
  public void visit(BooleanColumn column) {
    try {
      if (column.hasNullValue()) {
        preparedStatement.setNull(index++, getSqlType(column.getName()));
      } else {
        preparedStatement.setBoolean(index++, column.getBooleanValue());
      }
    } catch (SQLException e) {
      sqlException = e;
    }
  }

  @Override
  public void visit(IntColumn column) {
    try {
      if (column.hasNullValue()) {
        preparedStatement.setNull(index++, getSqlType(column.getName()));
      } else {
        preparedStatement.setInt(index++, column.getIntValue());
      }
    } catch (SQLException e) {
      sqlException = e;
    }
  }

  @Override
  public void visit(BigIntColumn column) {
    try {
      if (column.hasNullValue()) {
        preparedStatement.setNull(index++, getSqlType(column.getName()));
      } else {
        preparedStatement.setLong(index++, column.getBigIntValue());
      }
    } catch (SQLException e) {
      sqlException = e;
    }
  }

  @Override
  public void visit(FloatColumn column) {
    try {
      if (column.hasNullValue()) {
        preparedStatement.setNull(index++, getSqlType(column.getName()));
      } else {
        preparedStatement.setFloat(index++, column.getFloatValue());
      }
    } catch (SQLException e) {
      sqlException = e;
    }
  }

  @Override
  public void visit(DoubleColumn column) {
    try {
      if (column.hasNullValue()) {
        preparedStatement.setNull(index++, getSqlType(column.getName()));
      } else {
        preparedStatement.setDouble(index++, column.getDoubleValue());
      }
    } catch (SQLException e) {
      sqlException = e;
    }
  }

  @Override
  public void visit(TextColumn column) {
    try {
      if (column.hasNullValue()) {
        preparedStatement.setNull(index++, getSqlType(column.getName()));
      } else {
        preparedStatement.setString(index++, column.getTextValue());
      }
    } catch (SQLException e) {
      sqlException = e;
    }
  }

  @Override
  public void visit(BlobColumn column) {
    try {
      if (column.hasNullValue()) {
        preparedStatement.setNull(index++, getSqlType(column.getName()));
      } else {
        rdbEngine.bindBlobColumnToPreparedStatement(
            preparedStatement, index++, column.getBlobValueAsBytes());
      }
    } catch (SQLException e) {
      sqlException = e;
    }
  }

  @Override
  public void visit(DateColumn column) {
    try {
      if (column.hasNullValue()) {
        preparedStatement.setNull(index++, getSqlType(column.getName()));
      } else {
        preparedStatement.setObject(
            index++, rdbEngine.getTimeTypeStrategy().convert(rdbEngine.encode(column)));
      }
    } catch (SQLException e) {
      sqlException = e;
    }
  }

  @Override
  public void visit(TimeColumn column) {
    try {
      if (column.hasNullValue()) {
        preparedStatement.setNull(index++, getSqlType(column.getName()));
      } else {
        preparedStatement.setObject(
            index++, rdbEngine.getTimeTypeStrategy().convert(rdbEngine.encode(column)));
      }
    } catch (SQLException e) {
      sqlException = e;
    }
  }

  @Override
  public void visit(TimestampColumn column) {
    try {
      if (column.hasNullValue()) {
        preparedStatement.setNull(index++, getSqlType(column.getName()));
      } else {
        preparedStatement.setObject(
            index++, rdbEngine.getTimeTypeStrategy().convert(rdbEngine.encode(column)));
      }
    } catch (SQLException e) {
      sqlException = e;
    }
  }

  @Override
  public void visit(TimestampTZColumn column) {
    try {
      if (column.hasNullValue()) {
        preparedStatement.setNull(index++, getSqlType(column.getName()));
      } else {
        preparedStatement.setObject(
            index++, rdbEngine.getTimeTypeStrategy().convert(rdbEngine.encode(column)));
      }
    } catch (SQLException e) {
      sqlException = e;
    }
  }

  public void bindLikeClause(LikeExpression likeExpression) throws SQLException {
    String pattern = rdbEngine.getPattern(likeExpression);
    String escape = rdbEngine.getEscape(likeExpression);
    preparedStatement.setString(index++, pattern);
    if (escape != null) {
      preparedStatement.setString(index++, escape);
    }
  }

  public void bindArray(List<Column<?>> columns) throws SQLException {
    rdbEngine.bindArrayToPreparedStatement(preparedStatement, index++, columns);
  }

  public void bindArrayForMutations(List<Column<?>> columns) throws SQLException {
    rdbEngine.bindArrayForMutationsToPreparedStatement(preparedStatement, index++, columns);
  }

  private int getSqlType(String name) {
    DataType dataType = tableMetadata.getColumnDataType(name);
    return rdbEngine.getSqlTypes(dataType);
  }
}

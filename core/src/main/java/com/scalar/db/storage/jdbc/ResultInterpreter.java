package com.scalar.db.storage.jdbc;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.scalar.db.api.Result;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.common.ResultImpl;
import com.scalar.db.io.BigIntColumn;
import com.scalar.db.io.BlobColumn;
import com.scalar.db.io.BooleanColumn;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.DateColumn;
import com.scalar.db.io.DoubleColumn;
import com.scalar.db.io.FloatColumn;
import com.scalar.db.io.IntColumn;
import com.scalar.db.io.TextColumn;
import com.scalar.db.io.TimeColumn;
import com.scalar.db.io.TimestampColumn;
import com.scalar.db.io.TimestampTZColumn;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.annotation.concurrent.ThreadSafe;

@ThreadSafe
public class ResultInterpreter {

  private final Set<String> columnNames;
  private final TableMetadata metadata;
  private final RdbEngineStrategy rdbEngine;

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public ResultInterpreter(
      List<String> projections, TableMetadata metadata, RdbEngineStrategy rdbEngine) {
    Objects.requireNonNull(projections);
    this.metadata = Objects.requireNonNull(metadata);
    // The same column can be specified in the projections more than once
    this.columnNames =
        projections.isEmpty() ? metadata.getColumnNames() : ImmutableSet.copyOf(projections);
    this.rdbEngine = rdbEngine;
  }

  public Result interpret(ResultSet resultSet) throws SQLException {
    ImmutableMap.Builder<String, Column<?>> columns =
        ImmutableMap.builderWithExpectedSize(columnNames.size());
    for (String columnName : columnNames) {
      columns.put(columnName, convert(columnName, resultSet));
    }
    return new ResultImpl(columns.build(), metadata);
  }

  private Column<?> convert(String name, ResultSet resultSet) throws SQLException {
    Column<?> ret;

    DataType dataType = metadata.getColumnDataType(name);
    switch (dataType) {
      case BOOLEAN:
        boolean booleanValue = resultSet.getBoolean(name);
        ret =
            resultSet.wasNull() ? BooleanColumn.ofNull(name) : BooleanColumn.of(name, booleanValue);
        break;
      case INT:
        int intValue = resultSet.getInt(name);
        ret = resultSet.wasNull() ? IntColumn.ofNull(name) : IntColumn.of(name, intValue);
        break;
      case BIGINT:
        long bigIntValue = resultSet.getLong(name);
        ret = resultSet.wasNull() ? BigIntColumn.ofNull(name) : BigIntColumn.of(name, bigIntValue);
        break;
      case FLOAT:
        // To handle Float.MAX_VALUE in MySQL, we need to get the value as double, then cast it to
        // float
        float floatValue = (float) resultSet.getDouble(name);
        ret = resultSet.wasNull() ? FloatColumn.ofNull(name) : FloatColumn.of(name, floatValue);
        break;
      case DOUBLE:
        double doubleValue = resultSet.getDouble(name);
        ret = resultSet.wasNull() ? DoubleColumn.ofNull(name) : DoubleColumn.of(name, doubleValue);
        break;
      case TEXT:
        String textValue = resultSet.getString(name);
        ret = resultSet.wasNull() ? TextColumn.ofNull(name) : TextColumn.of(name, textValue);
        break;
      case BLOB:
        byte[] blobValue = resultSet.getBytes(name);
        ret = resultSet.wasNull() ? BlobColumn.ofNull(name) : BlobColumn.of(name, blobValue);
        break;
      case DATE:
        ret = rdbEngine.parseDateColumn(resultSet, name);
        if (resultSet.wasNull()) {
          ret = DateColumn.ofNull(name);
        }
        break;
      case TIME:
        ret = rdbEngine.parseTimeColumn(resultSet, name);
        if (resultSet.wasNull()) {
          ret = TimeColumn.ofNull(name);
        }
        break;
      case TIMESTAMP:
        ret = rdbEngine.parseTimestampColumn(resultSet, name);
        if (resultSet.wasNull()) {
          ret = TimestampColumn.ofNull(name);
        }
        break;
      case TIMESTAMPTZ:
        ret = rdbEngine.parseTimestampTZColumn(resultSet, name);
        if (resultSet.wasNull()) {
          ret = TimestampTZColumn.ofNull(name);
        }
        break;
      default:
        throw new AssertionError();
    }
    return ret;
  }
}

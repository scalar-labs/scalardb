package com.scalar.db.storage.dynamo;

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
import com.scalar.db.util.TimeRelatedColumnEncodingUtils;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

@ThreadSafe
public class ResultInterpreter {

  private final Set<String> columnNames;
  private final TableMetadata metadata;

  public ResultInterpreter(List<String> projections, TableMetadata metadata) {
    Objects.requireNonNull(projections);
    this.metadata = Objects.requireNonNull(metadata);
    // The same column can be specified in the projections more than once
    this.columnNames =
        projections.isEmpty() ? metadata.getColumnNames() : ImmutableSet.copyOf(projections);
  }

  public Result interpret(Map<String, AttributeValue> item) {
    ImmutableMap.Builder<String, Column<?>> columns =
        ImmutableMap.builderWithExpectedSize(columnNames.size());
    columnNames.forEach(name -> add(columns, name, item.get(name)));
    return new ResultImpl(columns.build(), metadata);
  }

  private void add(
      ImmutableMap.Builder<String, Column<?>> columns, String name, AttributeValue itemValue) {
    columns.put(name, convert(itemValue, name, metadata.getColumnDataType(name)));
  }

  private Column<?> convert(@Nullable AttributeValue itemValue, String name, DataType dataType) {
    boolean isNull = itemValue == null || (itemValue.nul() != null && itemValue.nul());
    switch (dataType) {
      case BOOLEAN:
        return isNull ? BooleanColumn.ofNull(name) : BooleanColumn.of(name, itemValue.bool());
      case INT:
        return isNull
            ? IntColumn.ofNull(name)
            : IntColumn.of(name, Integer.parseInt(itemValue.n()));
      case BIGINT:
        return isNull
            ? BigIntColumn.ofNull(name)
            : BigIntColumn.of(name, Long.parseLong(itemValue.n()));
      case FLOAT:
        return isNull
            ? FloatColumn.ofNull(name)
            : FloatColumn.of(name, Float.parseFloat(itemValue.n()));
      case DOUBLE:
        return isNull
            ? DoubleColumn.ofNull(name)
            : DoubleColumn.of(name, Double.parseDouble(itemValue.n()));
      case TEXT:
        return isNull ? TextColumn.ofNull(name) : TextColumn.of(name, itemValue.s());
      case BLOB:
        return isNull ? BlobColumn.ofNull(name) : BlobColumn.of(name, itemValue.b().asByteArray());
      case DATE:
        return isNull
            ? DateColumn.ofNull(name)
            : DateColumn.of(
                name, TimeRelatedColumnEncodingUtils.decodeDate(Integer.parseInt(itemValue.n())));
      case TIME:
        return isNull
            ? TimeColumn.ofNull(name)
            : TimeColumn.ofStrict(
                name, TimeRelatedColumnEncodingUtils.decodeTime(Long.parseLong(itemValue.n())));
      case TIMESTAMP:
        return isNull
            ? TimestampColumn.ofNull(name)
            : TimestampColumn.ofStrict(
                name,
                TimeRelatedColumnEncodingUtils.decodeTimestamp(Long.parseLong(itemValue.n())));
      case TIMESTAMPTZ:
        return isNull
            ? TimestampTZColumn.ofNull(name)
            : TimestampTZColumn.ofStrict(
                name,
                TimeRelatedColumnEncodingUtils.decodeTimestampTZ(Long.parseLong(itemValue.n())));
      default:
        throw new AssertionError();
    }
  }
}

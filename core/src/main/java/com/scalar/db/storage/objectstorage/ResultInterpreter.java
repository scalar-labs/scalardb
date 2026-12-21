package com.scalar.db.storage.objectstorage;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.scalar.db.api.Result;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.common.ResultImpl;
import com.scalar.db.io.Column;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.annotation.concurrent.ThreadSafe;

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

  public Result interpret(ObjectStorageRecord record) {
    ImmutableMap.Builder<String, Column<?>> columns =
        ImmutableMap.builderWithExpectedSize(columnNames.size());
    columnNames.forEach(name -> add(columns, name, record, metadata));
    return new ResultImpl(columns.build(), metadata);
  }

  private void add(
      ImmutableMap.Builder<String, Column<?>> columns,
      String name,
      ObjectStorageRecord record,
      TableMetadata metadata) {
    Object value;
    if (record.getPartitionKey().containsKey(name)) {
      value = record.getPartitionKey().get(name);
    } else if (record.getClusteringKey().containsKey(name)) {
      value = record.getClusteringKey().get(name);
    } else {
      value = record.getValues().get(name);
    }

    columns.put(name, ColumnValueMapper.convert(value, name, metadata.getColumnDataType(name)));
  }
}

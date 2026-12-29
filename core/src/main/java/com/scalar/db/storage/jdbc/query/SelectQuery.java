package com.scalar.db.storage.jdbc.query;

import static com.google.common.base.Preconditions.checkArgument;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.scalar.db.api.Scan;
import com.scalar.db.api.Selection.Conjunction;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.Column;
import com.scalar.db.io.Key;
import com.scalar.db.storage.jdbc.RdbEngineStrategy;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public interface SelectQuery extends Query {

  class Builder {
    final RdbEngineStrategy rdbEngine;
    final List<String> projections;
    String schema;
    String table;
    TableMetadata tableMetadata;
    Optional<Key> partitionKey = Optional.empty();
    Optional<Key> clusteringKey = Optional.empty();
    Optional<Key> commonClusteringKey = Optional.empty();
    Optional<Column<?>> startColumn = Optional.empty();
    boolean startInclusive;
    Optional<Column<?>> endColumn = Optional.empty();
    boolean endInclusive;
    List<Scan.Ordering> orderings = Collections.emptyList();
    private int limit;
    boolean isRangeQuery;
    Optional<String> indexedColumn = Optional.empty();
    boolean isConditionalQuery;
    boolean isCrossPartitionQuery;
    Set<Conjunction> conjunctions = Collections.emptySet();
    List<Column<?>> leadingKeyColumns = Collections.emptyList();
    List<Column<?>> lastKeyColumnValues = Collections.emptyList();

    Builder(RdbEngineStrategy rdbEngine, List<String> projections) {
      this.rdbEngine = rdbEngine;
      this.projections = projections;
    }

    public Builder from(String schema, String table, TableMetadata tableMetadata) {
      this.schema = schema;
      this.table = table;
      this.tableMetadata = tableMetadata;
      return this;
    }

    /*
     * Assumes this is called by get operations
     */
    public Builder where(
        Key partitionKey, Optional<Key> clusteringKey, Set<Conjunction> conjunctions) {
      isConditionalQuery = true;
      this.partitionKey = Optional.of(partitionKey);
      this.clusteringKey = clusteringKey;
      this.conjunctions = ImmutableSet.copyOf(conjunctions);
      setIndexInfoIfUsed(partitionKey);
      return this;
    }

    /*
     * Assumes this is called by multi-get operations: selects the records whose primary key
     * columns but the last equal leadingKeyColumns and whose last primary key column is one of
     * lastKeyColumnValues (all on the same column, at least one), and that match any of the
     * conjunctions when there are any
     */
    public Builder where(
        List<Column<?>> leadingKeyColumns,
        List<Column<?>> lastKeyColumnValues,
        Set<Conjunction> conjunctions) {
      checkArgument(!lastKeyColumnValues.isEmpty());
      isConditionalQuery = true;
      this.leadingKeyColumns = ImmutableList.copyOf(leadingKeyColumns);
      this.lastKeyColumnValues = ImmutableList.copyOf(lastKeyColumnValues);
      this.conjunctions = ImmutableSet.copyOf(conjunctions);
      return this;
    }

    /*
     * Assumes this is called by scan operations
     */
    public Builder where(
        Key partitionKey,
        Optional<Key> startClusteringKey,
        boolean startInclusive,
        Optional<Key> endClusteringKey,
        boolean endInclusive,
        Set<Conjunction> conjunctions) {
      isConditionalQuery = true;

      this.partitionKey = Optional.of(partitionKey);

      if (startClusteringKey.isPresent()) {
        Key.Builder keyBuilder = Key.newBuilder();
        startClusteringKey
            .get()
            .getColumns()
            .subList(0, startClusteringKey.get().size() - 1)
            .forEach(keyBuilder::add);
        commonClusteringKey = Optional.of(keyBuilder.build());
      } else {
        endClusteringKey.ifPresent(
            values -> {
              Key.Builder keyBuilder = Key.newBuilder();
              values.getColumns().subList(0, values.size() - 1).forEach(keyBuilder::add);
              commonClusteringKey = Optional.of(keyBuilder.build());
            });
      }

      if (startClusteringKey.isPresent()) {
        startColumn =
            Optional.of(
                startClusteringKey.get().getColumns().get(startClusteringKey.get().size() - 1));
        this.startInclusive = startInclusive;
      }

      if (endClusteringKey.isPresent()) {
        endColumn =
            Optional.of(endClusteringKey.get().getColumns().get(endClusteringKey.get().size() - 1));
        this.endInclusive = endInclusive;
      }

      this.conjunctions = ImmutableSet.copyOf(conjunctions);

      isRangeQuery = true;
      setIndexInfoIfUsed(partitionKey);

      return this;
    }

    private void setIndexInfoIfUsed(Key partitionKey) {
      if (tableMetadata == null) {
        throw new IllegalStateException("tableMetadata is null");
      }

      if (partitionKey.size() > 1) {
        return;
      }

      String column = partitionKey.getColumns().get(0).getName();
      if (!tableMetadata.getSecondaryIndexNames().contains(column)) {
        return;
      }

      indexedColumn = Optional.of(column);
    }

    /*
     * Assumes this is called by cross-partition scan operations
     */
    public Builder where(Set<Conjunction> conjunctions) {
      isCrossPartitionQuery = true;
      this.conjunctions = ImmutableSet.copyOf(conjunctions);
      return this;
    }

    @SuppressFBWarnings("EI_EXPOSE_REP2")
    public Builder orderBy(List<Scan.Ordering> orderings) {
      this.orderings = orderings;
      return this;
    }

    public Builder limit(int limit) {
      this.limit = limit;
      return this;
    }

    public SelectQuery build() {
      if (limit > 0) {
        return rdbEngine.buildSelectWithLimitQuery(this, limit);
      }
      return new SimpleSelectQuery(this);
    }
  }
}

package com.scalar.db.transaction.consensuscommit;

import com.google.common.collect.ImmutableMap;
import com.scalar.db.api.AndConditionSet;
import com.scalar.db.api.ConditionBuilder;
import com.scalar.db.api.ConditionSetBuilder;
import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.Consistency;
import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.DistributedStorageAdmin;
import com.scalar.db.api.Get;
import com.scalar.db.api.GetBuilder;
import com.scalar.db.api.Insert;
import com.scalar.db.api.LikeExpression;
import com.scalar.db.api.MutationCondition;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.PutBuilder;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.ScanAll;
import com.scalar.db.api.ScanBuilder;
import com.scalar.db.api.Selection;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.api.Update;
import com.scalar.db.api.UpdateIf;
import com.scalar.db.api.UpdateIfExists;
import com.scalar.db.api.Upsert;
import com.scalar.db.common.CoreError;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.transaction.UnsatisfiedConditionException;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.IntColumn;
import com.scalar.db.io.Key;
import com.scalar.db.util.ScalarDbUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class ConsensusCommitUtils {

  private static final Logger logger = LoggerFactory.getLogger(ConsensusCommitUtils.class);

  private static final ImmutableMap<String, DataType> BEFORE_IMAGE_META_COLUMNS =
      ImmutableMap.<String, DataType>builder()
          .put(Attribute.BEFORE_ID, DataType.TEXT)
          .put(Attribute.BEFORE_STATE, DataType.INT)
          .put(Attribute.BEFORE_VERSION, DataType.INT)
          .put(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
          .put(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
          .build();

  private static final ImmutableMap<String, DataType> AFTER_IMAGE_META_COLUMNS =
      ImmutableMap.<String, DataType>builder()
          .put(Attribute.ID, DataType.TEXT)
          .put(Attribute.STATE, DataType.INT)
          .put(Attribute.VERSION, DataType.INT)
          .put(Attribute.PREPARED_AT, DataType.BIGINT)
          .put(Attribute.COMMITTED_AT, DataType.BIGINT)
          .build();

  private static final ImmutableMap<String, DataType> TRANSACTION_META_COLUMNS =
      ImmutableMap.<String, DataType>builder()
          .putAll(AFTER_IMAGE_META_COLUMNS)
          .putAll(BEFORE_IMAGE_META_COLUMNS)
          .build();

  private ConsensusCommitUtils() {}

  /**
   * Builds a transaction table metadata based on the specified table metadata.
   *
   * @param tableMetadata the base table metadata to build a transaction table metadata
   * @return a transaction table metadata based on the table metadata
   */
  public static TableMetadata buildTransactionTableMetadata(TableMetadata tableMetadata) {
    return buildTransactionTableMetadata(tableMetadata, false);
  }

  /**
   * Builds a transaction table metadata based on the specified table metadata.
   *
   * @param tableMetadata the base table metadata to build a transaction table metadata
   * @param isIndexEventuallyConsistentReadEnabled if true, secondary indexes on before-image
   *     columns are not added
   * @return a transaction table metadata based on the table metadata
   */
  public static TableMetadata buildTransactionTableMetadata(
      TableMetadata tableMetadata, boolean isIndexEventuallyConsistentReadEnabled) {
    checkIsNotTransactionMetaColumn(tableMetadata.getColumnNames());
    Set<String> nonPrimaryKeyColumns = getNonPrimaryKeyColumns(tableMetadata);
    checkBeforeColumnsDoNotAlreadyExist(nonPrimaryKeyColumns, tableMetadata);

    // Build a transaction table metadata
    TableMetadata.Builder builder = TableMetadata.newBuilder(tableMetadata);
    TRANSACTION_META_COLUMNS.forEach(builder::addColumn);
    nonPrimaryKeyColumns.forEach(
        c -> builder.addColumn(Attribute.BEFORE_PREFIX + c, tableMetadata.getColumnDataType(c)));

    if (!isIndexEventuallyConsistentReadEnabled) {
      // Add secondary indexes on before image columns for columns that have secondary indexes
      tableMetadata.getSecondaryIndexNames().stream()
          .filter(nonPrimaryKeyColumns::contains)
          .forEach(indexCol -> builder.addSecondaryIndex(Attribute.BEFORE_PREFIX + indexCol));
    }

    return builder.build();
  }

  /**
   * Build a table metadata of a decoupled transaction metadata table based on the specified table
   * metadata. This is for the transaction metadata decoupling feature.
   *
   * @param tableMetadata the table metadata of the data table
   * @return the table metadata of a transaction metadata table
   */
  public static TableMetadata buildTransactionMetadataTableMetadata(TableMetadata tableMetadata) {
    return buildTransactionMetadataTableMetadata(tableMetadata, false);
  }

  /**
   * Builds a table metadata of a decoupled transaction metadata table based on the specified table
   * metadata. This is for the transaction metadata decoupling feature.
   *
   * @param tableMetadata the table metadata of the data table
   * @param isIndexEventuallyConsistentReadEnabled if true, secondary indexes on before-image
   *     columns are not added
   * @return the table metadata of a transaction metadata table
   */
  public static TableMetadata buildTransactionMetadataTableMetadata(
      TableMetadata tableMetadata, boolean isIndexEventuallyConsistentReadEnabled) {
    checkIsNotTransactionMetaColumn(tableMetadata.getColumnNames());
    Set<String> nonPrimaryKeyColumns = getNonPrimaryKeyColumns(tableMetadata);
    checkBeforeColumnsDoNotAlreadyExist(nonPrimaryKeyColumns, tableMetadata);

    TableMetadata.Builder builder = TableMetadata.newBuilder();

    // Add primary key columns
    for (String partitionKeyName : tableMetadata.getPartitionKeyNames()) {
      builder.addColumn(partitionKeyName, tableMetadata.getColumnDataType(partitionKeyName));
      builder.addPartitionKey(partitionKeyName);
    }
    for (String clusteringKeyName : tableMetadata.getClusteringKeyNames()) {
      builder.addColumn(clusteringKeyName, tableMetadata.getColumnDataType(clusteringKeyName));
      builder.addClusteringKey(
          clusteringKeyName, tableMetadata.getClusteringOrder(clusteringKeyName));
    }

    // Add transaction meta columns
    TRANSACTION_META_COLUMNS.forEach(builder::addColumn);

    // Add before image columns for non-primary key columns
    nonPrimaryKeyColumns.forEach(
        c -> builder.addColumn(Attribute.BEFORE_PREFIX + c, tableMetadata.getColumnDataType(c)));

    if (!isIndexEventuallyConsistentReadEnabled) {
      // Add secondary indexes on before image columns for columns that have secondary indexes
      tableMetadata.getSecondaryIndexNames().stream()
          .filter(nonPrimaryKeyColumns::contains)
          .forEach(indexCol -> builder.addSecondaryIndex(Attribute.BEFORE_PREFIX + indexCol));
    }

    return builder.build();
  }

  private static void checkIsNotTransactionMetaColumn(Set<String> columnNames) {
    TRANSACTION_META_COLUMNS
        .keySet()
        .forEach(
            c -> {
              if (columnNames.contains(c)) {
                throw new IllegalArgumentException(
                    CoreError.CONSENSUS_COMMIT_COLUMN_RESERVED_AS_TRANSACTION_METADATA.buildMessage(
                        c));
              }
            });
  }

  private static void checkBeforeColumnsDoNotAlreadyExist(
      Set<String> nonPrimaryKeyColumns, TableMetadata tableMetadata) {
    nonPrimaryKeyColumns.forEach(
        c -> {
          String beforePrefixed = Attribute.BEFORE_PREFIX + c;
          if (tableMetadata.getColumnNames().contains(beforePrefixed)) {
            throw new IllegalArgumentException(
                CoreError
                    .CONSENSUS_COMMIT_BEFORE_PREFIXED_COLUMN_FOR_NON_PRIMARY_KEY_RESERVED_AS_TRANSACTION_METADATA
                    .buildMessage(beforePrefixed));
          }
        });
  }

  public static String getBeforeImageColumnName(String columnName, TableMetadata tableMetadata) {
    checkIsNotTransactionMetaColumn(Collections.singleton(columnName));
    checkBeforeColumnsDoNotAlreadyExist(Collections.singleton(columnName), tableMetadata);

    return Attribute.BEFORE_PREFIX + columnName;
  }

  /**
   * Returns whether the specified table metadata is transactional.
   *
   * <p>This method checks all the transaction meta columns including the before prefix column, and
   * if any of them is missing, it returns false.
   *
   * @param tableMetadata a table metadata
   * @return whether the table metadata is transactional
   */
  public static boolean isTransactionTableMetadata(TableMetadata tableMetadata) {
    // if the table metadata doesn't have the transaction meta columns, it's not transactional
    for (String column : TRANSACTION_META_COLUMNS.keySet()) {
      if (!tableMetadata.getColumnNames().contains(column)) {
        return false;
      }
    }

    // if the table metadata doesn't have the before prefix columns, it's not transactional
    for (String nonPrimaryKeyColumn : getNonPrimaryKeyColumns(tableMetadata)) {
      if (TRANSACTION_META_COLUMNS.containsKey(nonPrimaryKeyColumn)) {
        continue;
      }
      // check if a column that has either the following name exists or not:
      //   - "before_" + the column name
      //   - the column name without the "before_" prefix
      // if both columns don't exist, the table metadata is not transactional
      if (!tableMetadata.getColumnNames().contains(Attribute.BEFORE_PREFIX + nonPrimaryKeyColumn)
          && !(nonPrimaryKeyColumn.startsWith(Attribute.BEFORE_PREFIX)
              && tableMetadata
                  .getColumnNames()
                  .contains(nonPrimaryKeyColumn.substring(Attribute.BEFORE_PREFIX.length())))) {
        return false;
      }
    }
    return true;
  }

  /**
   * Get non-primary key columns from the specified table metadata.
   *
   * @param tableMetadata a table metadata
   * @return a set of non-primary key column names
   */
  public static Set<String> getNonPrimaryKeyColumns(TableMetadata tableMetadata) {
    return tableMetadata.getColumnNames().stream()
        .filter(c -> !tableMetadata.getPartitionKeyNames().contains(c))
        .filter(c -> !tableMetadata.getClusteringKeyNames().contains(c))
        .collect(Collectors.toSet());
  }

  /**
   * Get transaction meta columns.
   *
   * @return a map of transaction meta columns
   */
  public static Map<String, DataType> getTransactionMetaColumns() {
    return TRANSACTION_META_COLUMNS;
  }

  /**
   * Removes transaction meta columns from the specified table metadata.
   *
   * @param tableMetadata a transaction table metadata
   * @return a table metadata without transaction meta columns
   */
  public static TableMetadata removeTransactionMetaColumns(TableMetadata tableMetadata) {
    Set<String> transactionMetaColumns = new HashSet<>(TRANSACTION_META_COLUMNS.keySet());
    transactionMetaColumns.addAll(
        tableMetadata.getColumnNames().stream()
            .filter(c -> c.startsWith(Attribute.BEFORE_PREFIX))
            .filter(
                c ->
                    tableMetadata
                        .getColumnNames()
                        .contains(c.substring(Attribute.BEFORE_PREFIX.length())))
            .collect(Collectors.toSet()));

    TableMetadata.Builder builder = TableMetadata.newBuilder();
    tableMetadata.getPartitionKeyNames().forEach(builder::addPartitionKey);
    tableMetadata
        .getClusteringKeyNames()
        .forEach(c -> builder.addClusteringKey(c, tableMetadata.getClusteringOrder(c)));
    tableMetadata.getColumnNames().stream()
        .filter(c -> !transactionMetaColumns.contains(c))
        .forEach(c -> builder.addColumn(c, tableMetadata.getColumnDataType(c)));
    tableMetadata.getSecondaryIndexNames().stream()
        .filter(c -> !transactionMetaColumns.contains(c))
        .forEach(builder::addSecondaryIndex);
    return builder.build();
  }

  /**
   * Returns whether the specified column is a transaction meta column or not.
   *
   * @param columnName a column name
   * @param tableMetadata a transaction table metadata
   * @return whether the specified column is a transaction meta column or not
   */
  public static boolean isTransactionMetaColumn(String columnName, TableMetadata tableMetadata) {
    return AFTER_IMAGE_META_COLUMNS.containsKey(columnName)
        || isBeforeImageColumn(columnName, tableMetadata);
  }

  /**
   * Returns whether the specified column is a part of the before image columns or not.
   *
   * @param columnName a column name
   * @param tableMetadata a transaction table metadata
   * @return whether the specified column is a part of the before image columns or not
   */
  public static boolean isBeforeImageColumn(String columnName, TableMetadata tableMetadata) {
    if (!tableMetadata.getColumnNames().contains(columnName)
        || tableMetadata.getPartitionKeyNames().contains(columnName)
        || tableMetadata.getClusteringKeyNames().contains(columnName)) {
      return false;
    }

    if (BEFORE_IMAGE_META_COLUMNS.containsKey(columnName)) {
      return true;
    }
    if (columnName.startsWith(Attribute.BEFORE_PREFIX)) {
      // if the column name without the "before_" prefix exists, it's a part of the before image
      // columns
      return tableMetadata
          .getColumnNames()
          .contains(columnName.substring(Attribute.BEFORE_PREFIX.length()));
    }
    return false;
  }

  /**
   * Returns whether the specified column is a part of the after image columns or not.
   *
   * @param columnName a column name
   * @param tableMetadata a transaction table metadata
   * @return whether the specified column is a part of the after image columns or not
   */
  public static boolean isAfterImageColumn(String columnName, TableMetadata tableMetadata) {
    if (!tableMetadata.getColumnNames().contains(columnName)) {
      return false;
    }
    return !isBeforeImageColumn(columnName, tableMetadata);
  }

  static Put createPutForInsert(Insert insert) {
    PutBuilder.Buildable buildable =
        Put.newBuilder()
            .namespace(insert.forNamespace().orElse(null))
            .table(insert.forTable().orElse(null))
            .partitionKey(insert.getPartitionKey());
    insert.getClusteringKey().ifPresent(buildable::clusteringKey);
    insert.getColumns().values().forEach(buildable::value);
    buildable.enableInsertMode();
    return buildable.build();
  }

  static Put createPutForUpsert(Upsert upsert) {
    PutBuilder.Buildable buildable =
        Put.newBuilder()
            .namespace(upsert.forNamespace().orElse(null))
            .table(upsert.forTable().orElse(null))
            .partitionKey(upsert.getPartitionKey());
    upsert.getClusteringKey().ifPresent(buildable::clusteringKey);
    upsert.getColumns().values().forEach(buildable::value);
    buildable.enableImplicitPreRead();
    return buildable.build();
  }

  static Put createPutForUpdate(Update update) {
    PutBuilder.Buildable buildable =
        Put.newBuilder()
            .namespace(update.forNamespace().orElse(null))
            .table(update.forTable().orElse(null))
            .partitionKey(update.getPartitionKey());
    update.getClusteringKey().ifPresent(buildable::clusteringKey);
    update.getColumns().values().forEach(buildable::value);
    if (update.getCondition().isPresent()) {
      if (update.getCondition().get() instanceof UpdateIf) {
        update
            .getCondition()
            .ifPresent(c -> buildable.condition(ConditionBuilder.putIf(c.getExpressions())));
      } else {
        assert update.getCondition().get() instanceof UpdateIfExists;
        buildable.condition(ConditionBuilder.putIfExists());
      }
    } else {
      buildable.condition(ConditionBuilder.putIfExists());
    }
    buildable.enableImplicitPreRead();
    return buildable.build();
  }

  static String convertUnsatisfiedConditionExceptionMessageForUpdate(
      UnsatisfiedConditionException e, MutationCondition condition) {
    String message = e.getMessage();
    if (message.contains("PutIf") || message.contains("PutIfExists")) {
      return message.replaceFirst("PutIf|PutIfExists", condition.getClass().getSimpleName());
    }
    return message;
  }

  /**
   * Returns the next `tx_version` based on the current value.
   *
   * @param currentTxVersion The current `tx_version`, if it exists, or null otherwise.
   * @return The next `tx_version`.
   */
  public static int getNextTxVersion(@Nullable Integer currentTxVersion) {
    if (currentTxVersion == null) {
      return 1;
    } else {
      return currentTxVersion + 1;
    }
  }

  static void createAfterImageColumnsFromBeforeImage(
      Map<String, Column<?>> columns,
      TransactionResult result,
      Set<String> beforeImageColumnNames) {
    result
        .getColumns()
        .forEach(
            (k, v) -> {
              if (beforeImageColumnNames.contains(k)) {
                String columnName = k.substring(Attribute.BEFORE_PREFIX.length());
                if (columnName.equals(Attribute.VERSION) && v.getIntValue() == 0) {
                  // Since we use version 0 instead of copying NULL for before_version when updating
                  // a NULL-transaction-metadata record, we conversely change 0 to NULL for
                  // rollback. See also PrepareMutationComposer.
                  columns.put(columnName, IntColumn.ofNull(Attribute.VERSION));
                } else {
                  columns.put(columnName, v.copyWith(columnName));
                }
              }
            });
  }

  static TransactionTableMetadata getTransactionTableMetadata(
      TransactionTableMetadataManager tableMetadataManager, Operation operation)
      throws ExecutionException {
    TransactionTableMetadata metadata = tableMetadataManager.getTransactionTableMetadata(operation);
    if (metadata == null) {
      assert operation.forFullTableName().isPresent();
      throw new IllegalArgumentException(
          CoreError.TABLE_NOT_FOUND.buildMessage(operation.forFullTableName().get()));
    }
    return metadata;
  }

  /**
   * Re-reads the record physically (with linearizable consistency). This is used to determine the
   * record's current state when the writer's coordinator state is absent: since a Coordinator state
   * cleanup process can run, an absent state no longer implies the writer never committed, so a
   * previously observed (uncommitted) result may be stale.
   *
   * @param storage the storage to read from
   * @param tableMetadataManager the metadata manager used to resolve the table metadata
   * @param selection the selection that identifies the record (provides namespace/table/metadata)
   * @param observed the previously observed, uncommitted {@link TransactionResult} for the record
   * @return the freshly re-read record, or empty if the record no longer exists
   * @throws ExecutionException if the underlying storage read fails
   */
  static Optional<TransactionResult> rereadRecord(
      DistributedStorage storage,
      TransactionTableMetadataManager tableMetadataManager,
      Selection selection,
      TransactionResult observed)
      throws ExecutionException {
    TransactionTableMetadata transactionTableMetadata =
        getTransactionTableMetadata(tableMetadataManager, selection);
    TableMetadata tableMetadata = transactionTableMetadata.getTableMetadata();
    Key partitionKey = ScalarDbUtils.getPartitionKey(observed, tableMetadata);
    Optional<Key> clusteringKey = ScalarDbUtils.getClusteringKey(observed, tableMetadata);
    Optional<Result> result = storage.get(buildReReadGet(selection, partitionKey, clusteringKey));
    return result.map(TransactionResult::new);
  }

  /**
   * Creates a {@link Get} that reads the record identified by the specified snapshot key. All
   * columns are read (no projections) with linearizable consistency so the before image and the
   * transaction metadata are available.
   *
   * @param key the snapshot key identifying the record
   * @return a {@code Get} for the record
   */
  static Get createGet(Snapshot.Key key) {
    return createGet(
        key.getNamespace(),
        key.getTable(),
        key.getPartitionKey(),
        key.getClusteringKey().orElse(null));
  }

  /**
   * Creates a {@link Get} that reads the record the specified keys identify. All columns are read
   * (no projections) with linearizable consistency so the before image and the transaction metadata
   * are available.
   *
   * @param namespace the namespace of the record
   * @param table the table of the record
   * @param partitionKey the partition key of the record
   * @param clusteringKey the clustering key of the record, or {@code null} if the table has none
   * @return a {@code Get} for the record
   */
  static Get createGet(
      String namespace, String table, Key partitionKey, @Nullable Key clusteringKey) {
    GetBuilder.BuildableGetWithPartitionKey buildableGet =
        Get.newBuilder()
            .namespace(namespace)
            .table(table)
            .partitionKey(partitionKey)
            .consistency(Consistency.LINEARIZABLE);
    if (clusteringKey != null) {
      buildableGet.clusteringKey(clusteringKey);
    }
    return buildableGet.build();
  }

  private static Get buildReReadGet(
      Selection selection, Key partitionKey, Optional<Key> clusteringKey) {
    assert selection.forNamespace().isPresent() && selection.forTable().isPresent();
    return createGet(
        selection.forNamespace().get(),
        selection.forTable().get(),
        partitionKey,
        clusteringKey.orElse(null));
  }

  static Get prepareGetForStorage(Get get, TableMetadata metadata) {
    GetBuilder.BuildableGetOrGetWithIndexFromExisting builder =
        Get.newBuilder(get).clearProjections().consistency(Consistency.LINEARIZABLE);

    if (!get.getConjunctions().isEmpty()) {
      // If there are conjunctions, we need to convert them to include conditions on the before
      // image
      Set<AndConditionSet> converted = convertConjunctions(get.getConjunctions(), metadata, true);
      return builder.clearConditions().whereOr(converted).build();
    }

    return builder.build();
  }

  static Scan prepareScanForStorage(Scan scan, TableMetadata metadata, boolean keepLimit) {
    ScanBuilder.BuildableScanOrScanAllFromExisting builder =
        Scan.newBuilder(scan).clearProjections().consistency(Consistency.LINEARIZABLE);

    if (!keepLimit && scan.getLimit() > 0) {
      // The recovery process and the conjunction processing may exclude some records from the scan
      // result, so the first records from the storage are not necessarily the first surviving
      // ones. Unless the caller keeps the limit for a read whose records it uses only when none of
      // them can be excluded, the scan runs without a limit, and the limit is applied in the app
      // layer after recovery and filtering.
      builder.limit(0);
    }

    if (!scan.getConjunctions().isEmpty()) {
      // If there are conjunctions, we need to convert them to include conditions on the before
      // image

      // If the scan is a cross-partition scan (ScanAll), we don't convert conditions on indexed
      // columns
      boolean convertIndexedColumns = !(scan instanceof ScanAll);

      Set<AndConditionSet> converted =
          convertConjunctions(scan.getConjunctions(), metadata, convertIndexedColumns);
      return builder.clearConditions().whereOr(converted).build();
    }

    return builder.build();
  }

  /**
   * Converts the given conjunctions to include conditions on before images.
   *
   * <p>This is necessary because we might miss prepared records whose before images match the
   * original conditions when reading from storage. For example, suppose we have the following
   * records in storage:
   *
   * <pre>
   *   | partition_key | clustering_key | column | status    | before_column | before_status  |
   *   |---------------|----------------|--------|-----------|---------------|----------------|
   *   | 0             | 0              | 1000   | COMMITTED |               |                |
   *   | 0             | 1              | 200    | PREPARED  | 1000          | COMMITTED      |
   * </pre>
   *
   * If we scan records with the condition "column = 1000" without converting the condition
   * (conjunction), we only get the first record, not the second one, because the condition does not
   * match. However, the second record has not been committed yet, so we should still retrieve it,
   * considering the possibility that the record will be rolled back.
   *
   * <p>To handle such cases, we convert the conjunctions to include conditions on the before image.
   * For example, if the original condition is:
   *
   * <pre>
   *   column = 1000
   * </pre>
   *
   * We convert it to:
   *
   * <pre>
   *   column = 1000 OR before_column = 1000
   * </pre>
   *
   * <p>Here are more examples:
   *
   * <p>Example 1:
   *
   * <pre>
   *   {@code column >= 500 AND column < 1000}
   * </pre>
   *
   * becomes:
   *
   * <pre>
   *   {@code (column >= 500 AND column < 1000) OR (before_column >= 500 AND before_column < 1000)}
   * </pre>
   *
   * <p>Example 2:
   *
   * <pre>
   *   {@code column1 = 500 OR column2 != 1000}
   * </pre>
   *
   * becomes:
   *
   * <pre>
   *   {@code column1 = 500 OR column2 != 1000 OR before_column1 = 500 OR before_column2 != 1000}
   * </pre>
   *
   * This way, we can ensure that prepared records whose before images satisfy the original scan
   * conditions are not missed during the scan.
   *
   * @param conjunctions the conjunctions to convert
   * @param metadata the table metadata of the target table
   * @param convertIndexedColumns whether to convert conditions on indexed columns
   * @return the converted conjunctions
   */
  private static Set<AndConditionSet> convertConjunctions(
      Set<Selection.Conjunction> conjunctions,
      TableMetadata metadata,
      boolean convertIndexedColumns) {
    Set<AndConditionSet> converted = new LinkedHashSet<>(conjunctions.size() * 2);

    // Keep the original conjunctions
    conjunctions.forEach(
        c -> converted.add(ConditionSetBuilder.andConditionSet(c.getConditions()).build()));

    // Add conditions on the before image
    for (Selection.Conjunction conjunction : conjunctions) {
      converted.add(convertConjunctionToBeforeImage(conjunction, metadata, convertIndexedColumns));
    }

    return converted;
  }

  /**
   * Converts a single conjunction to its before-image equivalent. Primary key conditions are kept
   * as-is, while non-primary-key conditions are converted to use before image columns.
   *
   * <p>A before image column is NULL both when the before image has NULL for the column and when
   * the record has no before image, as a committed record and a record being inserted do. So a
   * converted conjunction whose converted conditions are all IS NULL would match every record
   * without a before image, although such a record has no before image to match it. Such a
   * conjunction therefore also requires the record to have a before image, which the record has if
   * and only if {@code before_tx_version} is not NULL: the prepare phase writes {@code
   * before_tx_version} whenever it writes a before image (see {@code PrepareMutationComposer}).
   *
   * @param conjunction the conjunction to convert
   * @param metadata the table metadata of the target table
   * @param convertIndexedColumns whether to convert conditions on indexed columns
   * @return the converted conjunction as an {@link AndConditionSet}
   */
  private static AndConditionSet convertConjunctionToBeforeImage(
      Selection.Conjunction conjunction, TableMetadata metadata, boolean convertIndexedColumns) {
    Set<ConditionalExpression> conditions =
        new LinkedHashSet<>(conjunction.getConditions().size() + 1);
    boolean hasConvertedCondition = false;
    boolean hasConvertedConditionOtherThanIsNull = false;
    for (ConditionalExpression condition : conjunction.getConditions()) {
      String columnName = condition.getColumn().getName();

      if (metadata.getPartitionKeyNames().contains(columnName)
          || metadata.getClusteringKeyNames().contains(columnName)) {
        // If the condition is on the primary key, we don't need to convert it
        conditions.add(condition);
        continue;
      }

      if (!convertIndexedColumns && metadata.getSecondaryIndexNames().contains(columnName)) {
        conditions.add(condition);
        continue;
      }

      // Convert the condition to use the before image column
      ConditionalExpression convertedCondition;
      if (condition instanceof LikeExpression) {
        LikeExpression likeExpression = (LikeExpression) condition;
        convertedCondition =
            ConditionBuilder.buildLikeExpression(
                likeExpression.getColumn().copyWith(Attribute.BEFORE_PREFIX + columnName),
                likeExpression.getOperator(),
                likeExpression.getEscape());
      } else {
        convertedCondition =
            ConditionBuilder.buildConditionalExpression(
                condition.getColumn().copyWith(Attribute.BEFORE_PREFIX + columnName),
                condition.getOperator());
      }

      conditions.add(convertedCondition);
      hasConvertedCondition = true;
      if (condition.getOperator() != ConditionalExpression.Operator.IS_NULL) {
        hasConvertedConditionOtherThanIsNull = true;
      }
    }

    // A conjunction without converted conditions is the same as the original one, so it matches a
    // record without a before image only when the original one does
    if (hasConvertedCondition && !hasConvertedConditionOtherThanIsNull) {
      conditions.add(ConditionBuilder.column(Attribute.BEFORE_VERSION).isNotNullInt());
    }

    return ConditionSetBuilder.andConditionSet(conditions).build();
  }

  /**
   * Returns whether the specified columns match the conjunctions of the specified selection. A
   * selection without conjunctions matches any columns.
   *
   * @param columns the columns to check
   * @param selection the selection whose conjunctions the columns are checked against
   * @return whether the columns match the conjunctions of the selection
   */
  static boolean matchesConjunctions(Map<String, Column<?>> columns, Selection selection) {
    return selection.getConjunctions().isEmpty()
        || ScalarDbUtils.columnsMatchAnyOfConjunctions(columns, selection.getConjunctions());
  }

  /**
   * Converts a Get with index into an equivalent Scan with index (same index key, conjunctions,
   * consistency, and attributes, with no limit).
   *
   * <p>A Get with index requires an exact (single-record) match and fails when the index matches
   * multiple physical rows, which can happen transiently while uncommitted records exist. Reading
   * with the equivalent Scan lets the caller run lazy recovery per matched row and resolve the
   * transient state. This conversion is shared by the transaction read path ({@code
   * CrudHandler#read}) and the Serializable validation path ({@code
   * Snapshot#validateGetWithIndexResult}).
   *
   * @param get the Get with index to convert
   * @return an equivalent Scan with index
   */
  static Scan createScanWithIndexFromGet(Get get) {
    assert get.forNamespace().isPresent() && get.forTable().isPresent();
    return Scan.newBuilder()
        .namespace(get.forNamespace().get())
        .table(get.forTable().get())
        .indexKey(get.getPartitionKey())
        .whereOr(
            get.getConjunctions().stream()
                .map(c -> ConditionSetBuilder.andConditionSet(c.getConditions()).build())
                .collect(Collectors.toCollection(LinkedHashSet::new)))
        .consistency(get.getConsistency())
        .attributes(get.getAttributes())
        .build();
  }

  /**
   * Creates a ScanWithIndex that scans using the before-image index column corresponding to the
   * original selection's index key. This is used to find PREPARED/DELETED records whose committed
   * (before-image) values match the original query.
   *
   * <p>The caller must ensure that the index column is not a primary key column, since primary key
   * columns do not have before-image columns.
   *
   * @param original the original index-based selection (Get or Scan with index)
   * @return a Scan using the before-image index column
   */
  static Scan createBeforeIndexScan(Selection original) {
    assert original.forNamespace().isPresent() && original.forTable().isPresent();

    Column<?> originalColumn = original.getPartitionKey().getColumns().get(0);
    String indexColumnName = originalColumn.getName();
    Key beforeIndexKey =
        Key.newBuilder()
            .add(originalColumn.copyWith(Attribute.BEFORE_PREFIX + indexColumnName))
            .build();

    return Scan.newBuilder()
        .namespace(original.forNamespace().get())
        .table(original.forTable().get())
        .indexKey(beforeIndexKey)
        .consistency(Consistency.LINEARIZABLE)
        .build();
  }

  /**
   * Creates a ScanAll that scans using before-image column conditions corresponding to the original
   * ScanAll's indexed column conditions. This is used to find PREPARED/DELETED records whose
   * committed (before-image) values match the original query's indexed column conditions.
   *
   * <p>The caller must ensure that at least one non-primary-key indexed column condition with a
   * corresponding before-image secondary index exists in the conjunctions.
   *
   * @param original the original ScanAll with indexed column conditions
   * @param metadata the table metadata (transaction table metadata)
   * @return a ScanAll using before-image column conditions
   */
  static Scan createBeforeIndexScanAll(ScanAll original, TableMetadata metadata) {
    assert original.forNamespace().isPresent() && original.forTable().isPresent();

    // Convert conjunctions to before-image equivalents.
    // convertIndexedColumns=true because we want to convert indexed column conditions to
    // before_* equivalents for cross-partition scans
    Set<AndConditionSet> converted = new LinkedHashSet<>(original.getConjunctions().size());
    for (Selection.Conjunction conjunction : original.getConjunctions()) {
      converted.add(convertConjunctionToBeforeImage(conjunction, metadata, true));
    }

    return Scan.newBuilder()
        .namespace(original.forNamespace().get())
        .table(original.forTable().get())
        .all()
        .whereOr(converted)
        .consistency(Consistency.LINEARIZABLE)
        .build();
  }

  /**
   * Checks all tables for missing before-image secondary indexes and logs warnings at startup.
   * Tables that have secondary indexes but lack corresponding before-image indexes should be
   * repaired using {@code repairTable()}.
   *
   * <p>This check is skipped in the following cases:
   *
   * <ul>
   *   <li>SERIALIZABLE isolation: Operations that require before-image index checks will fail with
   *       an error prompting the user to run {@code repairTable()}, so a startup warning is
   *       unnecessary.
   *   <li>Index eventually consistent read is enabled: Before-image indexes are not used, so the
   *       check is not relevant.
   * </ul>
   *
   * <p>In other isolation levels (SNAPSHOT, READ_COMMITTED), index-based operations can silently
   * miss PREPARED/DELETED records without before-image index checks, so the warning is important.
   *
   * @param admin a distributed storage admin
   * @param config a consensus commit config
   */
  static void warnIfBeforeIndexesAreMissing(
      DistributedStorageAdmin admin, ConsensusCommitConfig config) {
    if (config.getIsolation() == Isolation.SERIALIZABLE
        || config.isIndexEventuallyConsistentReadEnabled()) {
      return;
    }

    try {
      List<String> tablesWithMissingIndexes = new ArrayList<>();

      for (String namespace : admin.getNamespaceNames()) {
        for (String table : admin.getNamespaceTableNames(namespace)) {
          TableMetadata metadata = admin.getTableMetadata(namespace, table);
          if (metadata == null || !isTransactionTableMetadata(metadata)) {
            continue;
          }

          Set<String> secondaryIndexNames = metadata.getSecondaryIndexNames();
          Set<String> partitionKeyNames = metadata.getPartitionKeyNames();
          Set<String> clusteringKeyNames = metadata.getClusteringKeyNames();
          for (String indexName : secondaryIndexNames) {
            if (!indexName.startsWith(Attribute.BEFORE_PREFIX)
                && !partitionKeyNames.contains(indexName)
                && !clusteringKeyNames.contains(indexName)
                && !secondaryIndexNames.contains(Attribute.BEFORE_PREFIX + indexName)) {
              tablesWithMissingIndexes.add(ScalarDbUtils.getFullTableName(namespace, table));
              break;
            }
          }
        }
      }

      if (!tablesWithMissingIndexes.isEmpty()) {
        logger.warn(
            "The following tables have secondary indexes but lack before-image indexes: {}. "
                + "Run repairTable() for these tables to create before-image indexes",
            tablesWithMissingIndexes);
      }
    } catch (ExecutionException e) {
      logger.warn("Failed to check for missing before-image indexes", e);
    }
  }
}

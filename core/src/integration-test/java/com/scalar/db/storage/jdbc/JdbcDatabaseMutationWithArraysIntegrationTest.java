package com.scalar.db.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.scalar.db.api.ConditionBuilder;
import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.ConditionalExpression.Operator;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.DistributedStorageAdmin;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.MutationCondition;
import com.scalar.db.api.Put;
import com.scalar.db.api.PutBuilder;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.Scanner;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.storage.NoMutationException;
import com.scalar.db.io.BigIntColumn;
import com.scalar.db.io.BlobColumn;
import com.scalar.db.io.BooleanColumn;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.DateColumn;
import com.scalar.db.io.DoubleColumn;
import com.scalar.db.io.FloatColumn;
import com.scalar.db.io.IntColumn;
import com.scalar.db.io.Key;
import com.scalar.db.io.TextColumn;
import com.scalar.db.io.TimeColumn;
import com.scalar.db.io.TimestampColumn;
import com.scalar.db.io.TimestampTZColumn;
import com.scalar.db.service.StorageFactory;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Tests the conditional updates and deletes of a mutation in the databases that can execute them
 * with a statement that takes arrays. Those with IS NULL or IS NOT NULL conditions are executed
 * with a statement for each record.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class JdbcDatabaseMutationWithArraysIntegrationTest {

  private static final String TEST_NAME = "jdbc_mutation_arrays";
  private static final String NAMESPACE = "int_test_" + TEST_NAME;
  private static final String TABLE = "test_table";
  private static final String PARTITION_KEY = "pk";
  private static final String CLUSTERING_KEY = "ck";
  private static final List<String> VALUE_COLUMNS =
      Arrays.asList(
          "c_boolean",
          "c_int",
          "c_bigint",
          "c_float",
          "c_double",
          "c_text",
          "c_blob",
          "c_date",
          "c_time",
          "c_timestamp",
          "c_timestamptz");
  private static final List<DataType> VALUE_TYPES =
      Arrays.asList(
          DataType.BOOLEAN,
          DataType.INT,
          DataType.BIGINT,
          DataType.FLOAT,
          DataType.DOUBLE,
          DataType.TEXT,
          DataType.BLOB,
          DataType.DATE,
          DataType.TIME,
          DataType.TIMESTAMP,
          DataType.TIMESTAMPTZ);
  private static final int RECORD_COUNT = 1000;

  private DistributedStorageAdmin admin;
  private DistributedStorage storage;
  private JdbcAdminTestUtils jdbcAdminTestUtils;

  @BeforeAll
  void setUpAll() throws ExecutionException {
    Properties properties = JdbcEnv.getProperties(TEST_NAME);
    RdbEngineStrategy rdbEngine =
        RdbEngineFactory.create(new JdbcConfig(new DatabaseConfig(properties)));
    assumeTrue(rdbEngine.supportsUpdateAndDeleteWithArrays());
    StorageFactory factory = StorageFactory.create(properties);
    admin = factory.getStorageAdmin();
    storage = factory.getStorage();
    jdbcAdminTestUtils = new JdbcAdminTestUtils(properties);

    TableMetadata.Builder metadata =
        TableMetadata.newBuilder()
            .addColumn(PARTITION_KEY, DataType.INT)
            .addColumn(CLUSTERING_KEY, DataType.INT)
            .addPartitionKey(PARTITION_KEY)
            .addClusteringKey(CLUSTERING_KEY);
    for (int i = 0; i < VALUE_COLUMNS.size(); i++) {
      metadata.addColumn(VALUE_COLUMNS.get(i), VALUE_TYPES.get(i));
    }
    admin.createNamespace(NAMESPACE, true);
    admin.createTable(NAMESPACE, TABLE, metadata.build(), true);
  }

  @BeforeEach
  void setUp() throws Exception {
    admin.truncateTable(NAMESPACE, TABLE);
  }

  @AfterAll
  void tearDownAll() throws Exception {
    if (admin != null) {
      admin.dropTable(NAMESPACE, TABLE, true);
      admin.dropNamespace(NAMESPACE, true);
      admin.close();
    }
    if (storage != null) {
      storage.close();
    }
    if (jdbcAdminTestUtils != null) {
      jdbcAdminTestUtils.close();
    }
  }

  @Test
  void mutate_ManyPutIfWithEqualityConditionsOnAllTypesGiven_ShouldUpdateAllRecords()
      throws ExecutionException, IOException {
    // Arrange
    insertRecords();
    List<Put> puts =
        IntStream.range(0, RECORD_COUNT)
            .mapToObj(i -> preparePutIf(i, equalityConditions(i)))
            .collect(Collectors.toList());

    // Act
    storage.mutate(puts);

    // Assert
    List<Result> results = scanAll();
    assertThat(results).hasSize(RECORD_COUNT);
    for (int i = 0; i < RECORD_COUNT; i++) {
      assertRecord(results.get(i), i, prepareNewValues(i));
    }
  }

  @Test
  void
      mutate_ManyPutIfWithConditionNotMetForOneRecordGiven_ShouldThrowNoMutationExceptionAndUpdateNone()
          throws ExecutionException, IOException {
    // Arrange
    insertRecords();
    int notMet = RECORD_COUNT / 2;
    List<Mutation> puts =
        IntStream.range(0, RECORD_COUNT)
            .mapToObj(
                i ->
                    preparePutIf(
                        i,
                        Arrays.asList(
                            ConditionBuilder.column("c_int")
                                .isEqualToInt(intValue(i == notMet ? i + 1 : i)))))
            .collect(Collectors.toList());

    // Act Assert
    assertThatThrownBy(() -> storage.mutate(puts)).isInstanceOf(NoMutationException.class);
    assertRecordsUnchanged();
  }

  @Test
  void mutate_ManyPutIfWithNullConditionsGiven_ShouldUpdateRecordsMeetingThem()
      throws ExecutionException, IOException {
    // Arrange
    List<Put> initialPuts =
        IntStream.range(0, RECORD_COUNT)
            .mapToObj(
                i ->
                    Put.newBuilder()
                        .namespace(NAMESPACE)
                        .table(TABLE)
                        .partitionKey(Key.ofInt(PARTITION_KEY, i % 10))
                        .clusteringKey(Key.ofInt(CLUSTERING_KEY, i))
                        .intValue("c_int", intValue(i))
                        .textValue("c_text", null)
                        .build())
            .collect(Collectors.toList());
    storage.mutate(initialPuts);
    List<Put> puts =
        IntStream.range(0, RECORD_COUNT)
            .mapToObj(
                i ->
                    Put.newBuilder()
                        .namespace(NAMESPACE)
                        .table(TABLE)
                        .partitionKey(Key.ofInt(PARTITION_KEY, i % 10))
                        .clusteringKey(Key.ofInt(CLUSTERING_KEY, i))
                        .textValue("c_text", "updated" + i)
                        .condition(
                            ConditionBuilder.putIf(ConditionBuilder.column("c_text").isNullText())
                                .and(ConditionBuilder.column("c_int").isNotNullInt())
                                .build())
                        .build())
            .collect(Collectors.toList());

    // Act
    storage.mutate(puts);

    // Assert
    List<Result> results = scanAll();
    assertThat(results).hasSize(RECORD_COUNT);
    for (int i = 0; i < RECORD_COUNT; i++) {
      assertThat(results.get(i).getInt(CLUSTERING_KEY)).isEqualTo(i);
      assertThat(results.get(i).getText("c_text")).isEqualTo("updated" + i);
      assertThat(results.get(i).getInt("c_int")).isEqualTo(intValue(i));
    }
  }

  @Test
  void mutate_ManyPutIfExistsWithoutValuesGiven_ShouldLeaveRecordsUnchanged()
      throws ExecutionException, IOException {
    // Arrange
    insertRecords();
    List<Put> puts =
        IntStream.range(0, RECORD_COUNT)
            .mapToObj(this::preparePutIfExistsWithoutValues)
            .collect(Collectors.toList());

    // Act
    storage.mutate(puts);

    // Assert
    assertRecordsUnchanged();
  }

  @Test
  void mutate_ManyPutIfExistsWithoutValuesForMissingRecordGiven_ShouldThrowNoMutationException()
      throws ExecutionException, IOException {
    // Arrange
    insertRecords();
    List<Mutation> puts =
        IntStream.rangeClosed(0, RECORD_COUNT)
            .mapToObj(this::preparePutIfExistsWithoutValues)
            .collect(Collectors.toList());

    // Act Assert
    assertThatThrownBy(() -> storage.mutate(puts)).isInstanceOf(NoMutationException.class);
    assertRecordsUnchanged();
  }

  @Test
  void mutate_ManyDeleteIfWithComparisonsGiven_ShouldDeleteTheirRecords()
      throws ExecutionException, IOException {
    // Arrange
    insertRecords();
    List<Delete> deletes =
        IntStream.range(0, RECORD_COUNT)
            .filter(i -> i % 2 == 0)
            .mapToObj(i -> prepareDeleteIf(i, comparisonConditions(i)))
            .collect(Collectors.toList());

    // Act
    storage.mutate(deletes);

    // Assert
    List<Result> results = scanAll();
    assertThat(results).hasSize(RECORD_COUNT / 2);
    for (int i = 0; i < RECORD_COUNT / 2; i++) {
      assertRecord(results.get(i), i * 2 + 1, prepareValues(i * 2 + 1));
    }
  }

  @Test
  void
      mutate_ManyDeleteIfWithConditionNotMetForOneRecordGiven_ShouldThrowNoMutationExceptionAndDeleteNone()
          throws ExecutionException, IOException {
    // Arrange
    insertRecords();
    int notMet = RECORD_COUNT / 2;
    List<Mutation> deletes =
        IntStream.range(0, RECORD_COUNT)
            .mapToObj(i -> prepareDeleteIf(i, comparisonConditions(i == notMet ? i + 1 : i)))
            .collect(Collectors.toList());

    // Act Assert
    assertThatThrownBy(() -> storage.mutate(deletes)).isInstanceOf(NoMutationException.class);
    assertRecordsUnchanged();
  }

  @Test
  void mutate_ManyDeleteIfExistsGiven_ShouldDeleteAllRecords()
      throws ExecutionException, IOException {
    // Arrange
    insertRecords();
    List<Delete> deletes =
        IntStream.range(0, RECORD_COUNT)
            .mapToObj(
                i ->
                    Delete.newBuilder()
                        .namespace(NAMESPACE)
                        .table(TABLE)
                        .partitionKey(Key.ofInt(PARTITION_KEY, i % 10))
                        .clusteringKey(Key.ofInt(CLUSTERING_KEY, i))
                        .condition(ConditionBuilder.deleteIfExists())
                        .build())
            .collect(Collectors.toList());

    // Act
    storage.mutate(deletes);

    // Assert
    assertThat(scanAll()).isEmpty();
  }

  // Each mutation updates the records with one statement, which must lock them in key order. The
  // records are inserted in another order, so that a mutation that locks them in the order in which
  // the table stores them causes a deadlock with one that locks them in key order
  @Test
  void mutate_ManyPutIfExistsForSameRecordsGivenConcurrently_ShouldNotCauseDeadlock()
      throws Exception {
    // Arrange
    List<Integer> ids = prepareShuffledIds();
    for (int id : ids) {
      storage.put(prepareIntPut(id, 0, null));
    }
    analyzeTable();

    // Act Assert
    updateConcurrently(ids, ConditionBuilder.putIfExists());
  }

  // The statistics are collected before the indexed column of the records becomes null, so that
  // PostgreSQL estimates that few records meet the condition, for which it prefers to read the
  // table through the index. The index has the records in the order in which the table stores them
  @Test
  void mutate_ManyPutIfWithIsNullOnIndexedColumnGivenConcurrently_ShouldNotCauseDeadlock()
      throws Exception {
    // Arrange
    List<Integer> ids = prepareShuffledIds();
    admin.createIndex(NAMESPACE, TABLE, "c_bigint", true);
    try {
      for (int id : ids) {
        storage.put(prepareBigIntPut(id, 1L));
      }
      analyzeTable();
      for (int id : ids) {
        storage.put(prepareBigIntPut(id, null));
      }

      // Act Assert
      updateConcurrently(
          ids, ConditionBuilder.putIf(ConditionBuilder.column("c_bigint").isNullBigInt()).build());
    } finally {
      admin.dropIndex(NAMESPACE, TABLE, "c_bigint", true);
    }
  }

  private List<Integer> prepareShuffledIds() {
    List<Integer> ids = IntStream.range(0, 20).boxed().collect(Collectors.toList());
    Collections.shuffle(ids, new Random(1));
    return ids;
  }

  private void analyzeTable() throws Exception {
    jdbcAdminTestUtils.executeSql("ANALYZE \"" + NAMESPACE + "\".\"" + TABLE + "\"");
  }

  /** Updates random subsets of the records with many threads, and asserts that no update fails. */
  private void updateConcurrently(List<Integer> ids, MutationCondition condition) {
    int threadCount = 16;
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    List<Future<?>> futures = new ArrayList<>();
    try {
      for (int i = 0; i < threadCount; i++) {
        Random random = new Random(i);
        futures.add(
            executor.submit(
                () -> {
                  for (int j = 0; j < 100; j++) {
                    List<Integer> targets = new ArrayList<>(ids);
                    Collections.shuffle(targets, random);
                    List<Put> puts = new ArrayList<>();
                    for (int id : targets.subList(0, 2 + random.nextInt(9))) {
                      puts.add(prepareIntPut(id, j, condition));
                    }
                    storage.mutate(puts);
                  }
                  return null;
                }));
      }

      for (Future<?> future : futures) {
        assertThatCode(future::get).doesNotThrowAnyException();
      }
    } finally {
      executor.shutdownNow();
    }
  }

  private Put prepareBigIntPut(int i, @Nullable Long value) {
    return Put.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofInt(PARTITION_KEY, i % 10))
        .clusteringKey(Key.ofInt(CLUSTERING_KEY, i))
        .bigIntValue("c_bigint", value)
        .build();
  }

  private Put prepareIntPut(int i, int value, @Nullable MutationCondition condition) {
    PutBuilder.Buildable builder =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofInt(PARTITION_KEY, i % 10))
            .clusteringKey(Key.ofInt(CLUSTERING_KEY, i))
            .intValue("c_int", value);
    if (condition != null) {
      builder.condition(condition);
    }
    return builder.build();
  }

  /** Inserts the records with the values of {@link #prepareValues}. */
  private void insertRecords() throws ExecutionException {
    List<Put> puts = new ArrayList<>();
    for (int i = 0; i < RECORD_COUNT; i++) {
      PutBuilder.Buildable builder =
          Put.newBuilder()
              .namespace(NAMESPACE)
              .table(TABLE)
              .partitionKey(Key.ofInt(PARTITION_KEY, i % 10))
              .clusteringKey(Key.ofInt(CLUSTERING_KEY, i));
      prepareValues(i).forEach(builder::value);
      puts.add(builder.build());
    }
    storage.mutate(puts);
  }

  private Put preparePutIf(int i, List<ConditionalExpression> conditions) {
    PutBuilder.Buildable builder =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofInt(PARTITION_KEY, i % 10))
            .clusteringKey(Key.ofInt(CLUSTERING_KEY, i))
            .condition(ConditionBuilder.putIf(conditions));
    prepareNewValues(i).forEach(builder::value);
    return builder.build();
  }

  private Put preparePutIfExistsWithoutValues(int i) {
    return Put.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofInt(PARTITION_KEY, i % 10))
        .clusteringKey(Key.ofInt(CLUSTERING_KEY, i))
        .condition(ConditionBuilder.putIfExists())
        .build();
  }

  private Delete prepareDeleteIf(int i, List<ConditionalExpression> conditions) {
    return Delete.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofInt(PARTITION_KEY, i % 10))
        .clusteringKey(Key.ofInt(CLUSTERING_KEY, i))
        .condition(ConditionBuilder.deleteIf(conditions))
        .build();
  }

  /** Returns the conditions that each value of the i-th record equals its initial value. */
  private List<ConditionalExpression> equalityConditions(int i) {
    List<ConditionalExpression> conditions = new ArrayList<>();
    for (Column<?> column : prepareValues(i)) {
      conditions.add(ConditionBuilder.buildConditionalExpression(column, Operator.EQ));
    }
    return conditions;
  }

  /**
   * Returns conditions with each comparison operator that the initial values of the i-th record
   * meet.
   */
  private List<ConditionalExpression> comparisonConditions(int i) {
    return Arrays.asList(
        ConditionBuilder.column("c_int").isGreaterThanOrEqualToInt(intValue(i)),
        ConditionBuilder.column("c_bigint").isLessThanOrEqualToBigInt(i * 1_000_000_007L),
        ConditionBuilder.column("c_double").isGreaterThanDouble(i + 0.25 - 1),
        ConditionBuilder.column("c_date").isLessThanDate(LocalDate.of(2000, 1, 1).plusDays(i + 1)),
        ConditionBuilder.column("c_text").isNotEqualToText("text" + (i + 1)),
        ConditionBuilder.column("c_blob").isEqualToBlob(new byte[] {(byte) i, 0, (byte) (i >> 8)}));
  }

  /** Returns the initial values of the i-th record, none of which are null. */
  private List<Column<?>> prepareValues(int i) {
    List<Column<?>> values = new ArrayList<>();
    for (int j = 0; j < VALUE_COLUMNS.size(); j++) {
      values.add(column(VALUE_COLUMNS.get(j), VALUE_TYPES.get(j), i));
    }
    return values;
  }

  /** Returns the values that a put sets to the i-th record, some of which are null. */
  private List<Column<?>> prepareNewValues(int i) {
    List<Column<?>> values = new ArrayList<>();
    for (int j = 0; j < VALUE_COLUMNS.size(); j++) {
      String name = VALUE_COLUMNS.get(j);
      DataType dataType = VALUE_TYPES.get(j);
      values.add(
          (i + j) % 5 == 0 ? nullColumn(name, dataType) : column(name, dataType, i + RECORD_COUNT));
    }
    return values;
  }

  private static int intValue(int i) {
    return i * 7 - 1000;
  }

  private static Column<?> column(String name, DataType dataType, int i) {
    switch (dataType) {
      case BOOLEAN:
        return BooleanColumn.of(name, i % 2 == 0);
      case INT:
        return IntColumn.of(name, intValue(i));
      case BIGINT:
        return BigIntColumn.of(name, i * 1_000_000_007L);
      case FLOAT:
        return FloatColumn.of(name, i + 0.5f);
      case DOUBLE:
        return DoubleColumn.of(name, i + 0.25);
      case TEXT:
        // Characters that an array literal or a statement quotes or escapes
        return TextColumn.of(name, i % 3 == 0 ? "a,b \"{NULL}\" \\ '" + i : "text" + i);
      case BLOB:
        return BlobColumn.of(name, new byte[] {(byte) i, 0, (byte) (i >> 8)});
      case DATE:
        return DateColumn.of(name, LocalDate.of(2000, 1, 1).plusDays(i));
      case TIME:
        return TimeColumn.of(name, LocalTime.of(0, 0).plusSeconds(i * 13L).plusNanos(123_000_000));
      case TIMESTAMP:
        return TimestampColumn.of(
            name, LocalDateTime.of(2020, 1, 1, 0, 0).plusSeconds(i * 101L).plusNanos(456_000_000));
      case TIMESTAMPTZ:
        return TimestampTZColumn.of(
            name, Instant.parse("2020-01-01T00:00:00Z").plusSeconds(i * 103L).plusMillis(789));
      default:
        throw new AssertionError();
    }
  }

  private static Column<?> nullColumn(String name, DataType dataType) {
    switch (dataType) {
      case BOOLEAN:
        return BooleanColumn.ofNull(name);
      case INT:
        return IntColumn.ofNull(name);
      case BIGINT:
        return BigIntColumn.ofNull(name);
      case FLOAT:
        return FloatColumn.ofNull(name);
      case DOUBLE:
        return DoubleColumn.ofNull(name);
      case TEXT:
        return TextColumn.ofNull(name);
      case BLOB:
        return BlobColumn.ofNull(name);
      case DATE:
        return DateColumn.ofNull(name);
      case TIME:
        return TimeColumn.ofNull(name);
      case TIMESTAMP:
        return TimestampColumn.ofNull(name);
      case TIMESTAMPTZ:
        return TimestampTZColumn.ofNull(name);
      default:
        throw new AssertionError();
    }
  }

  private void assertRecordsUnchanged() throws ExecutionException, IOException {
    List<Result> results = scanAll();
    assertThat(results).hasSize(RECORD_COUNT);
    for (int i = 0; i < RECORD_COUNT; i++) {
      assertRecord(results.get(i), i, prepareValues(i));
    }
  }

  private static void assertRecord(Result result, int i, List<Column<?>> expectedValues) {
    assertThat(result.getInt(CLUSTERING_KEY)).isEqualTo(i);
    for (Column<?> expected : expectedValues) {
      assertThat(result.getColumns().get(expected.getName())).isEqualTo(expected);
    }
  }

  private List<Result> scanAll() throws ExecutionException, IOException {
    try (Scanner scanner =
        storage.scan(Scan.newBuilder().namespace(NAMESPACE).table(TABLE).all().build())) {
      List<Result> results = scanner.all();
      results.sort(Comparator.comparingInt(r -> r.getInt(CLUSTERING_KEY)));
      return results;
    }
  }
}

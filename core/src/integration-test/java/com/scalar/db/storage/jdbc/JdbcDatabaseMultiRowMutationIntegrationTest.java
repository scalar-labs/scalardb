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
import java.util.function.BiFunction;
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
 * with statements that update or delete multiple records at once. Those with IS NULL or IS NOT NULL
 * conditions are executed with a statement for each record.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class JdbcDatabaseMultiRowMutationIntegrationTest {

  private static final String TEST_NAME = "jdbc_multi_row_mutation";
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
  // A table that has the name of the alias that the statements give the values of the records by
  // default, and the names of the columns of those values
  private static final String TABLE_NAMED_T2 = "t2";
  private static final int RECORD_COUNT_OF_TABLE_NAMED_T2 = 100;

  private RdbEngineStrategy rdbEngine;
  private DistributedStorageAdmin admin;
  private DistributedStorage storage;
  private JdbcAdminTestUtils jdbcAdminTestUtils;

  @BeforeAll
  void setUpAll() throws ExecutionException {
    Properties properties = JdbcEnv.getProperties(TEST_NAME);
    rdbEngine = RdbEngineFactory.create(new JdbcConfig(new DatabaseConfig(properties)));
    assumeTrue(
        rdbEngine.supportsUpdateAndDeleteWithArrays()
            || rdbEngine.getMaxRowsOfMultiRowUpdateAndDelete(1) > 1);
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
    admin.createTable(
        NAMESPACE,
        TABLE_NAMED_T2,
        TableMetadata.newBuilder()
            .addColumn("p1", DataType.TEXT)
            .addColumn("p2", DataType.INT)
            .addColumn("p3", DataType.INT)
            .addPartitionKey("p1")
            .addClusteringKey("p2")
            .build(),
        true);
  }

  @BeforeEach
  void setUp() throws Exception {
    admin.truncateTable(NAMESPACE, TABLE);
    admin.truncateTable(NAMESPACE, TABLE_NAMED_T2);
  }

  @AfterAll
  void tearDownAll() throws Exception {
    if (admin != null) {
      admin.dropTable(NAMESPACE, TABLE, true);
      admin.dropTable(NAMESPACE, TABLE_NAMED_T2, true);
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
    // MySQL and MariaDB update the records with two statements because of the number of parameters,
    // so the first one has updated its records when the second one, with the last record, fails
    int notMet = RECORD_COUNT - 1;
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

  // Each mutation updates one of the first two records with its own statement, and then the last
  // two records with one statement. A statement that scans the table, which a database prefers for
  // a small one, also locks the first two records, and causes a deadlock with a mutation that has
  // locked the other one of them
  @Test
  void mutate_ManyPutIfExistsForSmallTableGivenConcurrently_ShouldNotCauseDeadlock()
      throws Exception {
    // Arrange
    for (int i = 0; i < 4; i++) {
      storage.put(prepareIntPut(i, 0, null));
    }
    analyzeTable();

    // Act Assert
    executeConcurrently(
        (random, i) ->
            Arrays.asList(
                preparePutIfExistsWithoutValues(random.nextInt(2)),
                prepareIntPut(2, i, ConditionBuilder.putIfExists()),
                prepareIntPut(3, i, ConditionBuilder.putIfExists())));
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

  @Test
  void mutate_ManyPutIfAndDeleteIfForTableNamedT2Given_ShouldUpdateAndDeleteTheirRecords()
      throws ExecutionException, IOException {
    // Arrange
    List<Put> initialPuts =
        IntStream.range(0, RECORD_COUNT_OF_TABLE_NAMED_T2)
            .mapToObj(
                i ->
                    Put.newBuilder()
                        .namespace(NAMESPACE)
                        .table(TABLE_NAMED_T2)
                        .partitionKey(Key.ofText("p1", "a"))
                        .clusteringKey(Key.ofInt("p2", i))
                        .intValue("p3", i)
                        .build())
            .collect(Collectors.toList());
    storage.mutate(initialPuts);
    List<Put> puts = new ArrayList<>();
    List<Delete> deletes = new ArrayList<>();
    for (int i = 0; i < RECORD_COUNT_OF_TABLE_NAMED_T2; i++) {
      if (i % 2 == 0) {
        puts.add(
            Put.newBuilder()
                .namespace(NAMESPACE)
                .table(TABLE_NAMED_T2)
                .partitionKey(Key.ofText("p1", "a"))
                .clusteringKey(Key.ofInt("p2", i))
                .intValue("p3", i + RECORD_COUNT_OF_TABLE_NAMED_T2)
                .condition(
                    ConditionBuilder.putIf(ConditionBuilder.column("p3").isEqualToInt(i)).build())
                .build());
      } else {
        deletes.add(
            Delete.newBuilder()
                .namespace(NAMESPACE)
                .table(TABLE_NAMED_T2)
                .partitionKey(Key.ofText("p1", "a"))
                .clusteringKey(Key.ofInt("p2", i))
                .condition(
                    ConditionBuilder.deleteIf(ConditionBuilder.column("p3").isEqualToInt(i))
                        .build())
                .build());
      }
    }

    // Act
    // Only consecutive records with the same SQL are updated or deleted with one statement, so the
    // puts and the deletes, whose records alternate, are executed separately
    storage.mutate(puts);
    storage.mutate(deletes);

    // Assert
    List<Result> results;
    try (Scanner scanner =
        storage.scan(
            Scan.newBuilder()
                .namespace(NAMESPACE)
                .table(TABLE_NAMED_T2)
                .partitionKey(Key.ofText("p1", "a"))
                .build())) {
      results = scanner.all();
    }
    assertThat(results).hasSize(RECORD_COUNT_OF_TABLE_NAMED_T2 / 2);
    for (int i = 0; i < RECORD_COUNT_OF_TABLE_NAMED_T2 / 2; i++) {
      assertThat(results.get(i).getInt("p2")).isEqualTo(i * 2);
      assertThat(results.get(i).getInt("p3")).isEqualTo(i * 2 + RECORD_COUNT_OF_TABLE_NAMED_T2);
    }
  }

  // With this option, MariaDB Connector/J has the server prepare the statements, which then has to
  // determine the types of the parameters without their values
  @Test
  void mutate_ManyPutIfExistsWithServerPreparedStatementsGiven_ShouldUpdateRecordsWithSameValues()
      throws ExecutionException, IOException {
    assumeTrue(JdbcTestUtils.isMysql(rdbEngine));

    // Arrange
    int recordCount = 3;
    List<List<Column<?>>> values = new ArrayList<>();
    for (int i = 0; i < recordCount; i++) {
      storage.put(prepareIntPut(i, 0, null));
      List<Column<?>> valuesOfRecord = new ArrayList<>();
      for (int j = 0; j < VALUE_COLUMNS.size(); j++) {
        String name = VALUE_COLUMNS.get(j);
        DataType dataType = VALUE_TYPES.get(j);
        if (i == 1) {
          valuesOfRecord.add(nullColumn(name, dataType));
        } else if (i == 2 && dataType == DataType.TEXT) {
          valuesOfRecord.add(TextColumn.of(name, String.join("", Collections.nCopies(70000, "a"))));
        } else if (i == 2 && dataType == DataType.BLOB) {
          valuesOfRecord.add(BlobColumn.of(name, new byte[70000]));
        } else {
          valuesOfRecord.add(column(name, dataType, i));
        }
      }
      values.add(valuesOfRecord);
    }
    List<Put> puts = new ArrayList<>();
    for (int i = 0; i < recordCount; i++) {
      PutBuilder.Buildable builder =
          Put.newBuilder()
              .namespace(NAMESPACE)
              .table(TABLE)
              .partitionKey(Key.ofInt(PARTITION_KEY, i % 10))
              .clusteringKey(Key.ofInt(CLUSTERING_KEY, i))
              .condition(ConditionBuilder.putIfExists());
      values.get(i).forEach(builder::value);
      puts.add(builder.build());
    }
    Properties properties = JdbcEnv.getProperties(TEST_NAME);
    String jdbcUrl = properties.getProperty(DatabaseConfig.CONTACT_POINTS);
    properties.setProperty(
        DatabaseConfig.CONTACT_POINTS,
        jdbcUrl + (jdbcUrl.contains("?") ? "&" : "?") + "useServerPrepStmts=true");

    // Act
    try (DistributedStorage storageWithServerPreparedStatements =
        StorageFactory.create(properties).getStorage()) {
      storageWithServerPreparedStatements.mutate(puts);
    }

    // Assert
    List<Result> results = scanAll();
    assertThat(results).hasSize(recordCount);
    for (int i = 0; i < recordCount; i++) {
      assertRecord(results.get(i), i, values.get(i));
    }
  }

  // MySQL and MariaDB convert a constant to the character set of the column that it is compared
  // with, but not always a value in a subquery
  @Test
  void mutate_ManyPutIfForImportedTableWithLatin1ColumnsGiven_ShouldUpdateTheirRecords()
      throws Exception {
    assumeTrue(JdbcTestUtils.isMysql(rdbEngine));

    // Arrange
    String table = "latin1_table";
    List<String> keys = Arrays.asList("Anna", "Bob", "Zo\u00e9", "Ren\u00e9");
    jdbcAdminTestUtils.executeSql(
        "CREATE TABLE "
            + rdbEngine.encloseFullTableName(NAMESPACE, table)
            + " (k VARCHAR(50) PRIMARY KEY, c VARCHAR(50), v INT) CHARACTER SET latin1");
    admin.importTable(NAMESPACE, table, Collections.emptyMap());
    try {
      List<Put> initialPuts = new ArrayList<>();
      List<Put> puts = new ArrayList<>();
      for (String key : keys) {
        PutBuilder.Buildable builder =
            Put.newBuilder()
                .namespace(NAMESPACE)
                .table(table)
                .partitionKey(Key.ofText("k", key))
                .textValue("c", key);
        initialPuts.add(builder.intValue("v", 0).build());
        puts.add(
            builder
                .intValue("v", 1)
                .condition(
                    ConditionBuilder.putIf(ConditionBuilder.column("c").isEqualToText(key)).build())
                .build());
      }
      storage.mutate(initialPuts);

      // Act
      // MariaDB updates the records with a statement for each record if a value has non-ASCII
      // characters, so the records whose values have only ASCII characters are updated separately
      storage.mutate(puts.subList(0, 2));
      storage.mutate(puts.subList(2, 4));

      // Assert
      try (Scanner scanner =
          storage.scan(Scan.newBuilder().namespace(NAMESPACE).table(table).all().build())) {
        List<Result> results = scanner.all();
        assertThat(results)
            .extracting(r -> r.getText("k"))
            .containsExactlyInAnyOrderElementsOf(keys);
        assertThat(results).extracting(r -> r.getInt("v")).containsOnly(1);
      }
    } finally {
      admin.dropTable(NAMESPACE, table, true);
    }
  }

  private List<Integer> prepareShuffledIds() {
    List<Integer> ids = IntStream.range(0, 20).boxed().collect(Collectors.toList());
    Collections.shuffle(ids, new Random(1));
    return ids;
  }

  private void analyzeTable() throws Exception {
    String table = rdbEngine.encloseFullTableName(NAMESPACE, TABLE);
    jdbcAdminTestUtils.executeSql(
        (JdbcTestUtils.isMysql(rdbEngine) ? "ANALYZE TABLE " : "ANALYZE ") + table);
  }

  /** Updates random subsets of the records with many threads, and asserts that no update fails. */
  private void updateConcurrently(List<Integer> ids, MutationCondition condition) {
    executeConcurrently(
        (random, i) -> {
          List<Integer> targets = new ArrayList<>(ids);
          Collections.shuffle(targets, random);
          List<Put> puts = new ArrayList<>();
          for (int id : targets.subList(0, 2 + random.nextInt(9))) {
            puts.add(prepareIntPut(id, i, condition));
          }
          return puts;
        });
  }

  /**
   * Executes mutations with many threads, and asserts that none of them fails. The function returns
   * the puts of a mutation for a random generator and the index of the mutation in its thread.
   */
  private void executeConcurrently(BiFunction<Random, Integer, List<Put>> putsFunction) {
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
                    storage.mutate(putsFunction.apply(random, j));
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

  /**
   * Returns the conditions that each value of the i-th record equals its initial value, except for
   * the values with which the database would update the records with a statement for each record.
   */
  private List<ConditionalExpression> equalityConditions(int i) {
    List<ConditionalExpression> conditions = new ArrayList<>();
    for (Column<?> column : prepareValues(i)) {
      if (rdbEngine.supportsComparisonWithValueInSubquery(column)) {
        conditions.add(ConditionBuilder.buildConditionalExpression(column, Operator.EQ));
      }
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
        ConditionBuilder.column("c_timestamp")
            .isGreaterThanTimestamp(LocalDateTime.of(2020, 1, 1, 0, 0).plusSeconds(i * 101L)),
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

package com.scalar.db.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.scalar.db.api.ConditionBuilder;
import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.DistributedStorageAdmin;
import com.scalar.db.api.Mutation;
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
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIf;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class JdbcDatabaseMultiRowInsertIntegrationTest {

  private static final String TEST_NAME = "jdbc_multi_row_insert";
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

  // More records than an INSERT statement with multiple rows of values can have for a record with
  // 13 values, except in PostgreSQL and YugabyteDB, which insert all of them with arrays
  private static final int RECORD_COUNT = 2600;

  private RdbEngineStrategy rdbEngine;
  private DistributedStorageAdmin admin;
  private DistributedStorage storage;
  private JdbcAdminTestUtils jdbcAdminTestUtils;

  @BeforeAll
  void setUpAll() throws ExecutionException {
    Properties properties = JdbcEnv.getProperties(TEST_NAME);
    rdbEngine = RdbEngineFactory.create(new JdbcConfig(new DatabaseConfig(properties)));
    StorageFactory factory = StorageFactory.create(properties);
    admin = factory.getStorageAdmin();
    storage = factory.getStorage();
    if (JdbcEnv.isYugabyte()) {
      jdbcAdminTestUtils = new JdbcAdminTestUtils(properties);
    }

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
    // Use DML DELETE for YugabyteDB: TRUNCATE is DDL that conflicts with table locking
    if (JdbcEnv.isYugabyte()) {
      jdbcAdminTestUtils.deleteAllRowsWithSql(NAMESPACE, TABLE);
    } else {
      admin.truncateTable(NAMESPACE, TABLE);
    }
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
  void mutate_ManyPutIfNotExistsGiven_ShouldInsertAllRecords()
      throws ExecutionException, IOException {
    // Arrange
    List<Put> puts =
        IntStream.range(0, RECORD_COUNT).mapToObj(this::preparePut).collect(Collectors.toList());

    // Act
    storage.mutate(puts);

    // Assert
    List<Result> results = scanAll();
    assertThat(results).hasSize(RECORD_COUNT);
    for (int i = 0; i < RECORD_COUNT; i++) {
      Result result = results.get(i);
      assertThat(result.getInt(CLUSTERING_KEY)).isEqualTo(i);
      for (Column<?> expected : prepareValues(i)) {
        assertThat(result.getColumns().get(expected.getName())).isEqualTo(expected);
      }
    }
  }

  @Test
  void
      mutate_ManyPutIfNotExistsWithExistingRecordGiven_ShouldThrowNoMutationExceptionAndInsertNone()
          throws ExecutionException, IOException {
    // Arrange
    int existing = RECORD_COUNT - 10;
    storage.put(preparePut(existing));
    List<Mutation> puts =
        IntStream.range(0, RECORD_COUNT).mapToObj(this::preparePut).collect(Collectors.toList());

    // Act Assert
    assertThatThrownBy(() -> storage.mutate(puts)).isInstanceOf(NoMutationException.class);
    List<Result> results = scanAll();
    assertThat(results).hasSize(1);
    assertThat(results.get(0).getInt(CLUSTERING_KEY)).isEqualTo(existing);
  }

  @Test
  @EnabledIf("isMysql")
  void mutate_PutIfNotExistsWithLongTextsGiven_ShouldInsertAllRecords()
      throws ExecutionException, IOException {
    // Arrange
    // Each text takes 1.2 MB in UTF-8, so the texts take 18 MB in total, which is larger than
    // max_allowed_packet of MySQL 5.7 and MariaDB by default
    char[] chars = new char[400_000];
    Arrays.fill(chars, '\u3042');
    String text = new String(chars);
    List<Put> puts =
        IntStream.range(0, 15)
            .mapToObj(
                i ->
                    Put.newBuilder()
                        .namespace(NAMESPACE)
                        .table(TABLE)
                        .partitionKey(Key.ofInt(PARTITION_KEY, 0))
                        .clusteringKey(Key.ofInt(CLUSTERING_KEY, i))
                        .textValue("c_text", text + i)
                        .condition(ConditionBuilder.putIfNotExists())
                        .build())
            .collect(Collectors.toList());

    // Act
    storage.mutate(puts);

    // Assert
    List<Result> results = scanAll();
    assertThat(results).hasSize(15);
    for (int i = 0; i < 15; i++) {
      assertThat(results.get(i).getText("c_text")).isEqualTo(text + i);
    }
  }

  @SuppressWarnings("unused")
  private boolean isMysql() {
    return JdbcTestUtils.isMysql(rdbEngine);
  }

  private Put preparePut(int i) {
    PutBuilder.Buildable builder =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofInt(PARTITION_KEY, i % 10))
            .clusteringKey(Key.ofInt(CLUSTERING_KEY, i))
            .condition(ConditionBuilder.putIfNotExists());
    prepareValues(i).forEach(builder::value);
    return builder.build();
  }

  /** Returns the values of the i-th record, some of which are null. */
  private List<Column<?>> prepareValues(int i) {
    List<Column<?>> values = new ArrayList<>();
    for (int j = 0; j < VALUE_COLUMNS.size(); j++) {
      String name = VALUE_COLUMNS.get(j);
      values.add((i + j) % 5 == 0 ? nullColumn(name, VALUE_TYPES.get(j)) : column(name, j, i));
    }
    return values;
  }

  private Column<?> column(String name, int j, int i) {
    switch (VALUE_TYPES.get(j)) {
      case BOOLEAN:
        return BooleanColumn.of(name, i % 2 == 0);
      case INT:
        return IntColumn.of(name, i * 7 - 1000);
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

  private List<Result> scanAll() throws ExecutionException, IOException {
    try (Scanner scanner =
        storage.scan(Scan.newBuilder().namespace(NAMESPACE).table(TABLE).all().build())) {
      List<Result> results = scanner.all();
      results.sort(Comparator.comparingInt(r -> r.getInt(CLUSTERING_KEY)));
      return results;
    }
  }
}

package com.scalar.db.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.DistributedStorageAdmin;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.ScanBuilder;
import com.scalar.db.api.Scanner;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.io.DataType;
import com.scalar.db.io.Key;
import com.scalar.db.service.StorageFactory;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Tests the scans whose records are about as many as the scan fetch size. With PostgreSQL,
 * YugabyteDB, and AlloyDB, such a scan is first read in autocommit, and it is read again in a
 * transaction when it has more records than the fetch size.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class JdbcDatabaseScanFetchSizeIntegrationTest {

  private static final String TEST_NAME = "jdbc_scan_fetch_size";
  private static final String NAMESPACE = "int_test_" + TEST_NAME;
  private static final String TABLE = "test_table";
  private static final String PARTITION_KEY = "pk";
  private static final String CLUSTERING_KEY = "ck";
  private static final String INDEX_COLUMN = "c_index";
  private static final int SCAN_FETCH_SIZE = 3;
  // Partition i has i records, and so do the records whose indexed value is i, so that some scans
  // have fewer records than the scan fetch size, some as many, and some more
  private static final int PARTITION_COUNT = SCAN_FETCH_SIZE * 2 + 2;

  private DistributedStorageAdmin admin;
  private DistributedStorage storage;

  @BeforeAll
  void setUpAll() throws ExecutionException {
    Properties properties = JdbcEnv.getProperties(TEST_NAME);
    properties.setProperty(DatabaseConfig.SCAN_FETCH_SIZE, String.valueOf(SCAN_FETCH_SIZE));
    StorageFactory factory = StorageFactory.create(properties);
    admin = factory.getStorageAdmin();
    storage = factory.getStorage();

    admin.createNamespace(NAMESPACE, true);
    admin.createTable(
        NAMESPACE,
        TABLE,
        TableMetadata.newBuilder()
            .addColumn(PARTITION_KEY, DataType.INT)
            .addColumn(CLUSTERING_KEY, DataType.INT)
            .addColumn(INDEX_COLUMN, DataType.INT)
            .addPartitionKey(PARTITION_KEY)
            .addClusteringKey(CLUSTERING_KEY)
            .addSecondaryIndex(INDEX_COLUMN)
            .build(),
        true);
    admin.truncateTable(NAMESPACE, TABLE);
    for (int i = 0; i < PARTITION_COUNT; i++) {
      for (int j = 0; j < i; j++) {
        storage.put(
            Put.newBuilder()
                .namespace(NAMESPACE)
                .table(TABLE)
                .partitionKey(Key.ofInt(PARTITION_KEY, i))
                .clusteringKey(Key.ofInt(CLUSTERING_KEY, j))
                .intValue(INDEX_COLUMN, i)
                .build());
      }
    }
  }

  @AfterAll
  void tearDownAll() throws ExecutionException {
    if (admin != null) {
      admin.dropTable(NAMESPACE, TABLE, true);
      admin.dropNamespace(NAMESPACE, true);
      admin.close();
    }
    if (storage != null) {
      storage.close();
    }
  }

  @Test
  void scan_PartitionsWithRecordsAroundScanFetchSizeGiven_ShouldReturnAllRecordsInOrder()
      throws ExecutionException, IOException {
    for (int i = 0; i < PARTITION_COUNT; i++) {
      // Act
      List<Result> ascendingResults =
          scan(partitionScan(i).ordering(Scan.Ordering.asc(CLUSTERING_KEY)).build());
      List<Result> descendingResults =
          scan(partitionScan(i).ordering(Scan.Ordering.desc(CLUSTERING_KEY)).build());

      // Assert
      List<Integer> expected = IntStream.range(0, i).boxed().collect(Collectors.toList());
      assertThat(clusteringKeys(ascendingResults)).as("partition %d", i).isEqualTo(expected);
      Collections.reverse(expected);
      assertThat(clusteringKeys(descendingResults)).as("partition %d", i).isEqualTo(expected);
    }
  }

  @Test
  void scan_PartitionsWithLimitGreaterThanScanFetchSizeGiven_ShouldReturnRecordsUpToLimit()
      throws ExecutionException, IOException {
    int limit = SCAN_FETCH_SIZE + 2;
    for (int i = 0; i < PARTITION_COUNT; i++) {
      // Act
      List<Result> results = scan(partitionScan(i).limit(limit).build());

      // Assert
      assertThat(clusteringKeys(results))
          .as("partition %d", i)
          .isEqualTo(IntStream.range(0, Math.min(i, limit)).boxed().collect(Collectors.toList()));
    }
  }

  @Test
  void scan_IndexWithRecordsAroundScanFetchSizeGiven_ShouldReturnAllRecords()
      throws ExecutionException, IOException {
    for (int i = 0; i < PARTITION_COUNT; i++) {
      // Act
      List<Result> results =
          scan(
              Scan.newBuilder()
                  .namespace(NAMESPACE)
                  .table(TABLE)
                  .indexKey(Key.ofInt(INDEX_COLUMN, i))
                  .build());

      // Assert
      int partition = i;
      assertThat(results)
          .as("indexed value %d", i)
          .allSatisfy(r -> assertThat(r.getInt(PARTITION_KEY)).isEqualTo(partition));
      assertThat(clusteringKeys(results))
          .as("indexed value %d", i)
          .containsExactlyInAnyOrderElementsOf(
              IntStream.range(0, i).boxed().collect(Collectors.toList()));
    }
  }

  private ScanBuilder.BuildableScanWithPartitionKey partitionScan(int partition) {
    return Scan.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofInt(PARTITION_KEY, partition));
  }

  private List<Result> scan(Scan scan) throws ExecutionException, IOException {
    try (Scanner scanner = storage.scan(scan)) {
      return scanner.all();
    }
  }

  private List<Integer> clusteringKeys(List<Result> results) {
    return results.stream().map(r -> r.getInt(CLUSTERING_KEY)).collect(Collectors.toList());
  }
}

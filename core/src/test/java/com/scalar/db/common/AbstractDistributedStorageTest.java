package com.scalar.db.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;

import com.scalar.db.api.Delete;
import com.scalar.db.api.Get;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Scan;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.io.Key;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AbstractDistributedStorageTest {

  private static final String DEFAULT_NAMESPACE = "default_ns";
  private static final String NAMESPACE = "ns";
  private static final String TABLE = "tbl";
  private static final Key PARTITION_KEY = Key.ofInt("p", 1);

  private AbstractDistributedStorage storage;

  @BeforeEach
  void setUp() {
    Properties properties = new Properties();
    properties.setProperty(DatabaseConfig.DEFAULT_NAMESPACE_NAME, DEFAULT_NAMESPACE);
    storage =
        mock(
            AbstractDistributedStorage.class,
            withSettings()
                .useConstructor(new DatabaseConfig(properties))
                .defaultAnswer(CALLS_REAL_METHODS));
  }

  @Test
  void copyAndSetTargetToIfNot_OperationsWithTargetGiven_ShouldReturnSameInstances() {
    // Arrange
    Get get =
        Get.newBuilder().namespace(NAMESPACE).table(TABLE).partitionKey(PARTITION_KEY).build();
    Scan scan =
        Scan.newBuilder().namespace(NAMESPACE).table(TABLE).partitionKey(PARTITION_KEY).build();
    Put put =
        Put.newBuilder().namespace(NAMESPACE).table(TABLE).partitionKey(PARTITION_KEY).build();
    Delete delete =
        Delete.newBuilder().namespace(NAMESPACE).table(TABLE).partitionKey(PARTITION_KEY).build();
    List<Mutation> mutations = Arrays.asList(put, delete);

    // Act Assert
    assertThat(storage.copyAndSetTargetToIfNot(get)).isSameAs(get);
    assertThat(storage.copyAndSetTargetToIfNot(scan)).isSameAs(scan);
    assertThat(storage.copyAndSetTargetToIfNot(put)).isSameAs(put);
    assertThat(storage.copyAndSetTargetToIfNot(delete)).isSameAs(delete);
    assertThat(storage.copyAndSetTargetToIfNot(mutations)).isSameAs(mutations);
  }

  @Test
  void copyAndSetTargetToIfNot_OperationsWithoutNamespaceGiven_ShouldReturnCopiesWithNamespace() {
    // Arrange
    Get get = Get.newBuilder().table(TABLE).partitionKey(PARTITION_KEY).build();
    Scan scan = Scan.newBuilder().table(TABLE).partitionKey(PARTITION_KEY).build();
    Put put = Put.newBuilder().table(TABLE).partitionKey(PARTITION_KEY).build();
    Delete delete = Delete.newBuilder().table(TABLE).partitionKey(PARTITION_KEY).build();

    // Act
    Get actualGet = storage.copyAndSetTargetToIfNot(get);
    Scan actualScan = storage.copyAndSetTargetToIfNot(scan);
    Put actualPut = storage.copyAndSetTargetToIfNot(put);
    Delete actualDelete = storage.copyAndSetTargetToIfNot(delete);

    // Assert
    assertThat(actualGet).isEqualTo(Get.newBuilder(get).namespace(DEFAULT_NAMESPACE).build());
    assertThat(actualScan).isEqualTo(Scan.newBuilder(scan).namespace(DEFAULT_NAMESPACE).build());
    assertThat(actualPut).isEqualTo(Put.newBuilder(put).namespace(DEFAULT_NAMESPACE).build());
    assertThat(actualDelete)
        .isEqualTo(Delete.newBuilder(delete).namespace(DEFAULT_NAMESPACE).build());
    assertThat(get.forNamespace()).isNotPresent();
    assertThat(scan.forNamespace()).isNotPresent();
    assertThat(put.forNamespace()).isNotPresent();
    assertThat(delete.forNamespace()).isNotPresent();
  }

  @Test
  void copyAndSetTargetToIfNot_OperationWithoutTableGiven_ShouldReturnCopyWithTable() {
    // Arrange
    storage.withTable(TABLE);
    Get get = new Get(PARTITION_KEY).forNamespace(NAMESPACE);

    // Act
    Get actual = storage.copyAndSetTargetToIfNot(get);

    // Assert
    assertThat(actual)
        .isEqualTo(
            Get.newBuilder().namespace(NAMESPACE).table(TABLE).partitionKey(PARTITION_KEY).build());
    assertThat(get.forTable()).isNotPresent();
  }

  @Test
  void copyAndSetTargetToIfNot_SomeMutationsWithoutNamespaceGiven_ShouldSetNamespaceOnlyToThem() {
    // Arrange
    Put put =
        Put.newBuilder().namespace(NAMESPACE).table(TABLE).partitionKey(PARTITION_KEY).build();
    Delete delete = Delete.newBuilder().table(TABLE).partitionKey(PARTITION_KEY).build();

    // Act
    List<Mutation> actual = storage.copyAndSetTargetToIfNot(Arrays.asList(put, delete));

    // Assert
    assertThat(actual)
        .containsExactly(put, Delete.newBuilder(delete).namespace(DEFAULT_NAMESPACE).build());
    assertThat(delete.forNamespace()).isNotPresent();
  }
}

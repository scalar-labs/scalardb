package com.scalar.db.transaction.consensuscommit;

import static com.scalar.db.api.ConditionBuilder.column;
import static com.scalar.db.api.ConditionSetBuilder.condition;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.scalar.db.api.Consistency;
import com.scalar.db.api.DistributedStorageAdmin;
import com.scalar.db.api.Get;
import com.scalar.db.api.Scan;
import com.scalar.db.api.ScanAll;
import com.scalar.db.api.Selection.Conjunction;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.IntColumn;
import com.scalar.db.io.Key;
import com.scalar.db.io.TextColumn;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

public class ConsensusCommitUtilsTest {

  @Test
  public void
      buildTransactionTableMetadata_tableMetadataGiven_shouldCreateTransactionTableProperly() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    TableMetadata expected =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act
    TableMetadata actual = ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void
      buildTransactionTableMetadata_tableMetadataThatHasTransactionMetaColumnGiven_shouldThrowIllegalArgumentException() {
    // Arrange

    // Act Assert
    assertThatThrownBy(
            () ->
                ConsensusCommitUtils.buildTransactionTableMetadata(
                    TableMetadata.newBuilder()
                        .addColumn("col1", DataType.INT)
                        .addColumn("col2", DataType.INT)
                        .addColumn(Attribute.ID, DataType.TEXT) // transaction meta column
                        .addPartitionKey("col1")
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      buildTransactionTableMetadata_tableMetadataThatHasNonPrimaryKeyColumnWithBeforePrefixGiven_shouldThrowIllegalArgumentException() {
    // Arrange

    // Act Assert
    assertThatThrownBy(
            () ->
                ConsensusCommitUtils.buildTransactionTableMetadata(
                    TableMetadata.newBuilder()
                        .addColumn("col1", DataType.INT)
                        .addColumn("col2", DataType.INT)
                        .addColumn(
                            Attribute.BEFORE_PREFIX + "col2",
                            DataType.INT) // non-primary key column with the "before_" prefix
                        .addPartitionKey("col1")
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      buildTransactionMetadataTableMetadata_tableMetadataGiven_shouldCreateTransactionMetadataTableProperly() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    TableMetadata expected =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act
    TableMetadata actual =
        ConsensusCommitUtils.buildTransactionMetadataTableMetadata(tableMetadata);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void
      buildTransactionMetadataTableMetadata_tableMetadataThatHasTransactionMetaColumnGiven_shouldThrowIllegalArgumentException() {
    // Arrange

    // Act Assert
    assertThatThrownBy(
            () ->
                ConsensusCommitUtils.buildTransactionMetadataTableMetadata(
                    TableMetadata.newBuilder()
                        .addColumn("col1", DataType.INT)
                        .addColumn("col2", DataType.INT)
                        .addColumn(Attribute.ID, DataType.TEXT) // transaction meta column
                        .addPartitionKey("col1")
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      buildTransactionMetadataTableMetadata_tableMetadataThatHasNonPrimaryKeyColumnWithBeforePrefixGiven_shouldThrowIllegalArgumentException() {
    // Arrange

    // Act Assert
    assertThatThrownBy(
            () ->
                ConsensusCommitUtils.buildTransactionMetadataTableMetadata(
                    TableMetadata.newBuilder()
                        .addColumn("col1", DataType.INT)
                        .addColumn("col2", DataType.INT)
                        .addColumn(
                            Attribute.BEFORE_PREFIX + "col2",
                            DataType.INT) // non-primary key column with the "before_" prefix
                        .addPartitionKey("col1")
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void getBeforeImageColumnName_tableMetadataGiven_shouldCreateTransactionalTableProperly() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    String expectedBeforeColumnName = Attribute.BEFORE_PREFIX + BALANCE;

    // Act
    String actualBeforeColumnName =
        ConsensusCommitUtils.getBeforeImageColumnName(BALANCE, tableMetadata);

    // Assert
    assertThat(actualBeforeColumnName).isEqualTo(expectedBeforeColumnName);
  }

  @Test
  public void
      getBeforeImageColumnName_tableMetadataThatHasTransactionMetaColumnGiven_shouldThrowIllegalArgumentException() {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder().addPartitionKey("c1").addColumn("c1", DataType.TEXT).build();

    // Act Assert
    assertThatThrownBy(
            () -> ConsensusCommitUtils.getBeforeImageColumnName(Attribute.ID, tableMetadata))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      getBeforeImageColumnName_tableMetadataThatHasNonPrimaryKeyColumnWithBeforePrefixGiven_shouldThrowIllegalArgumentException() {
    // Arrange

    // Act Assert
    assertThatThrownBy(
            () ->
                ConsensusCommitUtils.getBeforeImageColumnName(
                    "col2",
                    TableMetadata.newBuilder()
                        .addColumn("col1", DataType.INT)
                        .addColumn("col2", DataType.INT)
                        .addColumn(
                            Attribute.BEFORE_PREFIX + "col2",
                            DataType.INT) // non-primary key column with the "before_" prefix
                        .addPartitionKey("col1")
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void isTransactionTableMetadata_properTransactionTableMetadataGiven_shouldReturnTrue() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act
    boolean actual = ConsensusCommitUtils.isTransactionTableMetadata(metadata);

    // Assert
    assertThat(actual).isTrue();
  }

  @Test
  public void
      isTransactionTableMetadata_TransactionTableMetadataWithoutMetaColumnGiven_shouldReturnFalse() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";
    // the 'Attribute.ID' column is missing
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act
    boolean actual = ConsensusCommitUtils.isTransactionTableMetadata(metadata);

    // Assert
    assertThat(actual).isFalse();
  }

  @Test
  public void
      isTransactionTableMetadata_TransactionTableMetadataWithoutProperAfterColumnGiven_shouldReturnFalse() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String FOO = "foo";

    // the 'before_foo' column exists but the 'foo' column is missing
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(Attribute.BEFORE_PREFIX + FOO, DataType.TEXT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act
    boolean actual = ConsensusCommitUtils.isTransactionTableMetadata(metadata);

    // Assert
    assertThat(actual).isFalse();
  }

  @Test
  public void
      isTransactionTableMetadata_TransactionTableMetadataWithoutProperBeforeColumnGiven_shouldReturnFalse() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    // the 'balance' column exists but the 'before_balance' column is missing
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act
    boolean actual = ConsensusCommitUtils.isTransactionTableMetadata(metadata);

    // Assert
    assertThat(actual).isFalse();
  }

  @Test
  public void
      isTransactionTableMetadata_NonPrimaryKeyColumnNamedBeforePrefixPlusPrimaryKeyColumnWithItsBeforeColumnGiven_shouldReturnTrue() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn("pk", DataType.INT)
            .addColumn("ck", DataType.INT)
            .addColumn("before_ck", DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + "before_ck", DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey("pk")
            .addClusteringKey("ck")
            .build();

    // Act
    boolean actual = ConsensusCommitUtils.isTransactionTableMetadata(metadata);

    // Assert
    assertThat(actual).isTrue();
  }

  @Test
  public void
      isTransactionTableMetadata_NonPrimaryKeyColumnNamedBeforePrefixPlusPrimaryKeyColumnWithoutItsBeforeColumnGiven_shouldReturnFalse() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn("pk", DataType.INT)
            .addColumn("ck", DataType.INT)
            .addColumn("before_ck", DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey("pk")
            .addClusteringKey("ck")
            .build();

    // Act
    boolean actual = ConsensusCommitUtils.isTransactionTableMetadata(metadata);

    // Assert
    assertThat(actual).isFalse();
  }

  @Test
  public void
      removeTransactionMetaColumns_TransactionTableMetadataWithoutProperBeforeColumnGiven_shouldReturnFalse() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act
    TableMetadata actual = ConsensusCommitUtils.removeTransactionMetaColumns(metadata);

    // Assert
    assertThat(actual)
        .isEqualTo(
            TableMetadata.newBuilder()
                .addColumn(ACCOUNT_ID, DataType.INT)
                .addColumn(ACCOUNT_TYPE, DataType.INT)
                .addColumn(BALANCE, DataType.INT)
                .addPartitionKey(ACCOUNT_ID)
                .addClusteringKey(ACCOUNT_TYPE)
                .build());
  }

  @Test
  public void
      removeTransactionMetaColumns_NonPrimaryKeyColumnsNamedBeforePrefixPlusPrimaryKeyColumnGiven_shouldNotRemoveThem() {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("partitionKey", DataType.INT)
            .addColumn("clusteringKey", DataType.INT)
            .addColumn("before_partitionKey", DataType.INT)
            .addColumn("before_clusteringKey", DataType.INT)
            .addColumn("col", DataType.INT)
            .addPartitionKey("partitionKey")
            .addClusteringKey("clusteringKey")
            .addSecondaryIndex("before_clusteringKey")
            .build();
    TableMetadata transactionTableMetadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata);

    // Act
    TableMetadata actual =
        ConsensusCommitUtils.removeTransactionMetaColumns(transactionTableMetadata);

    // Assert
    assertThat(actual).isEqualTo(tableMetadata);
  }

  @Test
  public void
      removeTransactionMetaColumns_PrimaryKeyColumnsNamedBeforePrefixPlusPrimaryKeyColumnGiven_shouldNotRemoveThem() {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("partitionKey", DataType.INT)
            .addColumn("before_partitionKey", DataType.INT)
            .addColumn("clusteringKey", DataType.INT)
            .addColumn("before_clusteringKey", DataType.INT)
            .addColumn("col", DataType.INT)
            .addPartitionKey("partitionKey")
            .addPartitionKey("before_partitionKey")
            .addClusteringKey("clusteringKey")
            .addClusteringKey("before_clusteringKey")
            .build();
    TableMetadata transactionTableMetadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata);

    // Act
    TableMetadata actual =
        ConsensusCommitUtils.removeTransactionMetaColumns(transactionTableMetadata);

    // Assert
    assertThat(actual).isEqualTo(tableMetadata);
  }

  @Test
  public void isTransactionMetaColumn_TableMetadataGiven_shouldReturnProperResult() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act Assert
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(ACCOUNT_ID, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(ACCOUNT_TYPE, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(BALANCE, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.ID, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.STATE, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.VERSION, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.PREPARED_AT, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.COMMITTED_AT, metadata))
        .isTrue();
    assertThat(
            ConsensusCommitUtils.isTransactionMetaColumn(
                Attribute.BEFORE_PREFIX + BALANCE, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.BEFORE_ID, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.BEFORE_STATE, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.BEFORE_VERSION, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.BEFORE_PREPARED_AT, metadata))
        .isTrue();
    assertThat(
            ConsensusCommitUtils.isTransactionMetaColumn(Attribute.BEFORE_COMMITTED_AT, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn("aaa", metadata)).isFalse();
  }

  @Test
  public void isTransactionMetaColumn_ResultGiven_shouldReturnProperResult() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act Assert
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(ACCOUNT_ID, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(ACCOUNT_TYPE, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(BALANCE, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.ID, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.STATE, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.VERSION, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.PREPARED_AT, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.COMMITTED_AT, metadata))
        .isTrue();
    assertThat(
            ConsensusCommitUtils.isTransactionMetaColumn(
                Attribute.BEFORE_PREFIX + BALANCE, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.BEFORE_ID, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.BEFORE_STATE, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.BEFORE_VERSION, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn(Attribute.BEFORE_PREPARED_AT, metadata))
        .isTrue();
    assertThat(
            ConsensusCommitUtils.isTransactionMetaColumn(Attribute.BEFORE_COMMITTED_AT, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isTransactionMetaColumn("aaa", metadata)).isFalse();
  }

  @Test
  public void isBeforeImageColumn_ResultGiven_shouldReturnProperResult() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act Assert
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(ACCOUNT_ID, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(ACCOUNT_TYPE, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(BALANCE, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.ID, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.STATE, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.VERSION, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.PREPARED_AT, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.COMMITTED_AT, metadata))
        .isFalse();
    assertThat(
            ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_PREFIX + BALANCE, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_ID, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_STATE, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_VERSION, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_PREPARED_AT, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_COMMITTED_AT, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn("aaa", metadata)).isFalse();
  }

  @Test
  public void
      isBeforeImageColumn_PartitionKeyAndClusteringKeyWithBeforePrefixGiven_shouldReturnProperResult() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn("partitionKey", DataType.INT)
            .addColumn("before_partitionKey", DataType.INT)
            .addColumn("clusteringKey", DataType.INT)
            .addColumn("before_clusteringKey", DataType.INT)
            .addColumn("col", DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + "col", DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey("partitionKey")
            .addPartitionKey("before_partitionKey")
            .addClusteringKey("clusteringKey")
            .addClusteringKey("before_clusteringKey")
            .build();

    // Act Assert
    assertThat(ConsensusCommitUtils.isBeforeImageColumn("partitionKey", metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn("before_partitionKey", metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn("clusteringKey", metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn("before_clusteringKey", metadata))
        .isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn("col", metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.ID, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.STATE, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.VERSION, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.PREPARED_AT, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.COMMITTED_AT, metadata))
        .isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_PREFIX + "col", metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_ID, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_STATE, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_VERSION, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_PREPARED_AT, metadata))
        .isTrue();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn(Attribute.BEFORE_COMMITTED_AT, metadata))
        .isTrue();
  }

  @Test
  public void
      isBeforeImageColumn_NonPrimaryKeyColumnsNamedBeforePrefixPlusPrimaryKeyColumnGiven_shouldReturnProperResult() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("partitionKey", DataType.INT)
                .addColumn("clusteringKey", DataType.INT)
                .addColumn("before_partitionKey", DataType.INT)
                .addColumn("before_clusteringKey", DataType.INT)
                .addPartitionKey("partitionKey")
                .addClusteringKey("clusteringKey")
                .build());

    // Act Assert
    assertThat(ConsensusCommitUtils.isBeforeImageColumn("before_partitionKey", metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isBeforeImageColumn("before_clusteringKey", metadata))
        .isFalse();
    assertThat(
            ConsensusCommitUtils.isBeforeImageColumn(
                Attribute.BEFORE_PREFIX + "before_partitionKey", metadata))
        .isTrue();
    assertThat(
            ConsensusCommitUtils.isBeforeImageColumn(
                Attribute.BEFORE_PREFIX + "before_clusteringKey", metadata))
        .isTrue();
  }

  @Test
  public void isAfterImageColumn_ResultGiven_shouldReturnProperResult() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act Assert
    assertThat(ConsensusCommitUtils.isAfterImageColumn(ACCOUNT_ID, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(ACCOUNT_TYPE, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(BALANCE, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(Attribute.ID, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(Attribute.STATE, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(Attribute.VERSION, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(Attribute.PREPARED_AT, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(Attribute.COMMITTED_AT, metadata)).isTrue();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(Attribute.BEFORE_PREFIX + BALANCE, metadata))
        .isFalse();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(Attribute.BEFORE_ID, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(Attribute.BEFORE_STATE, metadata)).isFalse();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(Attribute.BEFORE_VERSION, metadata))
        .isFalse();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(Attribute.BEFORE_PREPARED_AT, metadata))
        .isFalse();
    assertThat(ConsensusCommitUtils.isAfterImageColumn(Attribute.BEFORE_COMMITTED_AT, metadata))
        .isFalse();
    assertThat(ConsensusCommitUtils.isAfterImageColumn("aaa", metadata)).isFalse();
  }

  @Test
  void getNextTxVersion_NullGiven_shouldReturnInitialVersion() {
    // Act Assert
    assertThat(ConsensusCommitUtils.getNextTxVersion(null)).isEqualTo(1);
  }

  @Test
  void getNextTxVersion_OneGiven_shouldReturnNextVersion() {
    // Act Assert
    assertThat(ConsensusCommitUtils.getNextTxVersion(1)).isEqualTo(2);
  }

  @Test
  void getNextTxVersion_LargeValueGiven_shouldReturnNextVersion() {
    // Act Assert
    assertThat(ConsensusCommitUtils.getNextTxVersion(100000)).isEqualTo(100001);
  }

  @Test
  public void createAfterImageColumnsFromBeforeImage_shouldExtractCorrectly() {
    // Arrange
    Map<String, Column<?>> columns = new HashMap<>();
    Set<String> beforeImageColumnNames = new HashSet<>();
    beforeImageColumnNames.add("before_balance");
    beforeImageColumnNames.add("before_name");

    Map<String, Column<?>> resultColumns = new HashMap<>();
    resultColumns.put("before_balance", IntColumn.of("before_balance", 1000));
    resultColumns.put("before_name", TextColumn.of("before_name", "Alice"));
    resultColumns.put("account_id", IntColumn.of("account_id", 123)); // Not a before column

    TransactionResult result = mock(TransactionResult.class);
    when(result.getColumns()).thenReturn(resultColumns);

    // Act
    ConsensusCommitUtils.createAfterImageColumnsFromBeforeImage(
        columns, result, beforeImageColumnNames);

    // Assert
    assertThat(columns).hasSize(2);
    assertThat(columns).containsKey("balance");
    assertThat(columns).containsKey("name");
    assertThat(columns.get("balance").getIntValue()).isEqualTo(1000);
    assertThat(columns.get("name").getTextValue()).isEqualTo("Alice");
    assertThat(columns).doesNotContainKey("account_id");
  }

  @Test
  public void
      createAfterImageColumnsFromBeforeImage_versionColumnWithZero_shouldCreateNullVersion() {
    // Arrange
    Map<String, Column<?>> columns = new HashMap<>();
    Set<String> beforeImageColumnNames = new HashSet<>();
    beforeImageColumnNames.add("before_tx_version");

    Map<String, Column<?>> resultColumns = new HashMap<>();
    resultColumns.put("before_tx_version", IntColumn.of("before_tx_version", 0));

    TransactionResult result = mock(TransactionResult.class);
    when(result.getColumns()).thenReturn(resultColumns);

    // Act
    ConsensusCommitUtils.createAfterImageColumnsFromBeforeImage(
        columns, result, beforeImageColumnNames);

    // Assert
    assertThat(columns).hasSize(1);
    assertThat(columns).containsKey("tx_version");
    assertThat(columns.get("tx_version").hasNullValue()).isTrue();
  }

  @Test
  public void createAfterImageColumnsFromBeforeImage_versionColumnWithNonZero_shouldCopyValue() {
    // Arrange
    Map<String, Column<?>> columns = new HashMap<>();
    Set<String> beforeImageColumnNames = new HashSet<>();
    beforeImageColumnNames.add("before_tx_version");

    Map<String, Column<?>> resultColumns = new HashMap<>();
    resultColumns.put("before_tx_version", IntColumn.of("before_tx_version", 5));

    TransactionResult result = mock(TransactionResult.class);
    when(result.getColumns()).thenReturn(resultColumns);

    // Act
    ConsensusCommitUtils.createAfterImageColumnsFromBeforeImage(
        columns, result, beforeImageColumnNames);

    // Assert
    assertThat(columns).hasSize(1);
    assertThat(columns).containsKey("tx_version");
    assertThat(columns.get("tx_version").hasNullValue()).isFalse();
    assertThat(columns.get("tx_version").getIntValue()).isEqualTo(5);
  }

  @Test
  public void prepareGetForStorage_GetWithoutConjunctions_shouldReturnPreparedGet() {
    // Arrange
    Get get =
        Get.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("pk", "key1"))
            .projections("col1", "col2")
            .build();

    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn("pk", DataType.TEXT)
            .addColumn("col1", DataType.INT)
            .addColumn("col2", DataType.TEXT)
            .addPartitionKey("pk")
            .build();

    // Act
    Get actual = ConsensusCommitUtils.prepareGetForStorage(get, metadata);

    // Assert
    assertThat(actual)
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofText("pk", "key1"))
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void prepareGetForStorage_GetWithConjunctions_shouldConvertConjunctions() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("ck", DataType.INT)
                .addColumn("col1", DataType.INT)
                .addColumn("col2", DataType.INT)
                .addColumn("col3", DataType.INT)
                .addColumn("col4", DataType.TEXT)
                .addPartitionKey("pk")
                .addClusteringKey("ck")
                .addSecondaryIndex("col3")
                .build());

    // Act Assert

    // Single condition
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col1").isEqualToInt(10))
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(column("col1").isEqualToInt(10))
                .or(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // AND condition
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col1").isEqualToInt(10))
                    .and(column("col2").isGreaterThanInt(20))
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(
                    condition(column("col1").isEqualToInt(10))
                        .and(column("col2").isGreaterThanInt(20))
                        .build())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                        .and(column(Attribute.BEFORE_PREFIX + "col2").isGreaterThanInt(20))
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // OR condition
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col1").isEqualToInt(10))
                    .or(column("col2").isEqualToInt(30))
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(column("col1").isEqualToInt(10))
                .or(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                .or(column("col2").isEqualToInt(30))
                .or(column(Attribute.BEFORE_PREFIX + "col2").isEqualToInt(30))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Complex condition (AND + OR)
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(
                        condition(column("col1").isGreaterThanInt(10))
                            .and(column("col1").isLessThanInt(20))
                            .build())
                    .or(
                        condition(column("col2").isGreaterThanInt(30))
                            .and(column("col2").isLessThanOrEqualToInt(40))
                            .build())
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(
                    condition(column("col1").isGreaterThanInt(10))
                        .and(column("col1").isLessThanInt(20))
                        .build())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col1").isGreaterThanInt(10))
                        .and(column(Attribute.BEFORE_PREFIX + "col1").isLessThanInt(20))
                        .build())
                .or(
                    condition(column("col2").isGreaterThanInt(30))
                        .and(column("col2").isLessThanOrEqualToInt(40))
                        .build())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col2").isGreaterThanInt(30))
                        .and(column(Attribute.BEFORE_PREFIX + "col2").isLessThanOrEqualToInt(40))
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // LIKE expression (should be converted)
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col4").isLikeText("pattern%"))
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(column("col4").isLikeText("pattern%"))
                .or(column(Attribute.BEFORE_PREFIX + "col4").isLikeText("pattern%"))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // LIKE expression with escape (should be converted)
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col4").isLikeText("%pattern%", "\\"))
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(column("col4").isLikeText("%pattern%", "\\"))
                .or(column(Attribute.BEFORE_PREFIX + "col4").isLikeText("%pattern%", "\\"))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Condition on secondary index (should be converted for Get)
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col3").isEqualToInt(300))
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(column("col3").isEqualToInt(300))
                .or(column(Attribute.BEFORE_PREFIX + "col3").isEqualToInt(300))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Mixed condition: secondary index and non-indexed column (both should be converted for Get)
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col3").isEqualToInt(300))
                    .and(column("col1").isEqualToInt(10))
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(
                    condition(column("col3").isEqualToInt(300))
                        .and(column("col1").isEqualToInt(10))
                        .build())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col3").isEqualToInt(300))
                        .and(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Mixed condition with OR: secondary index OR non-indexed column (both should be converted
    // for Get)
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col3").isEqualToInt(300))
                    .or(column("col1").isEqualToInt(10))
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(column("col3").isEqualToInt(300))
                .or(column(Attribute.BEFORE_PREFIX + "col3").isEqualToInt(300))
                .or(column("col1").isEqualToInt(10))
                .or(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void
      prepareGetForStorage_GetWithIsNullConjunctions_shouldRequireBeforeImageOnlyWhenAllConvertedConditionsAreIsNull() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("ck", DataType.INT)
                .addColumn("col1", DataType.INT)
                .addColumn("col2", DataType.INT)
                .addColumn("col3", DataType.INT)
                .addColumn("col4", DataType.TEXT)
                .addPartitionKey("pk")
                .addClusteringKey("ck")
                .addSecondaryIndex("col3")
                .build());

    // Act Assert

    // Single IS NULL condition
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col1").isNullInt())
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(column("col1").isNullInt())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col1").isNullInt())
                        .and(column(Attribute.BEFORE_VERSION).isNotNullInt())
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Two IS NULL conditions
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col1").isNullInt())
                    .and(column("col2").isNullInt())
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(
                    condition(column("col1").isNullInt()).and(column("col2").isNullInt()).build())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col1").isNullInt())
                        .and(column(Attribute.BEFORE_PREFIX + "col2").isNullInt())
                        .and(column(Attribute.BEFORE_VERSION).isNotNullInt())
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // IS NULL condition with a condition that a record without a before image cannot match
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col1").isNullInt())
                    .and(column("col2").isEqualToInt(5))
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(
                    condition(column("col1").isNullInt())
                        .and(column("col2").isEqualToInt(5))
                        .build())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col1").isNullInt())
                        .and(column(Attribute.BEFORE_PREFIX + "col2").isEqualToInt(5))
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col1").isNullInt())
                    .and(column("col2").isNotNullInt())
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(
                    condition(column("col1").isNullInt())
                        .and(column("col2").isNotNullInt())
                        .build())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col1").isNullInt())
                        .and(column(Attribute.BEFORE_PREFIX + "col2").isNotNullInt())
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // OR condition (only the conjunction with the IS NULL condition requires a before image)
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col1").isNullInt())
                    .or(column("col2").isEqualToInt(5))
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(column("col1").isNullInt())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col1").isNullInt())
                        .and(column(Attribute.BEFORE_VERSION).isNotNullInt())
                        .build())
                .or(column("col2").isEqualToInt(5))
                .or(column(Attribute.BEFORE_PREFIX + "col2").isEqualToInt(5))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // IS NULL condition on the indexed column (converted for Get)
    assertThat(
            ConsensusCommitUtils.prepareGetForStorage(
                Get.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .clusteringKey(Key.ofInt("ck", 200))
                    .where(column("col3").isNullInt())
                    .build(),
                metadata))
        .isEqualTo(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .clusteringKey(Key.ofInt("ck", 200))
                .where(column("col3").isNullInt())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col3").isNullInt())
                        .and(column(Attribute.BEFORE_VERSION).isNotNullInt())
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void prepareScanForStorage_ScanWithoutConjunctionsAndLimit_shouldReturnPreparedScan() {
    // Arrange
    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("pk", "key1"))
            .projections("col1", "col2")
            .build();

    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn("pk", DataType.TEXT)
            .addColumn("col1", DataType.INT)
            .addColumn("col2", DataType.TEXT)
            .addPartitionKey("pk")
            .build();

    // Act
    Scan actual = ConsensusCommitUtils.prepareScanForStorage(scan, metadata, false);

    // Assert
    assertThat(actual)
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofText("pk", "key1"))
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void prepareScanForStorage_ScanWithLimit_shouldRemoveLimit() {
    // Arrange
    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("pk", "key1"))
            .limit(10)
            .build();

    TableMetadata metadata =
        TableMetadata.newBuilder().addColumn("pk", DataType.TEXT).addPartitionKey("pk").build();

    // Act
    Scan actual = ConsensusCommitUtils.prepareScanForStorage(scan, metadata, false);

    // Assert
    assertThat(actual)
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofText("pk", "key1"))
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void prepareScanForStorage_ScanWithLimitAndConjunctions_KeepLimit_shouldKeepLimit() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.TEXT)
                .addColumn("col1", DataType.INT)
                .addPartitionKey("pk")
                .build());
    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("pk", "key1"))
            .where(column("col1").isEqualToInt(10))
            .limit(10)
            .build();

    // Act
    Scan actual = ConsensusCommitUtils.prepareScanForStorage(scan, metadata, true);

    // Assert
    assertThat(actual)
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofText("pk", "key1"))
                .where(column("col1").isEqualToInt(10))
                .or(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                .limit(10)
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void prepareScanForStorage_ScanWithConjunctions_shouldConvertConjunctions() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("ck", DataType.INT)
                .addColumn("col1", DataType.INT)
                .addColumn("col2", DataType.INT)
                .addColumn("col3", DataType.INT)
                .addColumn("col4", DataType.TEXT)
                .addPartitionKey("pk")
                .addClusteringKey("ck")
                .addSecondaryIndex("col3")
                .build());

    // Act Assert

    // Single condition
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .where(column("col1").isEqualToInt(10))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .where(column("col1").isEqualToInt(10))
                .or(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // AND condition
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .where(column("col1").isEqualToInt(10))
                    .and(column("col2").isGreaterThanInt(20))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .where(
                    condition(column("col1").isEqualToInt(10))
                        .and(column("col2").isGreaterThanInt(20))
                        .build())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                        .and(column(Attribute.BEFORE_PREFIX + "col2").isGreaterThanInt(20))
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // OR condition
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .where(column("col1").isEqualToInt(10))
                    .or(column("col2").isEqualToInt(30))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .where(column("col1").isEqualToInt(10))
                .or(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                .or(column("col2").isEqualToInt(30))
                .or(column(Attribute.BEFORE_PREFIX + "col2").isEqualToInt(30))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Complex condition (AND + OR)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .where(
                        condition(column("col1").isGreaterThanInt(10))
                            .and(column("col1").isLessThanInt(20))
                            .build())
                    .or(
                        condition(column("col2").isGreaterThanInt(30))
                            .and(column("col2").isLessThanOrEqualToInt(40))
                            .build())
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .where(
                    condition(column("col1").isGreaterThanInt(10))
                        .and(column("col1").isLessThanInt(20))
                        .build())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col1").isGreaterThanInt(10))
                        .and(column(Attribute.BEFORE_PREFIX + "col1").isLessThanInt(20))
                        .build())
                .or(
                    condition(column("col2").isGreaterThanInt(30))
                        .and(column("col2").isLessThanOrEqualToInt(40))
                        .build())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col2").isGreaterThanInt(30))
                        .and(column(Attribute.BEFORE_PREFIX + "col2").isLessThanOrEqualToInt(40))
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // LIKE expression (should be converted)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .where(column("col4").isLikeText("pattern%"))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .where(column("col4").isLikeText("pattern%"))
                .or(column(Attribute.BEFORE_PREFIX + "col4").isLikeText("pattern%"))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // LIKE expression with escape (should be converted)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .where(column("col4").isLikeText("%pattern%", "\\"))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .where(column("col4").isLikeText("%pattern%", "\\"))
                .or(column(Attribute.BEFORE_PREFIX + "col4").isLikeText("%pattern%", "\\"))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Condition on partition key (should not be converted)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("pk").isEqualToInt(100))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("pk").isEqualToInt(100))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Condition on partition key and other columns (only other columns should be converted)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("pk").isEqualToInt(50))
                    .and(column("col1").isEqualToInt(10))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(
                    condition(column("pk").isEqualToInt(50))
                        .and(column("col1").isEqualToInt(10))
                        .build())
                .or(
                    condition(column("pk").isEqualToInt(50))
                        .and(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("pk").isEqualToInt(50))
                    .or(column("col1").isEqualToInt(10))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("pk").isEqualToInt(50))
                .or(column("col1").isEqualToInt(10))
                .or(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Condition on clustering key (should not be converted)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("ck").isGreaterThanInt(150))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("ck").isGreaterThanInt(150))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Condition on clustering key and other columns (only other columns should be converted)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("ck").isEqualToInt(150))
                    .and(column("col1").isEqualToInt(10))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(
                    condition(column("ck").isEqualToInt(150))
                        .and(column("col1").isEqualToInt(10))
                        .build())
                .or(
                    condition(column("ck").isEqualToInt(150))
                        .and(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("ck").isEqualToInt(150))
                    .or(column("col1").isEqualToInt(10))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("ck").isEqualToInt(150))
                .or(column("col1").isEqualToInt(10))
                .or(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Condition on secondary index (should be converted)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .where(column("col3").isEqualToInt(300))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .where(column("col3").isEqualToInt(300))
                .or(column(Attribute.BEFORE_PREFIX + "col3").isEqualToInt(300))
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void
      prepareScanForStorage_ScanAllWithConjunctionsOnSecondaryIndex_shouldNotConvertSecondaryIndexConditions() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("ck", DataType.INT)
                .addColumn("col1", DataType.INT)
                .addColumn("col2", DataType.INT)
                .addColumn("col3", DataType.INT)
                .addColumn("col4", DataType.TEXT)
                .addPartitionKey("pk")
                .addClusteringKey("ck")
                .addSecondaryIndex("col3")
                .build());

    // Act Assert

    // Condition on secondary index (should NOT be converted for ScanAll)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                ScanAll.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("col3").isEqualToInt(300))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            ScanAll.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("col3").isEqualToInt(300))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Condition on non-indexed column (should be converted for ScanAll)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                ScanAll.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("col1").isEqualToInt(10))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            ScanAll.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("col1").isEqualToInt(10))
                .or(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Mixed condition: secondary index and non-indexed column
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                ScanAll.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("col3").isEqualToInt(300))
                    .and(column("col1").isEqualToInt(10))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            ScanAll.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(
                    condition(column("col3").isEqualToInt(300))
                        .and(column("col1").isEqualToInt(10))
                        .build())
                .or(
                    condition(column("col3").isEqualToInt(300))
                        .and(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Mixed condition with OR: secondary index OR non-indexed column
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                ScanAll.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("col3").isEqualToInt(300))
                    .or(column("col1").isEqualToInt(10))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            ScanAll.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("col3").isEqualToInt(300))
                .or(column("col1").isEqualToInt(10))
                .or(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Condition on partition key should not be converted
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                ScanAll.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("pk").isEqualToInt(100))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            ScanAll.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("pk").isEqualToInt(100))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Condition on clustering key should not be converted
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                ScanAll.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("ck").isGreaterThanInt(150))
                    .build(),
                metadata,
                false))
        .isEqualTo(
            ScanAll.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("ck").isGreaterThanInt(150))
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void
      prepareScanForStorage_ScanWithIsNullConjunctions_shouldRequireBeforeImageOnlyWhenAllConvertedConditionsAreIsNull() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("ck", DataType.INT)
                .addColumn("col1", DataType.INT)
                .addColumn("col2", DataType.INT)
                .addColumn("col3", DataType.INT)
                .addColumn("col4", DataType.TEXT)
                .addPartitionKey("pk")
                .addClusteringKey("ck")
                .addSecondaryIndex("col3")
                .build());

    // Act Assert

    // IS NULL condition in a partition scan
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                Scan.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .partitionKey(Key.ofInt("pk", 100))
                    .where(column("col1").isNullInt())
                    .build(),
                metadata,
                false))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 100))
                .where(column("col1").isNullInt())
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col1").isNullInt())
                        .and(column(Attribute.BEFORE_VERSION).isNotNullInt())
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // IS NULL condition with a condition on the primary key (not converted, so not considered)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                ScanAll.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("ck").isEqualToInt(10))
                    .and(column("col1").isNullInt())
                    .build(),
                metadata,
                false))
        .isEqualTo(
            ScanAll.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(
                    condition(column("ck").isEqualToInt(10))
                        .and(column("col1").isNullInt())
                        .build())
                .or(
                    condition(column("ck").isEqualToInt(10))
                        .and(column(Attribute.BEFORE_PREFIX + "col1").isNullInt())
                        .and(column(Attribute.BEFORE_VERSION).isNotNullInt())
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // IS NULL condition on the indexed column in a cross-partition scan (not converted, so no
    // conjunction on the before image)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                ScanAll.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("col3").isNullInt())
                    .build(),
                metadata,
                false))
        .isEqualTo(
            ScanAll.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("col3").isNullInt())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // IS NULL condition with a condition on the indexed column in a cross-partition scan (not
    // converted, so not considered)
    assertThat(
            ConsensusCommitUtils.prepareScanForStorage(
                ScanAll.newBuilder()
                    .namespace("ns")
                    .table("tbl")
                    .all()
                    .where(column("col3").isEqualToInt(5))
                    .and(column("col1").isNullInt())
                    .build(),
                metadata,
                false))
        .isEqualTo(
            ScanAll.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(
                    condition(column("col3").isEqualToInt(5))
                        .and(column("col1").isNullInt())
                        .build())
                .or(
                    condition(column("col3").isEqualToInt(5))
                        .and(column(Attribute.BEFORE_PREFIX + "col1").isNullInt())
                        .and(column(Attribute.BEFORE_VERSION).isNotNullInt())
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void
      buildTransactionTableMetadata_tableMetadataWithSecondaryIndexGiven_shouldAddBeforeImageSecondaryIndex() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .addSecondaryIndex(BALANCE)
            .build();

    TableMetadata expected =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .addSecondaryIndex(BALANCE)
            .addSecondaryIndex(Attribute.BEFORE_PREFIX + BALANCE)
            .build();

    // Act
    TableMetadata actual = ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void
      buildTransactionTableMetadata_WithIndexEventuallyConsistentReadEnabled_shouldNotAddBeforeImageSecondaryIndex() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .addSecondaryIndex(BALANCE)
            .build();

    TableMetadata expected =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .addSecondaryIndex(BALANCE)
            .build();

    // Act
    TableMetadata actual = ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata, true);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void
      buildTransactionMetadataTableMetadata_tableMetadataWithSecondaryIndexGiven_shouldAddBeforeImageSecondaryIndex() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .addSecondaryIndex(BALANCE)
            .build();

    TableMetadata expected =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .addSecondaryIndex(Attribute.BEFORE_PREFIX + BALANCE)
            .build();

    // Act
    TableMetadata actual =
        ConsensusCommitUtils.buildTransactionMetadataTableMetadata(tableMetadata);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void
      buildTransactionMetadataTableMetadata_WithIndexEventuallyConsistentReadEnabled_shouldNotAddBeforeImageSecondaryIndex() {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .addSecondaryIndex(BALANCE)
            .build();

    TableMetadata expected =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    // Act
    TableMetadata actual =
        ConsensusCommitUtils.buildTransactionMetadataTableMetadata(tableMetadata, true);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void matchesConjunctions_SelectionWithoutConjunctionsGiven_shouldReturnTrue() {
    // Arrange
    Scan scan =
        Scan.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build();
    Map<String, Column<?>> columns = new HashMap<>();
    columns.put("col1", IntColumn.of("col1", 10));

    // Act
    boolean actual = ConsensusCommitUtils.matchesConjunctions(columns, scan);

    // Assert
    assertThat(actual).isTrue();
  }

  @Test
  public void matchesConjunctions_ColumnsMatchingOneOfConjunctionsGiven_shouldReturnTrue() {
    // Arrange
    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .where(column("col1").isEqualToInt(10))
            .or(column("col2").isEqualToText("aaa"))
            .build();
    Map<String, Column<?>> columns = new HashMap<>();
    columns.put("col1", IntColumn.of("col1", 20));
    columns.put("col2", TextColumn.of("col2", "aaa"));

    // Act
    boolean actual = ConsensusCommitUtils.matchesConjunctions(columns, scan);

    // Assert
    assertThat(actual).isTrue();
  }

  @Test
  public void matchesConjunctions_ColumnsMatchingNoneOfConjunctionsGiven_shouldReturnFalse() {
    // Arrange
    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .where(column("col1").isEqualToInt(10))
            .or(column("col2").isEqualToText("aaa"))
            .build();
    Map<String, Column<?>> columns = new HashMap<>();
    columns.put("col1", IntColumn.of("col1", 20));
    columns.put("col2", TextColumn.of("col2", "bbb"));

    // Act
    boolean actual = ConsensusCommitUtils.matchesConjunctions(columns, scan);

    // Assert
    assertThat(actual).isFalse();
  }

  @Test
  public void createBeforeIndexScan_ScanWithIndex_shouldCreateScanWithBeforeIndexKey() {
    // Arrange
    Scan scanWithIndex =
        Scan.newBuilder().namespace("ns").table("tbl").indexKey(Key.ofInt("col1", 10)).build();

    // Act
    Scan result = ConsensusCommitUtils.createBeforeIndexScan(scanWithIndex);

    // Assert
    assertThat(result)
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .indexKey(Key.ofInt(Attribute.BEFORE_PREFIX + "col1", 10))
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void createBeforeIndexScan_GetWithIndex_shouldCreateScanWithBeforeIndexKey() {
    // Arrange
    Get getWithIndex =
        Get.newBuilder().namespace("ns").table("tbl").indexKey(Key.ofText("col1", "value")).build();

    // Act
    Scan result = ConsensusCommitUtils.createBeforeIndexScan(getWithIndex);

    // Assert
    assertThat(result)
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .indexKey(Key.ofText(Attribute.BEFORE_PREFIX + "col1", "value"))
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void
      createBeforeIndexScanAll_ScanAllWithIndexedColumnCondition_shouldCreateScanAllWithBeforeImageConditions() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("col1", DataType.INT)
                .addColumn("col2", DataType.TEXT)
                .addPartitionKey("pk")
                .addSecondaryIndex("col1")
                .build());

    ScanAll scanAll =
        (ScanAll)
            ScanAll.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("col1").isEqualToInt(10))
                .build();

    // Act
    Scan result = ConsensusCommitUtils.createBeforeIndexScanAll(scanAll, metadata);

    // Assert
    assertThat(result)
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(10))
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void
      warnIfBeforeIndexesAreMissing_IndexOnUserColumnWithBeforePrefixGiven_shouldWarnOnlyIfBeforeIndexIsMissing()
          throws Exception {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("pk", DataType.INT)
            .addColumn("ck", DataType.INT)
            .addColumn("before_ck", DataType.INT)
            .addPartitionKey("pk")
            .addClusteringKey("ck")
            .addSecondaryIndex("before_ck")
            .build();
    TableMetadata metadataWithBeforeIndex =
        ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata, false);
    TableMetadata metadataWithoutBeforeIndex =
        ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata, true);

    DistributedStorageAdmin admin = mock(DistributedStorageAdmin.class);
    when(admin.getNamespaceNames()).thenReturn(Collections.singleton("ns"));
    when(admin.getNamespaceTableNames("ns"))
        .thenReturn(new HashSet<>(Arrays.asList("with_index", "without_index")));
    when(admin.getTableMetadata("ns", "with_index")).thenReturn(metadataWithBeforeIndex);
    when(admin.getTableMetadata("ns", "without_index")).thenReturn(metadataWithoutBeforeIndex);
    ConsensusCommitConfig config = mock(ConsensusCommitConfig.class);
    when(config.getIsolation()).thenReturn(Isolation.SNAPSHOT);

    // The SLF4J binding used in the tests writes logs to the standard error stream
    ByteArrayOutputStream log = new ByteArrayOutputStream();
    PrintStream originalErr = System.err;
    System.setErr(new PrintStream(log, true, StandardCharsets.UTF_8.name()));

    // Act
    try {
      ConsensusCommitUtils.warnIfBeforeIndexesAreMissing(admin, config);
    } finally {
      System.setErr(originalErr);
    }

    // Assert
    assertThat(log.toString(StandardCharsets.UTF_8.name()))
        .contains("lack before-image indexes: [ns.without_index]");
  }

  @Test
  public void
      createBeforeIndexScanAll_ScanAllWithIsNullConditions_shouldRequireBeforeImageOnlyWhenAllConvertedConditionsAreIsNull() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("ck", DataType.INT)
                .addColumn("col1", DataType.INT)
                .addColumn("col2", DataType.INT)
                .addColumn("col3", DataType.INT)
                .addColumn("col4", DataType.TEXT)
                .addPartitionKey("pk")
                .addClusteringKey("ck")
                .addSecondaryIndex("col3")
                .build());

    // Act Assert

    // IS NULL condition on the indexed column
    assertThat(
            ConsensusCommitUtils.createBeforeIndexScanAll(
                (ScanAll)
                    ScanAll.newBuilder()
                        .namespace("ns")
                        .table("tbl")
                        .all()
                        .where(column("col3").isNullInt())
                        .build(),
                metadata))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(
                    condition(column(Attribute.BEFORE_PREFIX + "col3").isNullInt())
                        .and(column(Attribute.BEFORE_VERSION).isNotNullInt())
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // Condition other than IS NULL on the indexed column
    assertThat(
            ConsensusCommitUtils.createBeforeIndexScanAll(
                (ScanAll)
                    ScanAll.newBuilder()
                        .namespace("ns")
                        .table("tbl")
                        .all()
                        .where(column("col3").isEqualToInt(5))
                        .build(),
                metadata))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column(Attribute.BEFORE_PREFIX + "col3").isEqualToInt(5))
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // OR condition with an IS NULL condition on another column (only the conjunction with the IS
    // NULL condition requires a before image)
    assertThat(
            ConsensusCommitUtils.createBeforeIndexScanAll(
                (ScanAll)
                    ScanAll.newBuilder()
                        .namespace("ns")
                        .table("tbl")
                        .all()
                        .where(column("col3").isEqualToInt(5))
                        .or(column("col1").isNullInt())
                        .build(),
                metadata))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column(Attribute.BEFORE_PREFIX + "col3").isEqualToInt(5))
                .or(
                    condition(column(Attribute.BEFORE_PREFIX + "col1").isNullInt())
                        .and(column(Attribute.BEFORE_VERSION).isNotNullInt())
                        .build())
                .consistency(Consistency.LINEARIZABLE)
                .build());

    // OR condition with a condition on the primary key (nothing is converted in that conjunction,
    // so it does not require a before image)
    assertThat(
            ConsensusCommitUtils.createBeforeIndexScanAll(
                (ScanAll)
                    ScanAll.newBuilder()
                        .namespace("ns")
                        .table("tbl")
                        .all()
                        .where(column("col3").isEqualToInt(5))
                        .or(column("pk").isEqualToInt(3))
                        .build(),
                metadata))
        .isEqualTo(
            Scan.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column(Attribute.BEFORE_PREFIX + "col3").isEqualToInt(5))
                .or(column("pk").isEqualToInt(3))
                .consistency(Consistency.LINEARIZABLE)
                .build());
  }

  @Test
  public void prepareScanForStorage_ScanWithOrConditionsGiven_shouldKeepOrderOfConjunctions() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("col1", DataType.INT)
                .addPartitionKey("pk")
                .build());

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .all()
            .where(column("col1").isEqualToInt(5))
            .or(column("col1").isEqualToInt(3))
            .or(column("col1").isEqualToInt(8))
            .build();

    // Act
    Scan actual = ConsensusCommitUtils.prepareScanForStorage(scan, metadata, false);

    // Assert
    assertThat(actual.getConjunctions())
        .containsExactly(
            Conjunction.of(column("col1").isEqualToInt(5)),
            Conjunction.of(column("col1").isEqualToInt(3)),
            Conjunction.of(column("col1").isEqualToInt(8)),
            Conjunction.of(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(5)),
            Conjunction.of(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(3)),
            Conjunction.of(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(8)));
  }

  @Test
  public void prepareScanForStorage_ScanWithAndConditionsGiven_shouldKeepOrderOfConditions() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("col1", DataType.INT)
                .addPartitionKey("pk")
                .build());

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .all()
            .where(column("col1").isGreaterThanInt(5))
            .and(column("col1").isGreaterThanInt(3))
            .and(column("col1").isGreaterThanInt(8))
            .and(column("col1").isGreaterThanInt(1))
            .and(column("col1").isGreaterThanInt(9))
            .build();

    // Act
    Scan actual = ConsensusCommitUtils.prepareScanForStorage(scan, metadata, false);

    // Assert
    assertThat(actual.getConjunctions())
        .extracting(conjunction -> ImmutableList.copyOf(conjunction.getConditions()))
        .containsExactly(
            ImmutableList.of(
                column("col1").isGreaterThanInt(5),
                column("col1").isGreaterThanInt(3),
                column("col1").isGreaterThanInt(8),
                column("col1").isGreaterThanInt(1),
                column("col1").isGreaterThanInt(9)),
            ImmutableList.of(
                column(Attribute.BEFORE_PREFIX + "col1").isGreaterThanInt(5),
                column(Attribute.BEFORE_PREFIX + "col1").isGreaterThanInt(3),
                column(Attribute.BEFORE_PREFIX + "col1").isGreaterThanInt(8),
                column(Attribute.BEFORE_PREFIX + "col1").isGreaterThanInt(1),
                column(Attribute.BEFORE_PREFIX + "col1").isGreaterThanInt(9)));
  }

  @Test
  public void createScanWithIndexFromGet_GetWithConjunctionsGiven_shouldKeepOrderOfConjunctions() {
    // Arrange
    Get get =
        Get.newBuilder()
            .namespace("ns")
            .table("tbl")
            .indexKey(Key.ofInt("col1", 10))
            .where(column("col2").isEqualToInt(5))
            .or(column("col2").isEqualToInt(3))
            .or(column("col2").isEqualToInt(8))
            .or(column("col2").isEqualToInt(1))
            .or(column("col2").isEqualToInt(9))
            .build();

    // Act
    Scan actual = ConsensusCommitUtils.createScanWithIndexFromGet(get);

    // Assert
    assertThat(actual.getConjunctions())
        .containsExactly(
            Conjunction.of(column("col2").isEqualToInt(5)),
            Conjunction.of(column("col2").isEqualToInt(3)),
            Conjunction.of(column("col2").isEqualToInt(8)),
            Conjunction.of(column("col2").isEqualToInt(1)),
            Conjunction.of(column("col2").isEqualToInt(9)));
  }

  @Test
  public void createBeforeIndexScanAll_ScanAllWithConjunctions_shouldKeepOrderOfConjunctions() {
    // Arrange
    TableMetadata metadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("col1", DataType.INT)
                .addPartitionKey("pk")
                .addSecondaryIndex("col1")
                .build());

    ScanAll scanAll =
        (ScanAll)
            ScanAll.newBuilder()
                .namespace("ns")
                .table("tbl")
                .all()
                .where(column("col1").isEqualToInt(5))
                .or(column("col1").isEqualToInt(3))
                .or(column("col1").isEqualToInt(8))
                .or(column("col1").isEqualToInt(1))
                .or(column("col1").isEqualToInt(9))
                .build();

    // Act
    Scan actual = ConsensusCommitUtils.createBeforeIndexScanAll(scanAll, metadata);

    // Assert
    assertThat(actual.getConjunctions())
        .containsExactly(
            Conjunction.of(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(5)),
            Conjunction.of(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(3)),
            Conjunction.of(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(8)),
            Conjunction.of(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(1)),
            Conjunction.of(column(Attribute.BEFORE_PREFIX + "col1").isEqualToInt(9)));
  }
}

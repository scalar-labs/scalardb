package com.scalar.db.transaction.consensuscommit;

import static com.scalar.db.transaction.consensuscommit.ConsensusCommitUtils.getBeforeImageColumnName;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.scalar.db.api.DistributedStorageAdmin;
import com.scalar.db.api.StorageInfo;
import com.scalar.db.api.StorageInfo.MutationAtomicityUnit;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.api.VirtualTableInfo;
import com.scalar.db.api.VirtualTableJoinType;
import com.scalar.db.common.StorageInfoImpl;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.io.DataType;
import com.scalar.db.storage.jdbc.JdbcAdmin;
import java.util.Collections;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

/**
 * Abstraction that defines unit tests for the {@link ConsensusCommitAdmin}. The class purpose is to
 * be able to run the {@link ConsensusCommitAdmin} unit tests with different values for the {@link
 * ConsensusCommitConfig}, notably {@link ConsensusCommitConfig#COORDINATOR_NAMESPACE}.
 */
public abstract class ConsensusCommitAdminTestBase {

  private static final String NAMESPACE = "test_namespace";
  private static final String TABLE = "test_table";

  @Mock private DistributedStorageAdmin distributedStorageAdmin;
  @Mock private ConsensusCommitConfig config;
  private ConsensusCommitAdmin admin;
  private String coordinatorNamespaceName;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
    when(config.getCoordinatorNamespace()).thenReturn(getCoordinatorNamespaceConfig());
    when(config.isCoordinatorGroupCommitEnabled()).thenReturn(false);
    admin = new ConsensusCommitAdmin(distributedStorageAdmin, config, false);
    coordinatorNamespaceName =
        getCoordinatorNamespaceConfig().orElse(CoordinatorStateAccessor.NAMESPACE);
  }

  protected abstract Optional<String> getCoordinatorNamespaceConfig();

  @Test
  public void createCoordinatorTables_shouldCreateCoordinatorTableProperly()
      throws ExecutionException {
    // Arrange

    // Act
    admin.createCoordinatorTables();

    // Assert
    verify(distributedStorageAdmin)
        .createNamespace(coordinatorNamespaceName, Collections.emptyMap());
    verify(distributedStorageAdmin)
        .createTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(false, false),
            Collections.emptyMap());
  }

  @Test
  public void createCoordinatorTables_WithGroupCommitEnabled_shouldCreateCoordinatorTableProperly()
      throws ExecutionException {
    // Arrange
    when(config.isCoordinatorGroupCommitEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithGroupCommit =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

    // Act
    adminWithGroupCommit.createCoordinatorTables();

    // Assert
    verify(distributedStorageAdmin)
        .createNamespace(coordinatorNamespaceName, Collections.emptyMap());
    verify(distributedStorageAdmin)
        .createTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(true, false),
            Collections.emptyMap());
  }

  @Test
  public void
      createCoordinatorTables_CoordinatorTablesAlreadyExist_shouldThrowIllegalArgumentException()
          throws ExecutionException {
    // Arrange
    when(distributedStorageAdmin.tableExists(
            coordinatorNamespaceName, CoordinatorStateAccessor.TABLE))
        .thenReturn(true);

    // Act Assert
    assertThatThrownBy(() -> admin.createCoordinatorTables())
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void createCoordinatorTables_WithOptions_shouldCreateCoordinatorTableProperly()
      throws ExecutionException {
    // Arrange
    Map<String, String> options = ImmutableMap.of("name", "value");

    // Act
    admin.createCoordinatorTables(options);

    // Assert
    verify(distributedStorageAdmin).createNamespace(coordinatorNamespaceName, options);
    verify(distributedStorageAdmin)
        .createTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(false, false),
            options);
  }

  @Test
  public void
      createCoordinatorTables_WithOptionsWithGroupCommitEnabled_shouldCreateCoordinatorTableProperly()
          throws ExecutionException {
    // Arrange
    when(config.isCoordinatorGroupCommitEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithGroupCommit =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

    Map<String, String> options = ImmutableMap.of("name", "value");

    // Act
    adminWithGroupCommit.createCoordinatorTables(options);

    // Assert
    verify(distributedStorageAdmin).createNamespace(coordinatorNamespaceName, options);
    verify(distributedStorageAdmin)
        .createTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(true, false),
            options);
  }

  @Test
  public void
      createCoordinatorTables_WithWriteSetLoggingEnabled_shouldCreateCoordinatorTableProperly()
          throws ExecutionException {
    // Arrange
    when(config.isCoordinatorWriteSetLoggingEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithWriteSetLogging =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

    // Act
    adminWithWriteSetLogging.createCoordinatorTables();

    // Assert
    verify(distributedStorageAdmin)
        .createNamespace(coordinatorNamespaceName, Collections.emptyMap());
    verify(distributedStorageAdmin)
        .createTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(false, true),
            Collections.emptyMap());
  }

  @Test
  public void
      createCoordinatorTables_WithGroupCommitAndWriteSetLoggingEnabled_shouldCreateCoordinatorTableProperly()
          throws ExecutionException {
    // Arrange
    when(config.isCoordinatorGroupCommitEnabled()).thenReturn(true);
    when(config.isCoordinatorWriteSetLoggingEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithBoth =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

    // Act
    adminWithBoth.createCoordinatorTables();

    // Assert
    verify(distributedStorageAdmin)
        .createNamespace(coordinatorNamespaceName, Collections.emptyMap());
    verify(distributedStorageAdmin)
        .createTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(true, true),
            Collections.emptyMap());
  }

  @Test
  public void truncateCoordinatorTables_shouldTruncateCoordinatorTableProperly()
      throws ExecutionException {
    // Arrange
    when(distributedStorageAdmin.tableExists(
            coordinatorNamespaceName, CoordinatorStateAccessor.TABLE))
        .thenReturn(true);

    // Act
    admin.truncateCoordinatorTables();

    // Assert
    verify(distributedStorageAdmin)
        .truncateTable(coordinatorNamespaceName, CoordinatorStateAccessor.TABLE);
  }

  @Test
  public void
      truncateCoordinatorTables_CoordinatorTablesNotExist_shouldThrowIllegalArgumentException()
          throws ExecutionException {
    // Arrange
    when(distributedStorageAdmin.tableExists(
            coordinatorNamespaceName, CoordinatorStateAccessor.TABLE))
        .thenReturn(false);

    // Act Assert
    assertThatThrownBy(() -> admin.truncateCoordinatorTables())
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void dropCoordinatorTables_shouldDropCoordinatorTableProperly() throws ExecutionException {
    // Arrange
    when(distributedStorageAdmin.tableExists(
            coordinatorNamespaceName, CoordinatorStateAccessor.TABLE))
        .thenReturn(true);

    // Act
    admin.dropCoordinatorTables();

    // Assert
    verify(distributedStorageAdmin)
        .dropTable(coordinatorNamespaceName, CoordinatorStateAccessor.TABLE);
    verify(distributedStorageAdmin).dropNamespace(coordinatorNamespaceName);
  }

  @Test
  public void dropCoordinatorTables_CoordinatorTablesNotExist_shouldThrowIllegalArgumentException()
      throws ExecutionException {
    // Arrange
    when(distributedStorageAdmin.tableExists(
            coordinatorNamespaceName, CoordinatorStateAccessor.TABLE))
        .thenReturn(false);

    // Act Assert
    assertThatThrownBy(() -> admin.dropCoordinatorTables())
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void coordinatorTablesExist_WhenCoordinatorTableNotExist_shouldReturnFalse()
      throws ExecutionException {
    // Arrange
    when(distributedStorageAdmin.tableExists(any(), any())).thenReturn(false);

    // Act
    boolean actual = admin.coordinatorTablesExist();

    // Assert
    verify(distributedStorageAdmin)
        .tableExists(coordinatorNamespaceName, CoordinatorStateAccessor.TABLE);
    assertThat(actual).isFalse();
  }

  @Test
  public void coordinatorTablesExist_WhenCoordinatorTableExists_shouldReturnTrue()
      throws ExecutionException {
    // Arrange
    when(distributedStorageAdmin.tableExists(any(), any())).thenReturn(true);

    // Act
    boolean actual = admin.coordinatorTablesExist();

    // Assert
    verify(distributedStorageAdmin)
        .tableExists(coordinatorNamespaceName, CoordinatorStateAccessor.TABLE);
    assertThat(actual).isTrue();
  }

  @Test
  public void createTable_tableMetadataGiven_shouldCreateTransactionTableProperly()
      throws ExecutionException {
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
    admin.createTable(NAMESPACE, TABLE, tableMetadata);

    // Assert
    verify(distributedStorageAdmin).createTable(NAMESPACE, TABLE, expected, Collections.emptyMap());
  }

  @Test
  public void
      createTable_WithIndexEventuallyConsistentReadEnabled_shouldNotAddBeforeImageSecondaryIndex()
          throws ExecutionException {
    // Arrange
    when(config.isIndexEventuallyConsistentReadEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithFlag =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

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
    adminWithFlag.createTable(NAMESPACE, TABLE, tableMetadata);

    // Assert
    verify(distributedStorageAdmin).createTable(NAMESPACE, TABLE, expected, Collections.emptyMap());
  }

  @Test
  public void
      createTable_tableMetadataThatHasTransactionMetaColumnGiven_shouldThrowIllegalArgumentException() {
    // Arrange

    // Act Assert
    assertThatThrownBy(
            () ->
                admin.createTable(
                    NAMESPACE,
                    TABLE,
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
      createTable_tableMetadataThatHasNonPrimaryKeyColumnWithBeforePrefixGiven_shouldThrowIllegalArgumentException() {
    // Arrange

    // Act Assert
    assertThatThrownBy(
            () ->
                admin.createTable(
                    NAMESPACE,
                    TABLE,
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
  public void createNamespace_ShouldCallDistributedStorageAdminProperly()
      throws ExecutionException {
    // Arrange

    // Act
    admin.createNamespace("ns", Collections.emptyMap());

    // Assert
    verify(distributedStorageAdmin).createNamespace("ns", Collections.emptyMap());
  }

  @Test
  public void dropTable_ShouldCallDistributedStorageAdminProperly() throws ExecutionException {
    // Arrange

    // Act
    admin.dropTable("ns", "tbl");

    // Assert
    verify(distributedStorageAdmin).dropTable("ns", "tbl");
  }

  @Test
  public void dropNamespace_ShouldCallDistributedStorageAdminProperly() throws ExecutionException {
    // Arrange

    // Act
    admin.dropNamespace("ns");

    // Assert
    verify(distributedStorageAdmin).dropNamespace("ns");
  }

  @Test
  public void truncateTable_ShouldCallDistributedStorageAdminProperly() throws ExecutionException {
    // Arrange

    // Act
    admin.truncateTable("ns", "tbl");

    // Assert
    verify(distributedStorageAdmin).truncateTable("ns", "tbl");
  }

  @Test
  public void createIndex_ShouldCallDistributedStorageAdminProperly() throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("pk", DataType.INT)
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
            .addPartitionKey("pk")
            .build();
    when(distributedStorageAdmin.getTableMetadata("ns", "tbl")).thenReturn(tableMetadata);

    // Act
    admin.createIndex("ns", "tbl", "col", Collections.emptyMap());

    // Assert
    verify(distributedStorageAdmin).createIndex("ns", "tbl", "col", Collections.emptyMap());
    verify(distributedStorageAdmin)
        .createIndex("ns", "tbl", Attribute.BEFORE_PREFIX + "col", Collections.emptyMap());
  }

  @Test
  public void createIndex_PrimaryKeyColumnGiven_ShouldNotCreateIndexOnUserColumnWithBeforePrefix()
      throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("ck", DataType.INT)
                .addColumn("before_ck", DataType.INT)
                .addPartitionKey("pk")
                .addClusteringKey("ck")
                .build());
    when(distributedStorageAdmin.getTableMetadata("ns", "tbl")).thenReturn(tableMetadata);

    // Act
    admin.createIndex("ns", "tbl", "ck", Collections.emptyMap());

    // Assert
    verify(distributedStorageAdmin).createIndex("ns", "tbl", "ck", Collections.emptyMap());
    verify(distributedStorageAdmin, never())
        .createIndex("ns", "tbl", "before_ck", Collections.emptyMap());
  }

  @Test
  public void createIndex_WithIndexEventuallyConsistentReadEnabled_ShouldNotCreateBeforeIndex()
      throws ExecutionException {
    // Arrange
    when(config.isIndexEventuallyConsistentReadEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithFlag =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

    // Act
    adminWithFlag.createIndex("ns", "tbl", "col", Collections.emptyMap());

    // Assert
    verify(distributedStorageAdmin).createIndex("ns", "tbl", "col", Collections.emptyMap());
    verify(distributedStorageAdmin, never())
        .createIndex("ns", "tbl", Attribute.BEFORE_PREFIX + "col", Collections.emptyMap());
  }

  @Test
  public void dropIndex_ShouldCallDistributedStorageAdminProperly() throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("pk", DataType.INT)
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
            .addPartitionKey("pk")
            .build();
    when(distributedStorageAdmin.getTableMetadata("ns", "tbl")).thenReturn(tableMetadata);

    // Act
    admin.dropIndex("ns", "tbl", "col");

    // Assert
    verify(distributedStorageAdmin).dropIndex("ns", "tbl", "col");
    verify(distributedStorageAdmin).dropIndex("ns", "tbl", Attribute.BEFORE_PREFIX + "col", true);
  }

  @Test
  public void dropIndex_PrimaryKeyColumnGiven_ShouldNotDropIndexOnUserColumnWithBeforePrefix()
      throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        ConsensusCommitUtils.buildTransactionTableMetadata(
            TableMetadata.newBuilder()
                .addColumn("pk", DataType.INT)
                .addColumn("ck", DataType.INT)
                .addColumn("before_ck", DataType.INT)
                .addPartitionKey("pk")
                .addClusteringKey("ck")
                .build());
    when(distributedStorageAdmin.getTableMetadata("ns", "tbl")).thenReturn(tableMetadata);

    // Act
    admin.dropIndex("ns", "tbl", "ck");

    // Assert
    verify(distributedStorageAdmin).dropIndex("ns", "tbl", "ck");
    verify(distributedStorageAdmin, never()).dropIndex("ns", "tbl", "before_ck", true);
  }

  @Test
  public void dropIndex_WithIndexEventuallyConsistentReadEnabled_ShouldNotDropBeforeIndex()
      throws ExecutionException {
    // Arrange
    when(config.isIndexEventuallyConsistentReadEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithFlag =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

    // Act
    adminWithFlag.dropIndex("ns", "tbl", "col");

    // Assert
    verify(distributedStorageAdmin).dropIndex("ns", "tbl", "col");
    verify(distributedStorageAdmin, never())
        .dropIndex("ns", "tbl", Attribute.BEFORE_PREFIX + "col", true);
  }

  @Test
  public void getTableMetadata_ShouldCallDistributedStorageAdminProperly()
      throws ExecutionException {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata tableMetadata =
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

    TableMetadata expected =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .addClusteringKey(ACCOUNT_TYPE)
            .build();

    when(distributedStorageAdmin.getTableMetadata(any(), any())).thenReturn(tableMetadata);

    // Act
    TableMetadata actual = admin.getTableMetadata("ns", "tbl");

    // Assert
    verify(distributedStorageAdmin).getTableMetadata("ns", "tbl");
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void
      getTableMetadata_WithIncludeMetadataEnabled_ShouldCallDistributedStorageAdminProperly()
          throws ExecutionException {
    // Arrange
    final String ACCOUNT_ID = "account_id";
    final String ACCOUNT_TYPE = "account_type";
    final String BALANCE = "balance";

    TableMetadata tableMetadata =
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

    when(distributedStorageAdmin.getTableMetadata(any(), any())).thenReturn(tableMetadata);
    ConsensusCommitAdmin adminWithIncludeMetadataEnabled =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, true);

    // Act
    TableMetadata actual = adminWithIncludeMetadataEnabled.getTableMetadata("ns", "tbl");

    // Assert
    verify(distributedStorageAdmin).getTableMetadata("ns", "tbl");
    assertThat(actual).isEqualTo(tableMetadata);
  }

  @Test
  public void getTableMetadata_ForNonTransactionTable_ShouldReturnNull() throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.TEXT)
            .addColumn("c1", DataType.BOOLEAN)
            .build();
    when(distributedStorageAdmin.getTableMetadata(any(), any())).thenReturn(tableMetadata);

    // Act
    TableMetadata actual = admin.getTableMetadata(NAMESPACE, TABLE);

    // Assert
    assertThat(actual).isNull();
    verify(distributedStorageAdmin).getTableMetadata(NAMESPACE, TABLE);
  }

  @Test
  public void getTableMetadata_ForNonExistingTable_ShouldReturnNull() throws ExecutionException {
    // Arrange
    when(distributedStorageAdmin.getTableMetadata(any(), any())).thenReturn(null);

    // Act
    TableMetadata actual = admin.getTableMetadata(NAMESPACE, TABLE);

    // Assert
    assertThat(actual).isNull();
    verify(distributedStorageAdmin).getTableMetadata(NAMESPACE, TABLE);
  }

  @Test
  public void
      getNamespaceTableNames_ForNamespaceContainingTransactionAndStorageTables_ShouldCallReturnOnlyTransactionTables()
          throws ExecutionException {
    // Arrange
    TableMetadata storageTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("id")
            .addColumn("id", DataType.TEXT)
            .addColumn("created_at", DataType.BIGINT)
            .build();
    TableMetadata transactionTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("account_id")
            .addColumn("account_id", DataType.INT)
            .addColumn("balance", DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + "balance", DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .build();

    when(distributedStorageAdmin.getNamespaceTableNames(any()))
        .thenReturn(ImmutableSet.of("tbl1", "tbl2", "tbl3"));
    when(distributedStorageAdmin.getTableMetadata(NAMESPACE, "tbl1"))
        .thenReturn(transactionTableMetadata);
    when(distributedStorageAdmin.getTableMetadata(NAMESPACE, "tbl2"))
        .thenReturn(storageTableMetadata);
    when(distributedStorageAdmin.getTableMetadata(NAMESPACE, "tbl3"))
        .thenReturn(transactionTableMetadata);

    // Act
    Set<String> actual = admin.getNamespaceTableNames(NAMESPACE);

    // Assert
    assertThat(actual).containsExactlyInAnyOrder("tbl1", "tbl3");
    verify(distributedStorageAdmin).getNamespaceTableNames(NAMESPACE);
    verify(distributedStorageAdmin).getTableMetadata(NAMESPACE, "tbl1");
    verify(distributedStorageAdmin).getTableMetadata(NAMESPACE, "tbl2");
    verify(distributedStorageAdmin).getTableMetadata(NAMESPACE, "tbl3");
  }

  @Test
  public void namespaceExists_ShouldCallDistributedStorageAdminProperly()
      throws ExecutionException {
    // Arrange
    when(distributedStorageAdmin.namespaceExists(any())).thenReturn(true);

    // Act
    boolean actual = admin.namespaceExists("ns");

    // Assert
    verify(distributedStorageAdmin).namespaceExists("ns");
    assertThat(actual).isTrue();
  }

  @Test
  public void repairTable_withMetadataGiven_shouldRepairWithTransactionColumnsAdded()
      throws ExecutionException {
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
    Map<String, String> options = ImmutableMap.of("foo", "bar");

    // Act
    admin.repairTable(NAMESPACE, TABLE, tableMetadata, options);

    // Assert
    verify(distributedStorageAdmin).repairTable(NAMESPACE, TABLE, expected, options);
  }

  @Test
  public void
      repairTable_WithIndexEventuallyConsistentReadEnabled_shouldNotAddBeforeImageSecondaryIndex()
          throws ExecutionException {
    // Arrange
    when(config.isIndexEventuallyConsistentReadEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithFlag =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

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
    Map<String, String> options = ImmutableMap.of("foo", "bar");

    // Act
    adminWithFlag.repairTable(NAMESPACE, TABLE, tableMetadata, options);

    // Assert
    verify(distributedStorageAdmin).repairTable(NAMESPACE, TABLE, expected, options);
  }

  @Test
  public void repairCoordinatorTables_ShouldCallDistributedStorageAdminProperly()
      throws ExecutionException {
    // Arrange
    Map<String, String> options = ImmutableMap.of("foo", "bar");

    // Act
    admin.repairCoordinatorTables(options);

    // Assert
    verify(distributedStorageAdmin).createNamespace(coordinatorNamespaceName, true, options);
    verify(distributedStorageAdmin)
        .repairTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(false, false),
            options);
  }

  @Test
  public void repairCoordinatorTables_WithGroupCommitEnabled_ShouldCallJdbcAdminProperly()
      throws ExecutionException {
    // Arrange
    when(config.isCoordinatorGroupCommitEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithGroupCommit =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

    Map<String, String> options = ImmutableMap.of("foo", "bar");

    // Act
    adminWithGroupCommit.repairCoordinatorTables(options);

    // Assert
    verify(distributedStorageAdmin).createNamespace(coordinatorNamespaceName, true, options);
    verify(distributedStorageAdmin)
        .repairTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(true, false),
            options);
  }

  @Test
  public void repairCoordinatorTables_WithWriteSetLoggingEnabled_ShouldCallJdbcAdminProperly()
      throws ExecutionException {
    // Arrange
    when(config.isCoordinatorWriteSetLoggingEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithWriteSetLogging =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

    Map<String, String> options = ImmutableMap.of("foo", "bar");

    // Act
    adminWithWriteSetLogging.repairCoordinatorTables(options);

    // Assert
    verify(distributedStorageAdmin)
        .repairTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(false, true),
            options);
  }

  @Test
  public void
      repairCoordinatorTables_WithGroupCommitAndWriteSetLoggingEnabled_ShouldCallJdbcAdminProperly()
          throws ExecutionException {
    // Arrange
    when(config.isCoordinatorGroupCommitEnabled()).thenReturn(true);
    when(config.isCoordinatorWriteSetLoggingEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithBoth =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

    Map<String, String> options = ImmutableMap.of("foo", "bar");

    // Act
    adminWithBoth.repairCoordinatorTables(options);

    // Assert
    verify(distributedStorageAdmin)
        .repairTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(true, true),
            options);
  }

  @Test
  public void
      repairCoordinatorTables_WithGroupCommitEnabledAndExistingTableMissingChildIdsColumn_ShouldAddChildIdsColumn()
          throws ExecutionException {
    // Arrange
    when(config.isCoordinatorGroupCommitEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithGroupCommit =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

    // The existing Coordinator table was created with group commit disabled, so it does not have
    // the CHILD_IDS column.
    when(distributedStorageAdmin.getTableMetadata(
            coordinatorNamespaceName, CoordinatorStateAccessor.TABLE))
        .thenReturn(CoordinatorStateAccessor.buildTableMetadata(false, false));

    Map<String, String> options = ImmutableMap.of("foo", "bar");

    // Act
    adminWithGroupCommit.repairCoordinatorTables(options);

    // Assert
    verify(distributedStorageAdmin).createNamespace(coordinatorNamespaceName, true, options);
    verify(distributedStorageAdmin)
        .repairTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(true, false),
            options);
    verify(distributedStorageAdmin)
        .addNewColumnToTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            Attribute.CHILD_IDS,
            DataType.TEXT);
  }

  @Test
  public void
      repairCoordinatorTables_WithGroupCommitDisabledAndExistingTableHavingChildIdsColumn_ShouldPreserveWithChildIdsSchemaAndNotAlterTable()
          throws ExecutionException {
    // Arrange
    // The existing Coordinator table was created with group commit enabled, so it already has the
    // CHILD_IDS column. We are now repairing with group commit disabled. The ScalarDB-side
    // metadata must stay aligned with the physical column set (still WITH child_ids); the runtime
    // group commit config independently decides whether to use that column. So repair should
    // upsert the WITH_GROUP_COMMIT_ENABLED metadata, NOT the disabled variant, and should not
    // attempt any column ALTER.
    when(distributedStorageAdmin.getTableMetadata(
            coordinatorNamespaceName, CoordinatorStateAccessor.TABLE))
        .thenReturn(CoordinatorStateAccessor.buildTableMetadata(true, false));

    Map<String, String> options = ImmutableMap.of("foo", "bar");

    // Act
    admin.repairCoordinatorTables(options);

    // Assert
    verify(distributedStorageAdmin).createNamespace(coordinatorNamespaceName, true, options);
    verify(distributedStorageAdmin)
        .repairTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(true, false),
            options);
    verify(distributedStorageAdmin, never()).addNewColumnToTable(any(), any(), any(), any());
  }

  @Test
  public void
      repairCoordinatorTables_WithWriteSetLoggingEnabledAndExistingTableMissingWriteSetColumn_ShouldAddWriteSetColumn()
          throws ExecutionException {
    // Arrange
    when(config.isCoordinatorWriteSetLoggingEnabled()).thenReturn(true);
    ConsensusCommitAdmin adminWithWriteSetLogging =
        new ConsensusCommitAdmin(distributedStorageAdmin, config, false);

    // The existing Coordinator table was created without write-set logging, so it does not have
    // the WRITE_SET column.
    when(distributedStorageAdmin.getTableMetadata(
            coordinatorNamespaceName, CoordinatorStateAccessor.TABLE))
        .thenReturn(CoordinatorStateAccessor.buildTableMetadata(false, false));

    Map<String, String> options = ImmutableMap.of("foo", "bar");

    // Act
    adminWithWriteSetLogging.repairCoordinatorTables(options);

    // Assert
    verify(distributedStorageAdmin).createNamespace(coordinatorNamespaceName, true, options);
    verify(distributedStorageAdmin)
        .repairTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(false, true),
            options);
    verify(distributedStorageAdmin)
        .addNewColumnToTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            Attribute.WRITE_SET,
            DataType.BLOB);
  }

  @Test
  public void
      repairCoordinatorTables_WithWriteSetLoggingDisabledAndExistingTableHavingWriteSetColumn_ShouldPreserveWithWriteSetSchemaAndNotAlterTable()
          throws ExecutionException {
    // Arrange
    // The existing Coordinator table was created with write-set logging enabled, so it already
    // has the WRITE_SET column. We are now repairing with write-set logging disabled. The
    // ScalarDB-side metadata must stay aligned with the physical column set (still WITH
    // write_set); the runtime write-set logging config independently decides whether to use that
    // column. So repair should upsert the WITH-WRITE_SET metadata, NOT the disabled variant, and
    // should not attempt any column ALTER.
    when(distributedStorageAdmin.getTableMetadata(
            coordinatorNamespaceName, CoordinatorStateAccessor.TABLE))
        .thenReturn(CoordinatorStateAccessor.buildTableMetadata(false, true));

    Map<String, String> options = ImmutableMap.of("foo", "bar");

    // Act
    admin.repairCoordinatorTables(options);

    // Assert
    verify(distributedStorageAdmin).createNamespace(coordinatorNamespaceName, true, options);
    verify(distributedStorageAdmin)
        .repairTable(
            coordinatorNamespaceName,
            CoordinatorStateAccessor.TABLE,
            CoordinatorStateAccessor.buildTableMetadata(false, true),
            options);
    verify(distributedStorageAdmin, never()).addNewColumnToTable(any(), any(), any(), any());
  }

  @Test
  public void addNewColumnToTable_ShouldCallDistributedStorageAdminProperly()
      throws ExecutionException {
    // Arrange
    String newColumn = "c2";
    TableMetadata tableMetadata =
        TableMetadata.newBuilder().addColumn("col1", DataType.INT).addPartitionKey("col1").build();
    when(distributedStorageAdmin.getTableMetadata(any(), any()))
        .thenReturn(ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata));

    // Act
    admin.addNewColumnToTable(NAMESPACE, TABLE, newColumn, DataType.TEXT);

    // Assert
    verify(distributedStorageAdmin).getTableMetadata(NAMESPACE, TABLE);
    verify(distributedStorageAdmin).addNewColumnToTable(NAMESPACE, TABLE, newColumn, DataType.TEXT);
    verify(distributedStorageAdmin)
        .addNewColumnToTable(NAMESPACE, TABLE, Attribute.BEFORE_PREFIX + newColumn, DataType.TEXT);
  }

  @Test
  public void addNewColumnToTable_WithEncrypted_ShouldThrowUnsupportedOperationException() {
    // Arrange

    // Act Assert
    assertThatThrownBy(() -> admin.addNewColumnToTable(NAMESPACE, TABLE, "c2", DataType.TEXT, true))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  public void dropColumnFromTable_ShouldCallDistributedStorageAdminProperly()
      throws ExecutionException {
    // Arrange
    String targetColumn = "col2";
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("col1", DataType.INT)
            .addColumn(targetColumn, DataType.INT)
            .addPartitionKey("col1")
            .build();
    when(distributedStorageAdmin.getTableMetadata(any(), any()))
        .thenReturn(ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata));

    // Act
    admin.dropColumnFromTable(NAMESPACE, TABLE, targetColumn);

    // Assert
    verify(distributedStorageAdmin).getTableMetadata(NAMESPACE, TABLE);
    verify(distributedStorageAdmin).dropColumnFromTable(NAMESPACE, TABLE, targetColumn);
    verify(distributedStorageAdmin)
        .dropColumnFromTable(NAMESPACE, TABLE, Attribute.BEFORE_PREFIX + targetColumn);
  }

  @Test
  public void renameColumn_ShouldCallDistributedStorageAdminProperly() throws ExecutionException {
    // Arrange
    String existingColumnName = "col2";
    String newColumnName = "col3";
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("col1", DataType.INT)
            .addColumn(existingColumnName, DataType.INT)
            .addPartitionKey("col1")
            .build();
    when(distributedStorageAdmin.getTableMetadata(any(), any()))
        .thenReturn(ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata));

    // Act
    admin.renameColumn(NAMESPACE, TABLE, existingColumnName, newColumnName);

    // Assert
    verify(distributedStorageAdmin).getTableMetadata(NAMESPACE, TABLE);
    verify(distributedStorageAdmin)
        .renameColumn(NAMESPACE, TABLE, existingColumnName, newColumnName);
    verify(distributedStorageAdmin)
        .renameColumn(
            NAMESPACE,
            TABLE,
            Attribute.BEFORE_PREFIX + existingColumnName,
            Attribute.BEFORE_PREFIX + newColumnName);
  }

  @Test
  public void alterColumnType_ShouldCallDistributedStorageAdminProperly()
      throws ExecutionException {
    // Arrange
    String columnName = "col2";
    DataType columnType = DataType.BIGINT;
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("col1", DataType.INT)
            .addColumn(columnName, DataType.INT)
            .addPartitionKey("col1")
            .build();
    when(distributedStorageAdmin.getTableMetadata(any(), any()))
        .thenReturn(ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata));

    // Act
    admin.alterColumnType(NAMESPACE, TABLE, columnName, columnType);

    // Assert
    verify(distributedStorageAdmin).getTableMetadata(NAMESPACE, TABLE);
    verify(distributedStorageAdmin).alterColumnType(NAMESPACE, TABLE, columnName, columnType);
    verify(distributedStorageAdmin)
        .alterColumnType(NAMESPACE, TABLE, Attribute.BEFORE_PREFIX + columnName, columnType);
  }

  @Test
  public void renameTable_ShouldCallDistributedStorageAdminProperly() throws ExecutionException {
    // Arrange
    String existingTableName = "tbl1";
    String newTableName = "tbl2";

    // Act
    admin.renameTable(NAMESPACE, existingTableName, newTableName);

    // Assert
    verify(distributedStorageAdmin).renameTable(NAMESPACE, existingTableName, newTableName);
  }

  @Test
  public void tableExists_ForTransactionTable_ShouldReturnTrue() throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder().addColumn("col1", DataType.INT).addPartitionKey("col1").build();
    when(distributedStorageAdmin.getTableMetadata(NAMESPACE, TABLE))
        .thenReturn(ConsensusCommitUtils.buildTransactionTableMetadata(tableMetadata));

    // Act
    boolean actual = admin.tableExists(NAMESPACE, TABLE);

    // Assert
    assertThat(actual).isTrue();
    verify(distributedStorageAdmin, never()).getNamespaceTableNames(anyString());
  }

  @Test
  public void tableExists_ForNonTransactionTable_ShouldReturnFalse() throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("col1", DataType.INT)
            .addColumn("col2", DataType.INT)
            .addPartitionKey("col1")
            .build();
    when(distributedStorageAdmin.getTableMetadata(NAMESPACE, TABLE)).thenReturn(tableMetadata);

    // Act
    boolean actual = admin.tableExists(NAMESPACE, TABLE);

    // Assert
    assertThat(actual).isFalse();
    verify(distributedStorageAdmin, never()).getNamespaceTableNames(anyString());
  }

  @Test
  public void tableExists_ForNonExistingTable_ShouldReturnFalse() throws ExecutionException {
    // Arrange
    when(distributedStorageAdmin.getTableMetadata(NAMESPACE, TABLE)).thenReturn(null);

    // Act
    boolean actual = admin.tableExists(NAMESPACE, TABLE);

    // Assert
    assertThat(actual).isFalse();
    verify(distributedStorageAdmin, never()).getNamespaceTableNames(anyString());
  }

  @Test
  public void tableExists_ForCoordinatorTable_ShouldReturnFalse() throws ExecutionException {
    // Act
    boolean actual = admin.tableExists(coordinatorNamespaceName, CoordinatorStateAccessor.TABLE);

    // Assert
    assertThat(actual).isFalse();
    verify(distributedStorageAdmin, never())
        .getTableMetadata(coordinatorNamespaceName, CoordinatorStateAccessor.TABLE);
  }

  @Test
  public void repairTable_ForNonVirtualTable_ShouldNotCheckTableExistenceOrReadTableMetadata()
      throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder().addColumn("col1", DataType.INT).addPartitionKey("col1").build();

    // Act
    admin.repairTable(NAMESPACE, TABLE, tableMetadata, Collections.emptyMap());

    // Assert
    verify(distributedStorageAdmin).getVirtualTableInfo(NAMESPACE, TABLE);
    verify(distributedStorageAdmin, never()).tableExists(NAMESPACE, TABLE);
    verify(distributedStorageAdmin, never()).getTableMetadata(NAMESPACE, TABLE);
    verify(distributedStorageAdmin, never()).getNamespaceTableNames(NAMESPACE);
    verify(distributedStorageAdmin)
        .repairTable(eq(NAMESPACE), eq(TABLE), any(TableMetadata.class), anyMap());
  }

  @Test
  public void repairTable_ForVirtualTable_ShouldThrowUnsupportedOperationException()
      throws ExecutionException {
    // Arrange
    givenVirtualTable(TABLE);
    TableMetadata tableMetadata =
        TableMetadata.newBuilder().addColumn("col1", DataType.INT).addPartitionKey("col1").build();

    // Act Assert
    assertThatThrownBy(
            () -> admin.repairTable(NAMESPACE, TABLE, tableMetadata, Collections.emptyMap()))
        .isInstanceOf(UnsupportedOperationException.class);
    verify(distributedStorageAdmin, never()).tableExists(NAMESPACE, TABLE);
    verify(distributedStorageAdmin, never())
        .repairTable(anyString(), anyString(), any(TableMetadata.class), anyMap());
  }

  @Test
  public void addNewColumnToTable_ForVirtualTable_ShouldThrowUnsupportedOperationException()
      throws ExecutionException {
    // Arrange
    givenVirtualTable(TABLE);

    // Act Assert
    assertThatThrownBy(() -> admin.addNewColumnToTable(NAMESPACE, TABLE, "c2", DataType.TEXT))
        .isInstanceOf(UnsupportedOperationException.class);
    verify(distributedStorageAdmin, never())
        .addNewColumnToTable(anyString(), anyString(), anyString(), any(DataType.class));
  }

  @Test
  public void dropColumnFromTable_ForVirtualTable_ShouldThrowUnsupportedOperationException()
      throws ExecutionException {
    // Arrange
    givenVirtualTable(TABLE);

    // Act Assert
    assertThatThrownBy(() -> admin.dropColumnFromTable(NAMESPACE, TABLE, "col2"))
        .isInstanceOf(UnsupportedOperationException.class);
    verify(distributedStorageAdmin, never())
        .dropColumnFromTable(anyString(), anyString(), anyString());
  }

  @Test
  public void renameColumn_ForVirtualTable_ShouldThrowUnsupportedOperationException()
      throws ExecutionException {
    // Arrange
    givenVirtualTable(TABLE);

    // Act Assert
    assertThatThrownBy(() -> admin.renameColumn(NAMESPACE, TABLE, "col2", "col3"))
        .isInstanceOf(UnsupportedOperationException.class);
    verify(distributedStorageAdmin, never())
        .renameColumn(anyString(), anyString(), anyString(), anyString());
  }

  @Test
  public void alterColumnType_ForVirtualTable_ShouldThrowUnsupportedOperationException()
      throws ExecutionException {
    // Arrange
    givenVirtualTable(TABLE);

    // Act Assert
    assertThatThrownBy(() -> admin.alterColumnType(NAMESPACE, TABLE, "col2", DataType.BIGINT))
        .isInstanceOf(UnsupportedOperationException.class);
    verify(distributedStorageAdmin, never())
        .alterColumnType(anyString(), anyString(), anyString(), any(DataType.class));
  }

  @Test
  public void renameTable_ForVirtualTable_ShouldThrowUnsupportedOperationException()
      throws ExecutionException {
    // Arrange
    givenVirtualTable(TABLE);

    // Act Assert
    assertThatThrownBy(() -> admin.renameTable(NAMESPACE, TABLE, "new_table"))
        .isInstanceOf(UnsupportedOperationException.class);
    verify(distributedStorageAdmin, never()).renameTable(anyString(), anyString(), anyString());
  }

  @Test
  public void importTable_ShouldCallStorageAdminProperly() throws ExecutionException {
    // Arrange
    Map<String, String> options = ImmutableMap.of("foo", "bar");
    Map<String, DataType> overrideColumnsType = ImmutableMap.of("col", DataType.TEXT);
    String primaryKeyColumn = "pk";
    String column = "col";
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addColumn(primaryKeyColumn, DataType.INT)
            .addColumn(column, DataType.INT)
            .addPartitionKey(primaryKeyColumn)
            .build();
    doNothing()
        .when(distributedStorageAdmin)
        .importTable(anyString(), anyString(), anyMap(), anyMap());
    when(distributedStorageAdmin.getTableMetadata(NAMESPACE, TABLE)).thenReturn(metadata);
    doNothing()
        .when(distributedStorageAdmin)
        .addNewColumnToTable(anyString(), anyString(), anyString(), any(DataType.class));

    // Act
    admin.importTable(NAMESPACE, TABLE, options, overrideColumnsType);

    // Assert
    verify(distributedStorageAdmin).importTable(NAMESPACE, TABLE, options, overrideColumnsType);
    for (Entry<String, DataType> entry :
        ConsensusCommitUtils.getTransactionMetaColumns().entrySet()) {
      verify(distributedStorageAdmin)
          .addNewColumnToTable(NAMESPACE, TABLE, entry.getKey(), entry.getValue());
    }
    verify(distributedStorageAdmin).getTableMetadata(NAMESPACE, TABLE);
    verify(distributedStorageAdmin)
        .addNewColumnToTable(
            NAMESPACE, TABLE, getBeforeImageColumnName(column, metadata), DataType.INT);
    verify(distributedStorageAdmin, never())
        .addNewColumnToTable(NAMESPACE, TABLE, primaryKeyColumn, DataType.INT);
  }

  @Test
  public void getNamespacesNames_ShouldCallDistributedStorageAdminProperly()
      throws ExecutionException {
    // Arrange
    Set<String> namespaces = ImmutableSet.of("n1", "n2", coordinatorNamespaceName);
    when(distributedStorageAdmin.getNamespaceNames()).thenReturn(namespaces);

    // Act
    Set<String> actualNamespaces = admin.getNamespaceNames();

    // Assert
    verify(distributedStorageAdmin).getNamespaceNames();
    assertThat(actualNamespaces).containsOnly("n1", "n2");
  }

  @Test
  public void coordinatorNamespaceShouldHandleCorrectly() throws ExecutionException {
    // Arrange

    // Act Assert
    assertThatThrownBy(() -> admin.createNamespace(coordinatorNamespaceName))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> admin.dropNamespace(coordinatorNamespaceName))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () ->
                admin.createTable(
                    coordinatorNamespaceName,
                    "tbl",
                    TableMetadata.newBuilder()
                        .addColumn("id", DataType.INT)
                        .addColumn("col", DataType.INT)
                        .addPartitionKey("id")
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> admin.truncateTable(coordinatorNamespaceName, "tbl"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> admin.dropTable(coordinatorNamespaceName, "tbl"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> admin.createIndex(coordinatorNamespaceName, "tbl", "col"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> admin.dropIndex(coordinatorNamespaceName, "tbl", "col"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(admin.getTableMetadata(coordinatorNamespaceName, "tbl")).isNull();
    assertThat(admin.getNamespaceTableNames(coordinatorNamespaceName)).isEmpty();
    assertThat(admin.namespaceExists(coordinatorNamespaceName)).isFalse();
    assertThatThrownBy(
            () ->
                admin.repairTable(
                    coordinatorNamespaceName,
                    "tbl",
                    TableMetadata.newBuilder()
                        .addColumn("id", DataType.INT)
                        .addColumn("col", DataType.INT)
                        .addPartitionKey("id")
                        .build(),
                    Collections.emptyMap()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () -> admin.addNewColumnToTable(coordinatorNamespaceName, "tbl", "col", DataType.INT))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () -> admin.importTable(coordinatorNamespaceName, "tbl", Collections.emptyMap()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void getNamespaceNames_ShouldCallJdbcAdminProperly() throws ExecutionException {
    // Arrange
    when(distributedStorageAdmin.getNamespaceNames())
        .thenReturn(ImmutableSet.of("ns1", "ns2", coordinatorNamespaceName));

    // Act
    Set<String> actual = admin.getNamespaceNames();

    // Assert
    verify(distributedStorageAdmin).getNamespaceNames();
    assertThat(actual).containsOnly("ns1", "ns2");
  }

  @Test
  public void
      createTable_WithTransactionMetadataDecouplingEnabled_ShouldCreateDataTableAndMetadataTableAndVirtualTable()
          throws ExecutionException {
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

    TableMetadata expectedTxMetadataTableMetadata =
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(ACCOUNT_TYPE, DataType.INT)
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

    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");

    StorageInfo storageInfo =
        new StorageInfoImpl("jdbc", MutationAtomicityUnit.STORAGE, Integer.MAX_VALUE, true);
    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);

    // Act
    admin.createTable(NAMESPACE, TABLE, tableMetadata, options);

    // Assert
    verify(distributedStorageAdmin).getStorageInfo(NAMESPACE);
    verify(distributedStorageAdmin).createTable(NAMESPACE, TABLE + "_data", tableMetadata, options);
    verify(distributedStorageAdmin)
        .createTable(NAMESPACE, TABLE + "_tx_metadata", expectedTxMetadataTableMetadata, options);
    verify(distributedStorageAdmin)
        .createVirtualTable(
            NAMESPACE,
            TABLE,
            NAMESPACE,
            TABLE + "_data",
            NAMESPACE,
            TABLE + "_tx_metadata",
            VirtualTableJoinType.INNER,
            options);
  }

  @Test
  public void
      createTable_WithTransactionMetadataDecouplingEnabledAndUnsupportedStorage_ShouldThrowIllegalArgumentException()
          throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("col1", DataType.INT)
            .addColumn("col2", DataType.INT)
            .addPartitionKey("col1")
            .build();

    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");

    // Unsupported atomicity unit (RECORD)
    StorageInfo storageInfo =
        new StorageInfoImpl("cassandra", MutationAtomicityUnit.PARTITION, Integer.MAX_VALUE, true);
    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);

    // Act Assert
    assertThatThrownBy(() -> admin.createTable(NAMESPACE, TABLE, tableMetadata, options))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      createTable_WithTransactionMetadataDecouplingEnabledAndConsistentReadsNotGuaranteed_ShouldThrowIllegalArgumentException()
          throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("col1", DataType.INT)
            .addColumn("col2", DataType.INT)
            .addPartitionKey("col1")
            .build();

    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");

    StorageInfo storageInfo =
        new StorageInfoImpl("dynamodb", MutationAtomicityUnit.STORAGE, 100, false);
    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);

    // Act Assert
    assertThatThrownBy(() -> admin.createTable(NAMESPACE, TABLE, tableMetadata, options))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      createTable_WithTransactionMetadataDecouplingEnabledAndDataTableAlreadyExists_ShouldThrowIllegalArgumentException()
          throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("col1", DataType.INT)
            .addColumn("col2", DataType.INT)
            .addPartitionKey("col1")
            .build();

    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");

    StorageInfo storageInfo =
        new StorageInfoImpl("jdbc", MutationAtomicityUnit.STORAGE, Integer.MAX_VALUE, true);
    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);
    when(distributedStorageAdmin.tableExists(NAMESPACE, TABLE + "_data")).thenReturn(true);

    // Act Assert
    assertThatThrownBy(() -> admin.createTable(NAMESPACE, TABLE, tableMetadata, options))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      createTable_WithTransactionMetadataDecouplingEnabledAndMetadataTableAlreadyExists_ShouldThrowIllegalArgumentException()
          throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("col1", DataType.INT)
            .addColumn("col2", DataType.INT)
            .addPartitionKey("col1")
            .build();

    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");

    StorageInfo storageInfo =
        new StorageInfoImpl("jdbc", MutationAtomicityUnit.STORAGE, Integer.MAX_VALUE, true);
    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);
    when(distributedStorageAdmin.tableExists(NAMESPACE, TABLE + "_data")).thenReturn(false);
    when(distributedStorageAdmin.tableExists(NAMESPACE, TABLE + "_tx_metadata")).thenReturn(true);

    // Act Assert
    assertThatThrownBy(() -> admin.createTable(NAMESPACE, TABLE, tableMetadata, options))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void dropTable_ForVirtualTable_ShouldDropVirtualTableAndSourceTables()
      throws ExecutionException {
    // Arrange
    VirtualTableInfo virtualTableInfo =
        createVirtualTableInfo(
            NAMESPACE,
            TABLE,
            NAMESPACE,
            TABLE + "_data",
            NAMESPACE,
            TABLE + "_tx_metadata",
            VirtualTableJoinType.INNER);
    when(distributedStorageAdmin.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(Optional.of(virtualTableInfo));

    // Act
    admin.dropTable(NAMESPACE, TABLE);

    // Assert
    verify(distributedStorageAdmin).getVirtualTableInfo(NAMESPACE, TABLE);
    verify(distributedStorageAdmin).dropTable(NAMESPACE, TABLE);
    verify(distributedStorageAdmin).dropTable(NAMESPACE, TABLE + "_data");
    verify(distributedStorageAdmin).dropTable(NAMESPACE, TABLE + "_tx_metadata");
  }

  @Test
  public void dropTable_ForImportedVirtualTable_ShouldDropVirtualTableAndSourceTables()
      throws ExecutionException {
    // Arrange
    String importedTableName = TABLE + "_scalardb";
    VirtualTableInfo virtualTableInfo =
        createVirtualTableInfo(
            NAMESPACE,
            importedTableName,
            NAMESPACE,
            TABLE,
            NAMESPACE,
            TABLE + "_tx_metadata",
            VirtualTableJoinType.LEFT_OUTER);
    when(distributedStorageAdmin.getVirtualTableInfo(NAMESPACE, importedTableName))
        .thenReturn(Optional.of(virtualTableInfo));

    // Act
    admin.dropTable(NAMESPACE, importedTableName);

    // Assert
    verify(distributedStorageAdmin).getVirtualTableInfo(NAMESPACE, importedTableName);
    verify(distributedStorageAdmin).dropTable(NAMESPACE, importedTableName);
    verify(distributedStorageAdmin).dropTable(NAMESPACE, TABLE);
    verify(distributedStorageAdmin).dropTable(NAMESPACE, TABLE + "_tx_metadata");
  }

  private void givenVirtualTable(String table) throws ExecutionException {
    VirtualTableInfo virtualTableInfo =
        createVirtualTableInfo(
            NAMESPACE,
            table,
            NAMESPACE,
            table + "_data",
            NAMESPACE,
            table + "_tx_metadata",
            VirtualTableJoinType.INNER);
    when(distributedStorageAdmin.getVirtualTableInfo(NAMESPACE, table))
        .thenReturn(Optional.of(virtualTableInfo));
  }

  private VirtualTableInfo createVirtualTableInfo(
      String namespace,
      String table,
      String leftSourceNamespace,
      String leftSourceTable,
      String rightSourceNamespace,
      String rightSourceTable,
      VirtualTableJoinType joinType) {
    return new VirtualTableInfo() {
      @Override
      public String getNamespaceName() {
        return namespace;
      }

      @Override
      public String getTableName() {
        return table;
      }

      @Override
      public String getLeftSourceNamespaceName() {
        return leftSourceNamespace;
      }

      @Override
      public String getLeftSourceTableName() {
        return leftSourceTable;
      }

      @Override
      public String getRightSourceNamespaceName() {
        return rightSourceNamespace;
      }

      @Override
      public String getRightSourceTableName() {
        return rightSourceTable;
      }

      @Override
      public VirtualTableJoinType getJoinType() {
        return joinType;
      }
    };
  }

  @Test
  public void
      importTable_WithTransactionMetadataDecouplingEnabled_ShouldImportAndCreateMetadataTableAndVirtualTable()
          throws ExecutionException {
    // Arrange
    String primaryKeyColumn = "pk";
    String column = "col";
    TableMetadata dataTableMetadata =
        TableMetadata.newBuilder()
            .addColumn(primaryKeyColumn, DataType.INT)
            .addColumn(column, DataType.INT)
            .addPartitionKey(primaryKeyColumn)
            .build();

    TableMetadata expectedTxMetadataTableMetadata =
        TableMetadata.newBuilder()
            .addColumn(primaryKeyColumn, DataType.INT)
            .addColumn(Attribute.ID, DataType.TEXT)
            .addColumn(Attribute.STATE, DataType.INT)
            .addColumn(Attribute.VERSION, DataType.INT)
            .addColumn(Attribute.PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.COMMITTED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_PREFIX + column, DataType.INT)
            .addColumn(Attribute.BEFORE_ID, DataType.TEXT)
            .addColumn(Attribute.BEFORE_STATE, DataType.INT)
            .addColumn(Attribute.BEFORE_VERSION, DataType.INT)
            .addColumn(Attribute.BEFORE_PREPARED_AT, DataType.BIGINT)
            .addColumn(Attribute.BEFORE_COMMITTED_AT, DataType.BIGINT)
            .addPartitionKey(primaryKeyColumn)
            .build();

    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");
    Map<String, DataType> overrideColumnsType = Collections.emptyMap();

    StorageInfo storageInfo =
        new StorageInfoImpl("jdbc", MutationAtomicityUnit.STORAGE, Integer.MAX_VALUE, true);

    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);
    when(distributedStorageAdmin.getTableMetadata(NAMESPACE, TABLE)).thenReturn(dataTableMetadata);

    // Act
    admin.importTable(NAMESPACE, TABLE, options, overrideColumnsType);

    // Assert
    verify(distributedStorageAdmin).getStorageInfo(NAMESPACE);
    verify(distributedStorageAdmin).importTable(NAMESPACE, TABLE, options, overrideColumnsType);
    verify(distributedStorageAdmin).getTableMetadata(NAMESPACE, TABLE);
    verify(distributedStorageAdmin)
        .createTable(
            NAMESPACE,
            TABLE + "_tx_metadata",
            expectedTxMetadataTableMetadata,
            ImmutableMap.<String, String>builder()
                .putAll(options)
                .put(JdbcAdmin.COLLATION_SOURCE_TABLE, TABLE)
                .build());
    verify(distributedStorageAdmin)
        .createVirtualTable(
            NAMESPACE,
            TABLE + "_scalardb",
            NAMESPACE,
            TABLE,
            NAMESPACE,
            TABLE + "_tx_metadata",
            VirtualTableJoinType.LEFT_OUTER,
            options);
  }

  @Test
  public void importTable_WithDecoupling_ShouldPassKeyCollationSourceTableToMetadataTableCreation()
      throws ExecutionException {
    // Arrange
    TableMetadata dataTableMetadata =
        TableMetadata.newBuilder()
            .addColumn("pk", DataType.TEXT)
            .addColumn("col", DataType.INT)
            .addPartitionKey("pk")
            .build();
    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");
    StorageInfo storageInfo =
        new StorageInfoImpl("jdbc", MutationAtomicityUnit.STORAGE, Integer.MAX_VALUE, true);
    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);
    when(distributedStorageAdmin.getTableMetadata(NAMESPACE, TABLE)).thenReturn(dataTableMetadata);

    // Act
    admin.importTable(NAMESPACE, TABLE, options, Collections.emptyMap());

    // Assert
    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> optionsCaptor = ArgumentCaptor.forClass(Map.class);
    verify(distributedStorageAdmin)
        .createTable(
            eq(NAMESPACE),
            eq(TABLE + "_tx_metadata"),
            any(TableMetadata.class),
            optionsCaptor.capture());
    assertThat(optionsCaptor.getValue())
        .containsEntry(JdbcAdmin.COLLATION_SOURCE_TABLE, TABLE)
        .containsEntry(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");
    assertThat(options).doesNotContainKey(JdbcAdmin.COLLATION_SOURCE_TABLE);
  }

  @Test
  public void createTable_WithDecoupling_ShouldNotPassKeyCollationSourceTable()
      throws ExecutionException {
    // Arrange
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("pk", DataType.TEXT)
            .addColumn("col", DataType.INT)
            .addPartitionKey("pk")
            .build();
    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");
    StorageInfo storageInfo =
        new StorageInfoImpl("jdbc", MutationAtomicityUnit.STORAGE, Integer.MAX_VALUE, true);
    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);

    // Act
    admin.createTable(NAMESPACE, TABLE, tableMetadata, options);

    // Assert
    verify(distributedStorageAdmin)
        .createTable(eq(NAMESPACE), eq(TABLE + "_data"), any(TableMetadata.class), eq(options));
    verify(distributedStorageAdmin)
        .createTable(
            eq(NAMESPACE), eq(TABLE + "_tx_metadata"), any(TableMetadata.class), eq(options));
  }

  @Test
  public void
      importTable_WithTransactionMetadataDecouplingEnabledAndUnsupportedStorage_ShouldThrowIllegalArgumentException()
          throws ExecutionException {
    // Arrange
    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");
    Map<String, DataType> overrideColumnsType = Collections.emptyMap();

    // Unsupported atomicity unit (PARTITION)
    StorageInfo storageInfo =
        new StorageInfoImpl("cassandra", MutationAtomicityUnit.PARTITION, Integer.MAX_VALUE, true);
    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);

    // Act Assert
    assertThatThrownBy(() -> admin.importTable(NAMESPACE, TABLE, options, overrideColumnsType))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      importTable_WithTransactionMetadataDecouplingEnabledAndConsistentReadsNotGuaranteed_ShouldThrowIllegalArgumentException()
          throws ExecutionException {
    // Arrange
    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");
    Map<String, DataType> overrideColumnsType = Collections.emptyMap();

    StorageInfo storageInfo =
        new StorageInfoImpl("dynamodb", MutationAtomicityUnit.STORAGE, 100, false);
    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);

    // Act Assert
    assertThatThrownBy(() -> admin.importTable(NAMESPACE, TABLE, options, overrideColumnsType))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      importTable_WithTransactionMetadataDecouplingEnabledAndMetadataTableAlreadyExists_ShouldThrowIllegalArgumentException()
          throws ExecutionException {
    // Arrange
    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");
    Map<String, DataType> overrideColumnsType = Collections.emptyMap();

    StorageInfo storageInfo =
        new StorageInfoImpl("jdbc", MutationAtomicityUnit.STORAGE, Integer.MAX_VALUE, true);
    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);
    when(distributedStorageAdmin.tableExists(NAMESPACE, TABLE + "_tx_metadata")).thenReturn(true);

    // Act Assert
    assertThatThrownBy(() -> admin.importTable(NAMESPACE, TABLE, options, overrideColumnsType))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      importTable_WithTransactionMetadataDecouplingEnabledAndImportedTableAlreadyExists_ShouldThrowIllegalArgumentException()
          throws ExecutionException {
    // Arrange
    Map<String, String> options =
        ImmutableMap.of(ConsensusCommitAdmin.TRANSACTION_METADATA_DECOUPLING, "true");
    Map<String, DataType> overrideColumnsType = Collections.emptyMap();

    StorageInfo storageInfo =
        new StorageInfoImpl("jdbc", MutationAtomicityUnit.STORAGE, Integer.MAX_VALUE, true);
    when(distributedStorageAdmin.getStorageInfo(NAMESPACE)).thenReturn(storageInfo);
    when(distributedStorageAdmin.tableExists(NAMESPACE, TABLE + "_tx_metadata")).thenReturn(false);
    when(distributedStorageAdmin.tableExists(NAMESPACE, TABLE + "_scalardb")).thenReturn(true);

    // Act Assert
    assertThatThrownBy(() -> admin.importTable(NAMESPACE, TABLE, options, overrideColumnsType))
        .isInstanceOf(IllegalArgumentException.class);
  }
}

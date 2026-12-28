package com.scalar.db.transaction.consensuscommit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import com.google.common.util.concurrent.Uninterruptibles;
import com.scalar.db.api.Consistency;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.DistributedStorageAdmin;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.Get;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.Selection;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.api.TransactionState;
import com.scalar.db.common.StorageInfoProvider;
import com.scalar.db.common.VirtualTableInfoManager;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.storage.RetriableExecutionException;
import com.scalar.db.exception.transaction.CommitConflictException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.io.BigIntColumn;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.IntColumn;
import com.scalar.db.io.Key;
import com.scalar.db.io.TextColumn;
import com.scalar.db.service.StorageFactory;
import com.scalar.db.util.AdminTestUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import javax.annotation.Nullable;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class ConsensusCommitImportTableIntegrationTestBase {

  private static final String TEST_NAME = "cc_import";
  private static final String NAMESPACE_BASE_NAME = "int_test_";
  protected static final String TABLE = "tbl";
  protected static final String ACCOUNT_ID = "account_id";
  protected static final String BALANCE = "balance";
  private static final int INITIAL_BALANCE = 1000;
  private static final int NUM_ACCOUNTS = 4;
  private static final String ANY_ID_1 = "id1";

  private DistributedStorage originalStorage;
  private DistributedStorageAdmin admin;
  private DatabaseConfig databaseConfig;
  private ConsensusCommitConfig consensusCommitConfig;
  private ConsensusCommitAdmin consensusCommitAdmin;
  protected String namespace;
  private ParallelExecutor parallelExecutor;
  private AsyncExecutor asyncExecutor;

  private ConsensusCommitManager manager;
  private DistributedStorage storage;
  private CoordinatorStateAccessor coordinator;
  private RecoveryHandler recovery;
  private RecoveryExecutor recoveryExecutor;
  @Nullable private CoordinatorGroupCommitter groupCommitter;

  private AdminTestUtils adminTestUtils;

  @BeforeAll
  public void beforeAll() throws Exception {
    String testName = getTestName();
    initialize(testName);

    namespace = getNamespaceBaseName() + testName;

    Properties properties = getProperties(testName);

    StorageFactory factory = StorageFactory.create(properties);
    admin = factory.getStorageAdmin();
    databaseConfig = new DatabaseConfig(properties);
    consensusCommitConfig = new ConsensusCommitConfig(databaseConfig);
    consensusCommitAdmin = new ConsensusCommitAdmin(admin, consensusCommitConfig, false);
    originalStorage = factory.getStorage();
    parallelExecutor = new ParallelExecutor(consensusCommitConfig);
    asyncExecutor = new AsyncExecutor(consensusCommitConfig);

    adminTestUtils = getAdminTestUtils(testName);
  }

  protected void initialize(String testName) throws Exception {}

  protected String getTestName() {
    return TEST_NAME;
  }

  protected abstract Properties getProperties(String testName);

  protected String getNamespaceBaseName() {
    return NAMESPACE_BASE_NAME;
  }

  protected Map<String, String> getCreationOptions() {
    return Collections.emptyMap();
  }

  protected abstract AdminTestUtils getAdminTestUtils(String testName);

  @BeforeEach
  public void setUp() throws Exception {
    dropTables();
    manager = createConsensusCommitManager(consensusCommitConfig.getIsolation(), false);
  }

  private ConsensusCommitManager createConsensusCommitManager(
      Isolation isolation, boolean onePhaseCommitEnabled) {
    storage = spy(originalStorage);
    coordinator = spy(new CoordinatorStateAccessor(storage, consensusCommitConfig));
    TransactionTableMetadataManager tableMetadataManager =
        new TransactionTableMetadataManager(admin, -1);
    recovery = spy(new RecoveryHandler(storage, coordinator, tableMetadataManager));
    recoveryExecutor = new RecoveryExecutor(storage, coordinator, recovery, tableMetadataManager);
    groupCommitter = CoordinatorGroupCommitter.from(consensusCommitConfig).orElse(null);
    CrudHandler crud =
        new CrudHandler(
            storage,
            recoveryExecutor,
            tableMetadataManager,
            consensusCommitConfig.isIncludeMetadataEnabled(),
            consensusCommitConfig.isIndexEventuallyConsistentReadEnabled(),
            databaseConfig.getScanFetchSize(),
            parallelExecutor);
    CommitHandler commit =
        spy(createCommitHandler(tableMetadataManager, groupCommitter, onePhaseCommitEnabled));
    return new ConsensusCommitManager(
        storage,
        admin,
        consensusCommitConfig,
        databaseConfig,
        coordinator,
        parallelExecutor,
        asyncExecutor,
        recoveryExecutor,
        crud,
        commit,
        isolation,
        groupCommitter);
  }

  private CommitHandler createCommitHandler(
      TransactionTableMetadataManager tableMetadataManager,
      @Nullable CoordinatorGroupCommitter groupCommitter,
      boolean onePhaseCommitEnabled) {
    MutationsGrouper mutationsGrouper = new MutationsGrouper(new StorageInfoProvider(admin));
    VirtualTableInfoManager virtualTableInfoManager = new VirtualTableInfoManager(admin, -1);
    if (groupCommitter != null) {
      return new CommitHandlerWithGroupCommit(
          storage,
          recoveryExecutor,
          coordinator,
          tableMetadataManager,
          virtualTableInfoManager,
          parallelExecutor,
          asyncExecutor,
          mutationsGrouper,
          true,
          false,
          groupCommitter);
    } else {
      return new CommitHandler(
          storage,
          recoveryExecutor,
          coordinator,
          tableMetadataManager,
          virtualTableInfoManager,
          parallelExecutor,
          asyncExecutor,
          mutationsGrouper,
          true,
          onePhaseCommitEnabled);
    }
  }

  @AfterEach
  public void tearDown() {
    if (groupCommitter != null) {
      groupCommitter.close();
    }
  }

  @AfterAll
  public void afterAll() throws Exception {
    // Close the executors first so that the work in flight can finish while the storage is still
    // open, as the transaction managers do
    asyncExecutor.close();
    parallelExecutor.close();
    recoveryExecutor.close();

    dropTables();
    consensusCommitAdmin.close();
    originalStorage.close();
    adminTestUtils.close();
  }

  private void dropTables() throws ExecutionException {
    consensusCommitAdmin.dropTable(namespace, getImportedTableName(), true);
    consensusCommitAdmin.dropNamespace(namespace, true);
    consensusCommitAdmin.dropCoordinatorTables(true);
  }

  protected String getImportedTableName() {
    return TABLE;
  }

  private boolean isGroupCommitEnabled() {
    return consensusCommitConfig.isCoordinatorGroupCommitEnabled();
  }

  private void prepareImportedTableAndRecords() throws Exception {
    createStorageTable();

    // Wait for cache expiry
    Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);

    for (int i = 0; i < NUM_ACCOUNTS; i++) {
      Put put =
          Put.newBuilder()
              .namespace(namespace)
              .table(TABLE)
              .partitionKey(Key.ofInt(ACCOUNT_ID, i))
              .intValue(BALANCE, INITIAL_BALANCE)
              .build();
      originalStorage.put(put);
    }

    adminTestUtils.truncateNamespacesTable();
    adminTestUtils.truncateMetadataTable();
    importTable();

    consensusCommitAdmin.createCoordinatorTables(true, getCreationOptions());

    // Wait for cache expiry
    Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
  }

  private void prepareImportedTableAndPreparedRecordWithNullAndCoordinatorStateRecord(
      TransactionState recordState, long preparedAtOffsetMillis, TransactionState coordinatorState)
      throws Exception {
    createStorageTable();
    adminTestUtils.truncateNamespacesTable();
    adminTestUtils.truncateMetadataTable();
    importTable();
    consensusCommitAdmin.createCoordinatorTables(true, getCreationOptions());

    // Compute preparedAt AFTER all DDL above. Otherwise, on storage with slow DDL
    // (e.g., real Spanner), the time spent on DDL would exceed
    // RecoveryHandler.TRANSACTION_LIFETIME_MILLIS, breaking some of the tests.
    long preparedAt = System.currentTimeMillis() + preparedAtOffsetMillis;

    Put put =
        Put.newBuilder()
            .namespace(namespace)
            .table(getImportedTableName())
            .partitionKey(createPartitionKey(0))
            .value(createBalanceColumn(INITIAL_BALANCE))
            .value(TextColumn.of(Attribute.ID, ANY_ID_1))
            .value(IntColumn.of(Attribute.STATE, recordState.get()))
            .value(IntColumn.of(Attribute.VERSION, 1))
            .value(BigIntColumn.of(Attribute.PREPARED_AT, preparedAt))
            .value(TextColumn.ofNull(Attribute.BEFORE_ID))
            .value(IntColumn.ofNull(Attribute.BEFORE_STATE))
            .value(IntColumn.of(Attribute.BEFORE_VERSION, 0))
            .value(BigIntColumn.ofNull(Attribute.BEFORE_PREPARED_AT))
            .value(BigIntColumn.ofNull(Attribute.BEFORE_COMMITTED_AT))
            .value(createBalanceColumn(INITIAL_BALANCE).copyWith(Attribute.BEFORE_PREFIX + BALANCE))
            .build();

    // When using Oracle, a RetriableExecutionException may occur even without any conflicts. So, we
    // retry the put operation in such a case.
    while (true) {
      try {
        originalStorage.put(put);
        break;
      } catch (RetriableExecutionException e) {
        // retry
      }
    }

    if (coordinatorState == null) {
      return;
    }
    CoordinatorStateAccessor.State state =
        new CoordinatorStateAccessor.State(ANY_ID_1, coordinatorState, System.currentTimeMillis());
    coordinator.putState(state);
  }

  private void createStorageTable() throws ExecutionException {
    Map<String, String> options = getCreationOptions();
    admin.createNamespace(this.namespace, true, options);
    admin.createTable(
        namespace,
        TABLE,
        TableMetadata.newBuilder()
            .addColumn(ACCOUNT_ID, DataType.INT)
            .addColumn(BALANCE, DataType.INT)
            .addPartitionKey(ACCOUNT_ID)
            .build(),
        true,
        options);
  }

  private void importTable() throws ExecutionException {
    Map<String, String> options = new HashMap<>(getCreationOptions());
    consensusCommitAdmin.importTable(namespace, TABLE, options);
  }

  private Get prepareGet(int id) {
    return Get.newBuilder()
        .namespace(namespace)
        .table(getImportedTableName())
        .partitionKey(createPartitionKey(id))
        .consistency(Consistency.LINEARIZABLE)
        .build();
  }

  private List<Get> prepareGets() {
    List<Get> gets = new ArrayList<>();
    IntStream.range(0, NUM_ACCOUNTS).forEach(i -> gets.add(prepareGet(i)));
    return gets;
  }

  private Scan prepareScanAll() {
    return Scan.newBuilder()
        .namespace(namespace)
        .table(getImportedTableName())
        .all()
        .consistency(Consistency.LINEARIZABLE)
        .build();
  }

  private Put preparePut(int id) {
    return Put.newBuilder()
        .namespace(namespace)
        .table(getImportedTableName())
        .partitionKey(createPartitionKey(id))
        .consistency(Consistency.LINEARIZABLE)
        .build();
  }

  private Put preparePut(int id, int balance) {
    return Put.newBuilder()
        .namespace(namespace)
        .table(getImportedTableName())
        .partitionKey(createPartitionKey(id))
        .value(createBalanceColumn(balance))
        .consistency(Consistency.LINEARIZABLE)
        .build();
  }

  private List<Put> preparePuts() {
    List<Put> puts = new ArrayList<>();
    IntStream.range(0, NUM_ACCOUNTS).forEach(i -> puts.add(preparePut(i)));
    return puts;
  }

  private Delete prepareDelete(int id) {
    return Delete.newBuilder()
        .namespace(namespace)
        .table(getImportedTableName())
        .partitionKey(createPartitionKey(id))
        .consistency(Consistency.LINEARIZABLE)
        .build();
  }

  private List<Delete> prepareDeletes() {
    List<Delete> deletes = new ArrayList<>();
    IntStream.range(0, NUM_ACCOUNTS).forEach(i -> deletes.add(prepareDelete(i)));
    return deletes;
  }

  protected Key createPartitionKey(int id) {
    return Key.ofInt(ACCOUNT_ID, id);
  }

  protected Column<?> createBalanceColumn(int balance) {
    return IntColumn.of(BALANCE, balance);
  }

  protected int getBalance(Result result) {
    assertThat(result.getColumns()).containsKey(BALANCE);
    assertThat(result.getColumns().get(BALANCE).hasNullValue()).isFalse();
    return result.getColumns().get(BALANCE).getIntValue();
  }

  /**
   * Asserts that no transaction metadata is stored for the record, as for a record that no
   * transaction has written since the table was imported.
   *
   * @param storage the storage to read the record with
   * @param id the account ID of the record
   * @throws ExecutionException if reading the record fails
   */
  protected void assertTransactionMetadataNotStored(DistributedStorage storage, int id)
      throws ExecutionException {
    Optional<Result> result =
        storage.get(
            Get.newBuilder()
                .namespace(namespace)
                .table(TABLE)
                .partitionKey(createPartitionKey(id))
                .build());
    assertThat(result).isPresent();
    for (String columnName : result.get().getContainedColumnNames()) {
      if (columnName.equals(ACCOUNT_ID) || columnName.equals(BALANCE)) {
        continue;
      }
      assertThat(result.get().isNull(columnName)).describedAs(columnName).isTrue();
    }
  }

  private void rollBackPreparedRecordByLazyRecovery() throws Exception {
    prepareImportedTableAndPreparedRecordWithNullAndCoordinatorStateRecord(
        TransactionState.PREPARED, 0, TransactionState.ABORTED);
    DistributedTransaction transaction = manager.begin();
    Optional<Result> result = transaction.get(prepareGet(0));
    transaction.commit();

    // Wait for the recovery to complete
    ((ConsensusCommit) transaction).waitForRecoveryCompletion();

    assertThat(result).isPresent();
    assertThat(getBalance(result.get())).isEqualTo(INITIAL_BALANCE);
    verify(recovery).rollbackRecord(any(Selection.class), any(TransactionResult.class));
  }

  private DistributedTransaction prepareTransfer(int fromId, int toId, int amount)
      throws TransactionException {
    DistributedTransaction transaction = manager.begin();

    List<Get> gets = prepareGets();
    Optional<Result> fromResult = transaction.get(gets.get(fromId));
    assertThat(fromResult).isPresent();
    int fromBalance = getBalance(fromResult.get()) - amount;
    Optional<Result> toResult = transaction.get(gets.get(toId));
    assertThat(toResult).isPresent();
    int toBalance = getBalance(toResult.get()) + amount;

    List<Put> puts = preparePuts();
    Put fromPut = Put.newBuilder(puts.get(fromId)).value(createBalanceColumn(fromBalance)).build();
    Put toPut = Put.newBuilder(puts.get(toId)).value(createBalanceColumn(toBalance)).build();
    transaction.put(fromPut);
    transaction.put(toPut);

    return transaction;
  }

  private DistributedTransaction prepareDeletes(int one, int another) throws TransactionException {
    DistributedTransaction transaction = manager.begin();

    List<Get> gets = prepareGets();
    transaction.get(gets.get(one));
    transaction.get(gets.get(another));

    List<Delete> deletes = prepareDeletes();
    transaction.delete(deletes.get(one));
    transaction.delete(deletes.get(another));

    return transaction;
  }

  @Test
  public void get_GetGivenForCommittedRecord_ShouldReturnRecord() throws Exception {
    // Arrange
    prepareImportedTableAndRecords();
    DistributedTransaction transaction = manager.begin();
    Get get = prepareGet(0);

    // Act
    Optional<Result> result = transaction.get(get);
    transaction.commit();

    // Assert
    assertThat(result.isPresent()).isTrue();
    Assertions.assertThat(
            ((TransactionResult) ((FilteredResult) result.get()).getOriginalResult()).getState())
        .isEqualTo(TransactionState.COMMITTED);
  }

  @Test
  public void get_CalledTwice_ShouldReturnFromSnapshotInSecondTime() throws Exception {
    // Arrange
    prepareImportedTableAndRecords();
    DistributedTransaction transaction = manager.begin();
    Get get = prepareGet(0);

    // Act
    Optional<Result> result1 = transaction.get(get);
    Optional<Result> result2 = transaction.get(get);
    transaction.commit();

    // Assert
    verify(storage).get(any(Get.class));
    assertThat(result1).isEqualTo(result2);
  }

  @Test
  public void scanAll_ScanAllGivenForCommittedRecord_ShouldReturnRecord() throws Exception {
    // Arrange
    prepareImportedTableAndRecords();
    DistributedTransaction transaction = manager.begin();
    Scan scanAll = Scan.newBuilder(prepareScanAll()).limit(1).build();

    // Act
    List<Result> results = transaction.scan(scanAll);
    transaction.commit();

    // Assert
    assertThat(results.size()).isEqualTo(1);
    Assertions.assertThat(
            ((TransactionResult) ((FilteredResult) results.get(0)).getOriginalResult()).getState())
        .isEqualTo(TransactionState.COMMITTED);
  }

  private void selection_SelectionGivenForPreparedWhenCoordinatorStateCommitted_ShouldRollforward(
      Selection s) throws Exception {
    // Arrange
    long preparedAtOffsetMillis = 0;
    prepareImportedTableAndPreparedRecordWithNullAndCoordinatorStateRecord(
        TransactionState.PREPARED, preparedAtOffsetMillis, TransactionState.COMMITTED);
    DistributedTransaction transaction = manager.begin();

    // Act
    TransactionResult result;
    if (s instanceof Get) {
      Optional<Result> r = transaction.get((Get) s);
      assertThat(r).isPresent();
      result = (TransactionResult) ((FilteredResult) r.get()).getOriginalResult();
    } else {
      List<Result> results = transaction.scan((Scan) s);
      assertThat(results.size()).isEqualTo(1);
      result = (TransactionResult) ((FilteredResult) results.get(0)).getOriginalResult();
    }

    assertThat(result.getId()).isEqualTo(ANY_ID_1);
    Assertions.assertThat(result.getState()).isEqualTo(TransactionState.COMMITTED);
    assertThat(result.getVersion()).isEqualTo(1);
    assertThat(result.getCommittedAt()).isGreaterThan(0);

    transaction.commit();

    // Wait for the recovery to complete
    ((ConsensusCommit) transaction).waitForRecoveryCompletion();

    // Assert
    verify(recovery).tryRecover(any(Selection.class), any(TransactionResult.class), any());
    verify(recovery)
        .rollforwardRecord(any(Selection.class), any(TransactionResult.class), anyLong());
  }

  @Test
  public void get_GetGivenForPreparedWhenCoordinatorStateCommitted_ShouldRollforward()
      throws Exception {
    Get get = prepareGet(0);
    selection_SelectionGivenForPreparedWhenCoordinatorStateCommitted_ShouldRollforward(get);
  }

  @Test
  public void scanAll_ScanAllGivenForPreparedWhenCoordinatorStateCommitted_ShouldRollforward()
      throws Exception {
    Scan scanAll = prepareScanAll();
    selection_SelectionGivenForPreparedWhenCoordinatorStateCommitted_ShouldRollforward(scanAll);
  }

  private void selection_SelectionGivenForPreparedWhenCoordinatorStateAborted_ShouldRollback(
      Selection s) throws Exception {
    // Arrange
    long preparedAtOffsetMillis = 0;
    prepareImportedTableAndPreparedRecordWithNullAndCoordinatorStateRecord(
        TransactionState.PREPARED, preparedAtOffsetMillis, TransactionState.ABORTED);
    DistributedTransaction transaction = manager.begin();

    // Act
    TransactionResult result;
    if (s instanceof Get) {
      Optional<Result> r = transaction.get((Get) s);
      assertThat(r).isPresent();
      result = (TransactionResult) ((FilteredResult) r.get()).getOriginalResult();
    } else {
      List<Result> results = transaction.scan((Scan) s);
      assertThat(results.size()).isEqualTo(1);
      result = (TransactionResult) ((FilteredResult) results.get(0)).getOriginalResult();
    }

    assertThat(result.getId()).isNull();
    Assertions.assertThat(result.getState()).isEqualTo(TransactionState.COMMITTED);
    assertThat(result.getVersion()).isEqualTo(0);
    assertThat(result.getCommittedAt()).isEqualTo(0);

    transaction.commit();

    // Wait for the recovery to complete
    ((ConsensusCommit) transaction).waitForRecoveryCompletion();

    // Assert
    verify(recovery).tryRecover(any(Selection.class), any(TransactionResult.class), any());
    verify(recovery).rollbackRecord(any(Selection.class), any(TransactionResult.class));
  }

  @Test
  public void get_GetGivenForPreparedWhenCoordinatorStateAborted_ShouldRollback() throws Exception {
    Get get = prepareGet(0);
    selection_SelectionGivenForPreparedWhenCoordinatorStateAborted_ShouldRollback(get);
  }

  @Test
  public void scanAll_ScanAllGivenForPreparedWhenCoordinatorStateAborted_ShouldRollback()
      throws Exception {
    Scan scanAll = prepareScanAll();
    selection_SelectionGivenForPreparedWhenCoordinatorStateAborted_ShouldRollback(scanAll);
  }

  private void
      selection_SelectionGivenForPreparedWhenCoordinatorStateNotExistAndNotExpired_ShouldNotAbortTransaction(
          Selection s) throws Exception {
    // Arrange
    long preparedAtOffsetMillis = 0;
    prepareImportedTableAndPreparedRecordWithNullAndCoordinatorStateRecord(
        TransactionState.PREPARED, preparedAtOffsetMillis, null);
    DistributedTransaction transaction = manager.begin();

    // Act
    assertThatThrownBy(
            () -> {
              if (s instanceof Get) {
                transaction.get((Get) s);
              } else {
                transaction.scan((Scan) s);
              }
            })
        .isInstanceOf(UncommittedRecordException.class);

    transaction.rollback();

    // Assert
    verify(recovery, never()).tryRecover(any(Selection.class), any(TransactionResult.class), any());
    verify(recovery, never()).rollbackRecord(any(Selection.class), any(TransactionResult.class));
    verify(coordinator, never()).putState(any(CoordinatorStateAccessor.State.class));
  }

  @Test
  public void
      get_GetGivenForPreparedWhenCoordinatorStateNotExistAndNotExpired_ShouldNotAbortTransaction()
          throws Exception {
    Get get = prepareGet(0);
    selection_SelectionGivenForPreparedWhenCoordinatorStateNotExistAndNotExpired_ShouldNotAbortTransaction(
        get);
  }

  @Test
  public void
      scanAll_ScanAllGivenForPreparedWhenCoordinatorStateNotExistAndNotExpired_ShouldNotAbortTransaction()
          throws Exception {
    Scan scanAll = prepareScanAll();
    selection_SelectionGivenForPreparedWhenCoordinatorStateNotExistAndNotExpired_ShouldNotAbortTransaction(
        scanAll);
  }

  private void
      selection_SelectionGivenForPreparedWhenCoordinatorStateNotExistAndExpired_ShouldAbortTransaction(
          Selection s) throws Exception {
    // Arrange
    long preparedAtOffsetMillis = -RecoveryHandler.TRANSACTION_LIFETIME_MILLIS - 1;
    prepareImportedTableAndPreparedRecordWithNullAndCoordinatorStateRecord(
        TransactionState.PREPARED, preparedAtOffsetMillis, null);
    DistributedTransaction transaction = manager.begin();

    // Act
    TransactionResult result;
    if (s instanceof Get) {
      Optional<Result> r = transaction.get((Get) s);
      assertThat(r).isPresent();
      result = (TransactionResult) ((FilteredResult) r.get()).getOriginalResult();
    } else {
      List<Result> results = transaction.scan((Scan) s);
      assertThat(results.size()).isEqualTo(1);
      result = (TransactionResult) ((FilteredResult) results.get(0)).getOriginalResult();
    }

    assertThat(result.getId()).isNull();
    Assertions.assertThat(result.getState()).isEqualTo(TransactionState.COMMITTED);
    assertThat(result.getVersion()).isEqualTo(0);
    assertThat(result.getCommittedAt()).isEqualTo(0);

    transaction.commit();

    // Wait for the recovery to complete
    ((ConsensusCommit) transaction).waitForRecoveryCompletion();

    // Assert
    // With the default isolation, the read path aborts the expired transaction synchronously (its
    // ABORTED coordinator state is written) before returning the result, then rolls the record back
    // in the background. tryRecover() is not used on this path.
    verify(recovery).tryAbortExpiredTransaction(ANY_ID_1);
    verify(coordinator).forceAbort(ANY_ID_1);
    verify(recovery).rollbackRecord(any(Selection.class), any(TransactionResult.class));
    verify(recovery, never()).tryRecover(any(Selection.class), any(TransactionResult.class), any());
  }

  @Test
  public void get_GetGivenForPreparedWhenCoordinatorStateNotExistAndExpired_ShouldAbortTransaction()
      throws Exception {
    Get get = prepareGet(0);
    selection_SelectionGivenForPreparedWhenCoordinatorStateNotExistAndExpired_ShouldAbortTransaction(
        get);
  }

  @Test
  public void
      scanAll_ScanAllGivenForPreparedWhenCoordinatorStateNotExistAndExpired_ShouldAbortTransaction()
          throws Exception {
    Scan scanAll = prepareScanAll();
    selection_SelectionGivenForPreparedWhenCoordinatorStateNotExistAndExpired_ShouldAbortTransaction(
        scanAll);
  }

  private void selection_SelectionGivenForDeletedWhenCoordinatorStateCommitted_ShouldRollforward(
      Selection s) throws Exception {
    // Arrange
    long preparedAtOffsetMillis = 0;
    prepareImportedTableAndPreparedRecordWithNullAndCoordinatorStateRecord(
        TransactionState.DELETED, preparedAtOffsetMillis, TransactionState.COMMITTED);
    DistributedTransaction transaction = manager.begin();

    // Act
    if (s instanceof Get) {
      assertThat(transaction.get((Get) s).isPresent()).isFalse();
    } else {
      List<Result> results = transaction.scan((Scan) s);
      assertThat(results.size()).isEqualTo(0);
    }

    transaction.commit();

    // Wait for the recovery to complete
    ((ConsensusCommit) transaction).waitForRecoveryCompletion();

    // Assert
    verify(recovery).tryRecover(any(Selection.class), any(TransactionResult.class), any());
    verify(recovery)
        .rollforwardRecord(any(Selection.class), any(TransactionResult.class), anyLong());
  }

  @Test
  public void get_GetGivenForDeletedWhenCoordinatorStateCommitted_ShouldRollforward()
      throws Exception {
    Get get = prepareGet(0);
    selection_SelectionGivenForDeletedWhenCoordinatorStateCommitted_ShouldRollforward(get);
  }

  @Test
  public void scanAll_ScanAllGivenForDeletedWhenCoordinatorStateCommitted_ShouldRollforward()
      throws Exception {
    Scan scanAll = prepareScanAll();
    selection_SelectionGivenForDeletedWhenCoordinatorStateCommitted_ShouldRollforward(scanAll);
  }

  private void selection_SelectionGivenForDeletedWhenCoordinatorStateAborted_ShouldRollback(
      Selection s) throws Exception {
    // Arrange
    long preparedAtOffsetMillis = 0;
    prepareImportedTableAndPreparedRecordWithNullAndCoordinatorStateRecord(
        TransactionState.DELETED, preparedAtOffsetMillis, TransactionState.ABORTED);
    DistributedTransaction transaction = manager.begin();

    // Act
    TransactionResult result;
    if (s instanceof Get) {
      Optional<Result> r = transaction.get((Get) s);
      assertThat(r).isPresent();
      result = (TransactionResult) ((FilteredResult) r.get()).getOriginalResult();
    } else {
      List<Result> results = transaction.scan((Scan) s);
      assertThat(results.size()).isEqualTo(1);
      result = (TransactionResult) ((FilteredResult) results.get(0)).getOriginalResult();
    }

    assertThat(result.getId()).isNull();
    Assertions.assertThat(result.getState()).isEqualTo(TransactionState.COMMITTED);
    assertThat(result.getVersion()).isEqualTo(0);
    assertThat(result.getCommittedAt()).isEqualTo(0);

    transaction.commit();

    // Wait for the recovery to complete
    ((ConsensusCommit) transaction).waitForRecoveryCompletion();

    // Assert
    verify(recovery).tryRecover(any(Selection.class), any(TransactionResult.class), any());
    verify(recovery).rollbackRecord(any(Selection.class), any(TransactionResult.class));
  }

  @Test
  public void get_GetGivenForDeletedWhenCoordinatorStateAborted_ShouldRollback() throws Exception {
    Get get = prepareGet(0);
    selection_SelectionGivenForDeletedWhenCoordinatorStateAborted_ShouldRollback(get);
  }

  @Test
  public void scanAll_ScanAllGivenForDeletedWhenCoordinatorStateAborted_ShouldRollback()
      throws Exception {
    Scan scanAll = prepareScanAll();
    selection_SelectionGivenForDeletedWhenCoordinatorStateAborted_ShouldRollback(scanAll);
  }

  private void
      selection_SelectionGivenForDeletedWhenCoordinatorStateNotExistAndNotExpired_ShouldNotAbortTransaction(
          Selection s) throws Exception {
    // Arrange
    long preparedAtOffsetMillis = 0;
    prepareImportedTableAndPreparedRecordWithNullAndCoordinatorStateRecord(
        TransactionState.DELETED, preparedAtOffsetMillis, null);
    DistributedTransaction transaction = manager.begin();

    // Act
    assertThatThrownBy(
            () -> {
              if (s instanceof Get) {
                transaction.get((Get) s);
              } else {
                transaction.scan((Scan) s);
              }
            })
        .isInstanceOf(UncommittedRecordException.class);

    transaction.rollback();

    // Assert
    verify(recovery, never()).tryRecover(any(Selection.class), any(TransactionResult.class), any());
    verify(recovery, never()).rollbackRecord(any(Selection.class), any(TransactionResult.class));
    verify(coordinator, never()).putState(any(CoordinatorStateAccessor.State.class));
  }

  @Test
  public void
      get_GetGivenForDeletedWhenCoordinatorStateNotExistAndNotExpired_ShouldNotAbortTransaction()
          throws Exception {
    Get get = prepareGet(0);
    selection_SelectionGivenForDeletedWhenCoordinatorStateNotExistAndNotExpired_ShouldNotAbortTransaction(
        get);
  }

  @Test
  public void
      scanAll_ScanAllGivenForDeletedWhenCoordinatorStateNotExistAndNotExpired_ShouldNotAbortTransaction()
          throws Exception {
    Scan scanAll = prepareScanAll();
    selection_SelectionGivenForDeletedWhenCoordinatorStateNotExistAndNotExpired_ShouldNotAbortTransaction(
        scanAll);
  }

  private void
      selection_SelectionGivenForDeletedWhenCoordinatorStateNotExistAndExpired_ShouldAbortTransaction(
          Selection s) throws Exception {
    // Arrange
    long preparedAtOffsetMillis = -RecoveryHandler.TRANSACTION_LIFETIME_MILLIS - 1;
    prepareImportedTableAndPreparedRecordWithNullAndCoordinatorStateRecord(
        TransactionState.DELETED, preparedAtOffsetMillis, null);
    DistributedTransaction transaction = manager.begin();

    // Act
    TransactionResult result;
    if (s instanceof Get) {
      Optional<Result> r = transaction.get((Get) s);
      assertThat(r).isPresent();
      result = (TransactionResult) ((FilteredResult) r.get()).getOriginalResult();
    } else {
      List<Result> results = transaction.scan((Scan) s);
      assertThat(results.size()).isEqualTo(1);
      result = (TransactionResult) ((FilteredResult) results.get(0)).getOriginalResult();
    }

    assertThat(result.getId()).isNull();
    Assertions.assertThat(result.getState()).isEqualTo(TransactionState.COMMITTED);
    assertThat(result.getVersion()).isEqualTo(0);
    assertThat(result.getCommittedAt()).isEqualTo(0);

    transaction.commit();

    // Wait for the recovery to complete
    ((ConsensusCommit) transaction).waitForRecoveryCompletion();

    // Assert
    // With the default isolation, the read path aborts the expired transaction synchronously (its
    // ABORTED coordinator state is written) before returning the result, then rolls the record back
    // in the background. tryRecover() is not used on this path.
    verify(recovery).tryAbortExpiredTransaction(ANY_ID_1);
    verify(coordinator).forceAbort(ANY_ID_1);
    verify(recovery).rollbackRecord(any(Selection.class), any(TransactionResult.class));
    verify(recovery, never()).tryRecover(any(Selection.class), any(TransactionResult.class), any());
  }

  @Test
  public void get_GetGivenForDeletedWhenCoordinatorStateNotExistAndExpired_ShouldAbortTransaction()
      throws Exception {
    Get get = prepareGet(0);
    selection_SelectionGivenForDeletedWhenCoordinatorStateNotExistAndExpired_ShouldAbortTransaction(
        get);
  }

  @Test
  public void
      scanAll_ScanAllGivenForDeletedWhenCoordinatorStateNotExistAndExpired_ShouldAbortTransaction()
          throws Exception {
    Scan scanAll = prepareScanAll();
    selection_SelectionGivenForDeletedWhenCoordinatorStateNotExistAndExpired_ShouldAbortTransaction(
        scanAll);
  }

  @Test
  public void putAndCommit_PutGivenForExistingAfterRead_ShouldUpdateRecord() throws Exception {
    // Arrange
    prepareImportedTableAndRecords();
    Get get = prepareGet(0);
    DistributedTransaction transaction = manager.begin();

    // Act
    Optional<Result> result = transaction.get(get);
    assertThat(result).isPresent();
    int expected = getBalance(result.get()) + 100;
    Put put = preparePut(0, expected);
    transaction.put(put);
    transaction.commit();

    // Assert
    DistributedTransaction another = manager.begin();
    Optional<Result> r = another.get(get);
    another.commit();

    assertThat(r).isPresent();
    TransactionResult actual = (TransactionResult) ((FilteredResult) r.get()).getOriginalResult();
    assertThat(getBalance(actual)).isEqualTo(expected);
    Assertions.assertThat(actual.getState()).isEqualTo(TransactionState.COMMITTED);
    assertThat(actual.getVersion()).isEqualTo(1);
  }

  @Test
  public void putAndCommit_PutWithImplicitPreReadEnabledGivenForExisting_ShouldUpdateRecord()
      throws Exception {
    // Arrange
    prepareImportedTableAndRecords();

    DistributedTransaction transaction = manager.begin();

    // Act
    int expected = INITIAL_BALANCE + 100;
    Put put = Put.newBuilder(preparePut(0, expected)).enableImplicitPreRead().build();
    transaction.put(put);
    transaction.commit();

    // Assert
    DistributedTransaction another = manager.begin();
    Optional<Result> r = another.get(prepareGet(0));
    another.commit();

    assertThat(r).isPresent();
    TransactionResult actual = (TransactionResult) ((FilteredResult) r.get()).getOriginalResult();
    assertThat(getBalance(actual)).isEqualTo(expected);
    Assertions.assertThat(actual.getState()).isEqualTo(TransactionState.COMMITTED);
    assertThat(actual.getVersion()).isEqualTo(1);
  }

  @Test
  public void putAndCommit_GetsAndPutsGiven_ShouldCommitProperly() throws Exception {
    // Arrange
    prepareImportedTableAndRecords();

    List<Get> gets = prepareGets();

    int amount = 100;
    int fromBalance = INITIAL_BALANCE - amount;
    int toBalance = INITIAL_BALANCE + amount;
    int from = 0;
    int to = 1;

    // Act
    prepareTransfer(from, to, amount).commit();

    // Assert
    DistributedTransaction another = manager.begin();
    Optional<Result> fromResult = another.get(gets.get(from));
    assertThat(fromResult).isPresent();
    assertThat(fromResult.get().getColumns()).containsKey(BALANCE);
    assertThat(getBalance(fromResult.get())).isEqualTo(fromBalance);
    Optional<Result> toResult = another.get(gets.get(to));
    assertThat(toResult).isPresent();
    assertThat(toResult.get().getColumns()).containsKey(BALANCE);
    assertThat(getBalance(toResult.get())).isEqualTo(toBalance);
    another.commit();
  }

  @Test
  public void commit_NonConflictingDeletesGivenForExisting_ShouldCommitBoth() throws Exception {
    // Arrange
    int account1 = 0;
    int account2 = 1;
    int account3 = 2;
    int account4 = 3;

    prepareImportedTableAndRecords();

    DistributedTransaction transaction = prepareDeletes(account1, account2);

    // Act
    assertThatCode(() -> prepareDeletes(account3, account4).commit()).doesNotThrowAnyException();

    assertThatCode(transaction::commit).doesNotThrowAnyException();

    // Assert
    List<Get> gets = prepareGets();
    DistributedTransaction another = manager.begin();
    assertThat(another.get(gets.get(account1)).isPresent()).isFalse();
    assertThat(another.get(gets.get(account2)).isPresent()).isFalse();
    assertThat(another.get(gets.get(account3)).isPresent()).isFalse();
    assertThat(another.get(gets.get(account4)).isPresent()).isFalse();
    another.commit();
  }

  @Test
  public void commit_DeleteGivenForExistingAfterRead_ShouldDeleteRecord() throws Exception {
    // Arrange
    prepareImportedTableAndRecords();
    Get get = prepareGet(0);
    Delete delete = prepareDelete(0);
    DistributedTransaction transaction = manager.begin();

    // Act
    Optional<Result> result = transaction.get(get);
    transaction.delete(delete);
    transaction.commit();

    // Assert
    assertThat(result.isPresent()).isTrue();
    DistributedTransaction another = manager.begin();
    assertThat(another.get(get).isPresent()).isFalse();
    another.commit();
  }

  @Test
  public void commit_DeleteGivenForExistingAfterReadWithOnePhaseCommit_ShouldDeleteRecord()
      throws Exception {
    if (isGroupCommitEnabled()) {
      // Enabling both one-phase commit and group commit is not supported
      return;
    }

    // Arrange
    prepareImportedTableAndRecords();
    ConsensusCommitManager onePhaseCommitManager =
        createConsensusCommitManager(Isolation.SNAPSHOT, true);
    DistributedTransaction transaction = onePhaseCommitManager.begin();

    // Act
    Optional<Result> result = transaction.get(prepareGet(0));
    transaction.delete(prepareDelete(0));
    transaction.commit();

    // Assert
    assertThat(result).isPresent();
    DistributedTransaction another = onePhaseCommitManager.begin();
    assertThat(another.get(prepareGet(0))).isEmpty();
    another.commit();
    assertThat(
            originalStorage.get(
                Get.newBuilder()
                    .namespace(namespace)
                    .table(TABLE)
                    .partitionKey(createPartitionKey(0))
                    .build()))
        .isEmpty();
  }

  @Test
  public void putAndCommit_PutGivenForRecordRolledBackByLazyRecovery_ShouldUpdateRecord()
      throws Exception {
    // Arrange
    rollBackPreparedRecordByLazyRecovery();
    assertTransactionMetadataNotStored(originalStorage, 0);

    // Act
    DistributedTransaction transaction = manager.begin();
    Optional<Result> result = transaction.get(prepareGet(0));
    assertThat(result).isPresent();
    assertThat(getBalance(result.get())).isEqualTo(INITIAL_BALANCE);
    int expected = INITIAL_BALANCE + 100;
    transaction.put(preparePut(0, expected));
    transaction.commit();

    // Assert
    DistributedTransaction another = manager.begin();
    Optional<Result> r = another.get(prepareGet(0));
    another.commit();
    assertThat(r).isPresent();
    assertThat(getBalance(r.get())).isEqualTo(expected);
  }

  @Test
  public void deleteAndCommit_DeleteGivenForRecordRolledBackByLazyRecovery_ShouldDeleteRecord()
      throws Exception {
    // Arrange
    rollBackPreparedRecordByLazyRecovery();
    assertTransactionMetadataNotStored(originalStorage, 0);

    // Act
    DistributedTransaction transaction = manager.begin();
    assertThat(transaction.get(prepareGet(0))).isPresent();
    transaction.delete(prepareDelete(0));
    transaction.commit();

    // Assert
    DistributedTransaction another = manager.begin();
    assertThat(another.get(prepareGet(0))).isEmpty();
    another.commit();
  }

  @Test
  public void putAndCommit_PutGivenForRecordRolledBackAfterCommitConflict_ShouldUpdateRecord()
      throws Exception {
    // Arrange
    prepareImportedTableAndRecords();
    DistributedTransaction transaction = manager.begin();
    assertThat(transaction.get(prepareGet(0))).isPresent();
    transaction.put(preparePut(0, INITIAL_BALANCE + 100));

    // Abort the transaction so that writing its COMMITTED state conflicts, which rolls back the
    // prepared record
    coordinator.forceAbort(transaction.getId());
    assertThatThrownBy(transaction::commit).isInstanceOf(CommitConflictException.class);
    assertTransactionMetadataNotStored(originalStorage, 0);

    // Act
    DistributedTransaction another = manager.begin();
    Optional<Result> result = another.get(prepareGet(0));
    assertThat(result).isPresent();
    assertThat(getBalance(result.get())).isEqualTo(INITIAL_BALANCE);
    int expected = INITIAL_BALANCE + 200;
    another.put(preparePut(0, expected));
    another.commit();

    // Assert
    DistributedTransaction third = manager.begin();
    Optional<Result> r = third.get(prepareGet(0));
    third.commit();
    assertThat(r).isPresent();
    assertThat(getBalance(r.get())).isEqualTo(expected);
  }

  @Test
  public void
      putAndCommit_PutGivenForRecordDeletedByAnotherTransactionAfterRead_ShouldThrowCommitConflictException()
          throws Exception {
    // Arrange
    prepareImportedTableAndRecords();
    DistributedTransaction transaction = manager.begin();
    assertThat(transaction.get(prepareGet(0))).isPresent();

    DistributedTransaction another = manager.begin();
    assertThat(another.get(prepareGet(0))).isPresent();
    another.delete(prepareDelete(0));
    another.commit();

    // Act
    transaction.put(preparePut(0, INITIAL_BALANCE + 100));
    assertThatThrownBy(transaction::commit).isInstanceOf(CommitConflictException.class);

    // Assert
    DistributedTransaction third = manager.begin();
    assertThat(third.get(prepareGet(0))).isEmpty();
    third.commit();
    assertThat(
            originalStorage.get(
                Get.newBuilder()
                    .namespace(namespace)
                    .table(TABLE)
                    .partitionKey(createPartitionKey(0))
                    .build()))
        .isEmpty();
  }

  @Test
  public void
      deleteAndCommit_DeleteGivenForRecordDeletedByAnotherTransactionAfterRead_ShouldThrowCommitConflictException()
          throws Exception {
    // Arrange
    prepareImportedTableAndRecords();
    DistributedTransaction transaction = manager.begin();
    assertThat(transaction.get(prepareGet(0))).isPresent();

    DistributedTransaction another = manager.begin();
    assertThat(another.get(prepareGet(0))).isPresent();
    another.delete(prepareDelete(0));
    another.commit();

    // Act
    transaction.delete(prepareDelete(0));
    assertThatThrownBy(transaction::commit).isInstanceOf(CommitConflictException.class);

    // Assert
    DistributedTransaction third = manager.begin();
    assertThat(third.get(prepareGet(0))).isEmpty();
    third.commit();
    assertThat(
            originalStorage.get(
                Get.newBuilder()
                    .namespace(namespace)
                    .table(TABLE)
                    .partitionKey(createPartitionKey(0))
                    .build()))
        .isEmpty();
  }

  @Test
  public void
      putAndCommit_PutGivenForRecordUpdatedByAnotherTransactionAfterRead_ShouldThrowCommitConflictException()
          throws Exception {
    // Arrange
    prepareImportedTableAndRecords();
    DistributedTransaction transaction = manager.begin();
    assertThat(transaction.get(prepareGet(0))).isPresent();

    int expected = INITIAL_BALANCE + 200;
    DistributedTransaction another = manager.begin();
    assertThat(another.get(prepareGet(0))).isPresent();
    another.put(preparePut(0, expected));
    another.commit();

    // Act
    transaction.put(preparePut(0, INITIAL_BALANCE + 100));
    assertThatThrownBy(transaction::commit).isInstanceOf(CommitConflictException.class);

    // Assert
    DistributedTransaction third = manager.begin();
    Optional<Result> r = third.get(prepareGet(0));
    third.commit();
    assertThat(r).isPresent();
    assertThat(getBalance(r.get())).isEqualTo(expected);
  }
}

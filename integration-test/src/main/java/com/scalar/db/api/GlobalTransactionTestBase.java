package com.scalar.db.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.scalar.db.common.CoreError;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.transaction.CommitConflictException;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.UnsatisfiedConditionException;
import com.scalar.db.io.DataType;
import com.scalar.db.io.Key;
import com.scalar.db.service.TransactionFactory;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Integration-test corpus for the {@link GlobalTransactionManager} / {@link GlobalTransaction} /
 * {@link BranchTransaction} API, exercised against a real storage.
 *
 * <p>Most tests drive a global transaction spanning <b>two branches</b>: begin the overall
 * transaction on {@link #manager1}, join a branch on {@link #manager1} and another on {@link
 * #manager2} (both keyed by {@link GlobalTransaction#getId()}), run CRUD through each branch on a
 * distinct record, then drive the outcome atomically across both branches with {@link
 * GlobalTransaction#commit()} / {@link GlobalTransaction#rollback()}.
 *
 * <p>The rest pin the branch lifecycle contract that {@link
 * BranchTransaction#end(BranchTransaction.Status)} states: which repeat calls are refused and which
 * are quiet, that a scanner must be closed before a branch is ended successfully, and that an ended
 * branch takes no further CRUD. Those rules are what the idioms published on {@link
 * BranchTransaction} rely on, so they belong here rather than only in the unit tests of the
 * backings this repository ships — every implementation of the API owes them to its callers.
 *
 * <p>{@link #manager1} and {@link #manager2} may be the same instance or two distinct instances,
 * depending on the backing the subclass wires in {@link #setUpManagers()}: a two-phase-commit
 * backing coordinates two participants across two managers, whereas a single-phase (fully-shared)
 * backing serves both branches from one underlying transaction on a single manager. Either way,
 * both branches join the same global transaction and are committed/rolled back as a whole.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class GlobalTransactionTestBase {
  private static final Logger logger = LoggerFactory.getLogger(GlobalTransactionTestBase.class);

  protected static final String NAMESPACE_BASE_NAME = "int_test_";
  protected static final String TABLE = "tbl";
  protected static final String ACCOUNT_ID = "account_id";
  protected static final String ACCOUNT_TYPE = "account_type";
  protected static final String BALANCE = "balance";
  protected static final String SOME_COLUMN = "some_column";
  protected static final int INITIAL_BALANCE = 1000;

  protected DistributedTransactionAdmin admin;
  protected GlobalTransactionManager manager1;
  protected GlobalTransactionManager manager2;
  protected String namespace;

  @BeforeAll
  public void beforeAll() throws Exception {
    String testName = getTestName();
    initialize(testName);
    Properties properties = getProperties(testName);
    TransactionFactory factory = TransactionFactory.create(properties);
    admin = factory.getTransactionAdmin();
    namespace = getNamespaceBaseName() + testName;
    createTables();
    setUpManagers();
  }

  protected void initialize(String testName) throws Exception {}

  protected abstract String getTestName();

  protected abstract Properties getProperties(String testName);

  /**
   * Sets up {@link #manager1} and {@link #manager2}. The two must be able to participate in the
   * same global transaction: a branch begun on {@link #manager2} joins a transaction begun on
   * {@link #manager1}, and both are driven by the same {@link GlobalTransaction#commit()} / {@link
   * GlobalTransaction#rollback()}. They may be the same instance (single-phase backing) or two
   * distinct instances sharing a coordinator (two-phase-commit backing).
   *
   * @throws Exception if an error occurs
   */
  protected abstract void setUpManagers() throws Exception;

  /**
   * Releases the resources set up in {@link #setUpManagers()}.
   *
   * @throws Exception if an error occurs
   */
  protected abstract void tearDownManagers() throws Exception;

  protected String getNamespaceBaseName() {
    return NAMESPACE_BASE_NAME;
  }

  protected TableMetadata getTableMetadata() {
    return TableMetadata.newBuilder()
        .addColumn(ACCOUNT_ID, DataType.INT)
        .addColumn(ACCOUNT_TYPE, DataType.INT)
        .addColumn(BALANCE, DataType.INT)
        .addColumn(SOME_COLUMN, DataType.INT)
        .addPartitionKey(ACCOUNT_ID)
        .addClusteringKey(ACCOUNT_TYPE)
        .build();
  }

  private void createTables() throws ExecutionException {
    Map<String, String> options = getCreationOptions();
    admin.createCoordinatorTables(true, options);
    admin.createNamespace(namespace, true, options);
    admin.createTable(namespace, TABLE, getTableMetadata(), true, options);
  }

  protected Map<String, String> getCreationOptions() {
    return Collections.emptyMap();
  }

  @BeforeEach
  public void setUp() throws Exception {
    truncateTable(namespace, TABLE);
    truncateCoordinatorTables();
  }

  protected void truncateTable(String namespace, String table) throws ExecutionException {
    admin.truncateTable(namespace, table);
  }

  protected void truncateCoordinatorTables() throws ExecutionException {
    admin.truncateCoordinatorTables();
  }

  @AfterAll
  public void afterAll() throws Exception {
    try {
      dropTables();
    } catch (Exception e) {
      logger.warn("Failed to drop tables", e);
    }

    try {
      if (admin != null) {
        admin.close();
      }
    } catch (Exception e) {
      logger.warn("Failed to close admin", e);
    }

    try {
      tearDownManagers();
    } catch (Exception e) {
      logger.warn("Failed to tear down managers", e);
    }
  }

  private void dropTables() throws ExecutionException {
    admin.dropTable(namespace, TABLE);
    admin.dropNamespace(namespace);
    admin.dropCoordinatorTables();
  }

  @Test
  public void commit_PutsOnTwoBranches_ShouldPersistBothRecords() throws TransactionException {
    // Act: one global transaction with two branches on two managers, each writing a distinct
    // record.
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    branch1.put(preparePut(0, 0, 100));
    branch2.put(preparePut(1, 1, 200));
    branch1.end(BranchTransaction.Status.SUCCESS);
    branch2.end(BranchTransaction.Status.SUCCESS);
    global.commit();

    // Assert: both branches' writes are committed atomically.
    Optional<Result> result1 = get(0, 0);
    Optional<Result> result2 = get(1, 1);
    assertThat(result1).isPresent();
    assertThat(result1.get().getInt(BALANCE)).isEqualTo(100);
    assertThat(result2).isPresent();
    assertThat(result2.get().getInt(BALANCE)).isEqualTo(200);
  }

  @Test
  public void commit_InsertsOnTwoBranches_ShouldStoreBothRecords() throws TransactionException {
    // Act
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    branch1.insert(prepareInsert(0, 0, 100));
    branch2.insert(prepareInsert(1, 1, 200));
    branch1.end(BranchTransaction.Status.SUCCESS);
    branch2.end(BranchTransaction.Status.SUCCESS);
    global.commit();

    // Assert
    assertThat(get(0, 0).get().getInt(BALANCE)).isEqualTo(100);
    assertThat(get(1, 1).get().getInt(BALANCE)).isEqualTo(200);
  }

  @Test
  public void commit_ReadModifyWriteOnTwoBranches_ShouldReflectBothUpdates()
      throws TransactionException {
    // Arrange
    putThenCommit(0, 0, INITIAL_BALANCE);
    putThenCommit(1, 1, INITIAL_BALANCE);

    // Act: each branch reads then updates its own record within the one global transaction.
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    int balance1 = branch1.get(prepareGet(0, 0)).get().getInt(BALANCE);
    int balance2 = branch2.get(prepareGet(1, 1)).get().getInt(BALANCE);
    branch1.put(preparePut(0, 0, balance1 + 100));
    branch2.put(preparePut(1, 1, balance2 + 200));
    branch1.end(BranchTransaction.Status.SUCCESS);
    branch2.end(BranchTransaction.Status.SUCCESS);
    global.commit();

    // Assert
    assertThat(get(0, 0).get().getInt(BALANCE)).isEqualTo(INITIAL_BALANCE + 100);
    assertThat(get(1, 1).get().getInt(BALANCE)).isEqualTo(INITIAL_BALANCE + 200);
  }

  @Test
  public void commit_DeletesOnTwoBranches_ShouldRemoveBothRecords() throws TransactionException {
    // Arrange
    putThenCommit(0, 0, INITIAL_BALANCE);
    putThenCommit(1, 1, INITIAL_BALANCE);

    // Act
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    branch1.delete(prepareDelete(0, 0));
    branch2.delete(prepareDelete(1, 1));
    branch1.end(BranchTransaction.Status.SUCCESS);
    branch2.end(BranchTransaction.Status.SUCCESS);
    global.commit();

    // Assert
    assertThat(get(0, 0)).isNotPresent();
    assertThat(get(1, 1)).isNotPresent();
  }

  @Test
  public void commit_OneBranchConflictsWithCommittedTransaction_ShouldRollBackBothBranches()
      throws TransactionException {
    // Arrange
    putThenCommit(0, 0, INITIAL_BALANCE);
    putThenCommit(1, 1, INITIAL_BALANCE);

    // Act: each branch reads then stages an update on its own record; then an independent
    // transaction commits a change to branch1's record after it was read, creating a write-write
    // conflict that must abort the global transaction at commit time.
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    int balance1 = branch1.get(prepareGet(0, 0)).get().getInt(BALANCE);
    int balance2 = branch2.get(prepareGet(1, 1)).get().getInt(BALANCE);
    branch1.put(preparePut(0, 0, balance1 + 100));
    branch2.put(preparePut(1, 1, balance2 + 200));
    branch1.end(BranchTransaction.Status.SUCCESS);
    branch2.end(BranchTransaction.Status.SUCCESS);

    GlobalTransaction interfering = manager1.begin();
    BranchTransaction interferingBranch = manager1.beginBranch(interfering.getId());
    int interferingBalance = interferingBranch.get(prepareGet(0, 0)).get().getInt(BALANCE);
    interferingBranch.put(preparePut(0, 0, interferingBalance + 1));
    interferingBranch.end(BranchTransaction.Status.SUCCESS);
    interfering.commit();

    // Assert: the commit fails as a conflict, and neither branch's staged write is durable — the
    // conflicting branch's record reflects only the interfering transaction, and the other
    // branch's staged write must be rolled back too (no partial commit).
    assertThatThrownBy(global::commit).isInstanceOf(CommitConflictException.class);
    assertThat(get(0, 0).get().getInt(BALANCE)).isEqualTo(INITIAL_BALANCE + 1);
    assertThat(get(1, 1).get().getInt(BALANCE)).isEqualTo(INITIAL_BALANCE);
  }

  @Test
  public void rollback_PutsOnTwoBranches_ShouldNotPersistEitherRecord()
      throws TransactionException {
    // Act
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    branch1.put(preparePut(0, 0, 100));
    branch2.put(preparePut(1, 1, 200));
    branch1.end(BranchTransaction.Status.FAILURE);
    branch2.end(BranchTransaction.Status.FAILURE);
    global.rollback();

    // Assert: neither branch's write persists.
    assertThat(get(0, 0)).isNotPresent();
    assertThat(get(1, 1)).isNotPresent();
  }

  @Test
  public void abort_PutsOnTwoBranches_ShouldNotPersistEitherRecord() throws TransactionException {
    // Act
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    branch1.put(preparePut(0, 0, 100));
    branch2.put(preparePut(1, 1, 200));
    // abort() is a default alias of rollback(), so this is a failure path.
    branch1.end(BranchTransaction.Status.FAILURE);
    branch2.end(BranchTransaction.Status.FAILURE);
    global.abort();

    // Assert
    assertThat(get(0, 0)).isNotPresent();
    assertThat(get(1, 1)).isNotPresent();
  }

  @Test
  public void beginReadOnly_GetsOnTwoBranches_ShouldReturnBothRecords()
      throws TransactionException {
    // Arrange
    putThenCommit(0, 0, 100);
    putThenCommit(1, 1, 200);

    // Act
    GlobalTransaction global = manager1.beginReadOnly();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    Optional<Result> result1 = branch1.get(prepareGet(0, 0));
    Optional<Result> result2 = branch2.get(prepareGet(1, 1));
    branch1.end(BranchTransaction.Status.SUCCESS);
    branch2.end(BranchTransaction.Status.SUCCESS);
    global.commit();

    // Assert
    assertThat(result1).isPresent();
    assertThat(result1.get().getInt(BALANCE)).isEqualTo(100);
    assertThat(result2).isPresent();
    assertThat(result2.get().getInt(BALANCE)).isEqualTo(200);
  }

  @Test
  public void beginBranch_ForTwoBranches_ShouldReturnBranchesKeyedByGlobalTransactionId()
      throws TransactionException {
    // Act
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());

    // Assert: every branch is keyed by the global transaction ID.
    assertThat(branch1.getGlobalTransactionId()).isEqualTo(global.getId());
    assertThat(branch2.getGlobalTransactionId()).isEqualTo(global.getId());
    branch1.end(BranchTransaction.Status.FAILURE);
    branch2.end(BranchTransaction.Status.FAILURE);
    global.rollback();
  }

  @Test
  public void
      rollback_WhenBranchEndedWithFailureLeavingScannerOpen_ShouldNotPersistAndShouldReleaseState()
          throws TransactionException {
    // Arrange
    putThenCommit(0, 0, INITIAL_BALANCE);
    putThenCommit(1, 1, INITIAL_BALANCE);

    // Act: branch1 opens a scanner and never closes it, then declares FAILURE. end(FAILURE) accepts
    // the open scanner, which is closed or discarded along with the transaction.
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    TransactionCrudOperable.Scanner scanner = branch1.getScanner(prepareScan(0));
    scanner.one();
    branch2.put(preparePut(1, 1, 999));

    branch1.end(BranchTransaction.Status.FAILURE);
    branch2.end(BranchTransaction.Status.FAILURE);
    global.rollback();

    // Assert: the unclosed scanner neither blocked the rollback nor left anything behind — the
    // staged write is gone and the rows are readable by an independent transaction.
    assertThat(get(1, 1).get().getInt(BALANCE)).isEqualTo(INITIAL_BALANCE);
    assertThat(get(0, 0).get().getInt(BALANCE)).isEqualTo(INITIAL_BALANCE);
  }

  @Test
  public void commit_AfterScannerCloseFailedInBranch_ShouldThrowIllegalStateException()
      throws TransactionException {
    // Arrange
    putThenCommit(1, 1, INITIAL_BALANCE);

    // Act: branch2 reads a record and updates it, so that the record can be prepared, and ends
    // successfully. branch1 then scans a partition and inserts a record into the scanned range
    // while the scanner is open, so closing the scanner fails. The failure is ignored.
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    assertThat(branch2.get(prepareGet(1, 1))).isPresent();
    branch2.put(preparePut(1, 1, 999));
    branch2.end(BranchTransaction.Status.SUCCESS);
    TransactionCrudOperable.Scanner scanner = branch1.getScanner(prepareScan(0));
    scanner.all();
    branch1.insert(prepareInsert(0, 0, 100));
    assertThatThrownBy(scanner::close).isInstanceOf(IllegalArgumentException.class);

    // Assert: SUCCESS is rejected on the failed branch and ends it with FAILURE all the same, so
    // the FAILURE that follows, as in the idioms, does nothing.
    assertThatThrownBy(() -> branch1.end(BranchTransaction.Status.SUCCESS))
        .isInstanceOf(IllegalStateException.class);
    branch1.end(BranchTransaction.Status.FAILURE);

    // The commit is rejected, and neither branch's write is persisted, including the record that
    // branch2 may have prepared before the commit was rejected.
    assertThatThrownBy(global::commit).isInstanceOf(IllegalStateException.class);
    assertThatCode(global::rollback).doesNotThrowAnyException();
    assertThat(get(0, 0)).isNotPresent();
    assertThat(get(1, 1).get().getInt(BALANCE)).isEqualTo(INITIAL_BALANCE);
  }

  @Test
  public void commit_AfterBranchEndedWithFailure_ShouldThrowIllegalStateException()
      throws TransactionException {
    // Arrange
    putThenCommit(1, 1, INITIAL_BALANCE);

    // Act: no operation fails. branch1 ends with FAILURE only because its owner decided so.
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    assertThat(branch2.get(prepareGet(1, 1))).isPresent();
    branch2.put(preparePut(1, 1, 999));
    branch2.end(BranchTransaction.Status.SUCCESS);
    branch1.put(preparePut(0, 0, 100));
    branch1.end(BranchTransaction.Status.FAILURE);

    // Assert: the commit is rejected, and neither branch's write is persisted.
    assertThatThrownBy(global::commit)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(CoreError.TRANSACTION_MARKED_AS_ROLLBACK_ONLY.buildCode());
    assertThatCode(global::rollback).doesNotThrowAnyException();
    assertThat(get(0, 0)).isNotPresent();
    assertThat(get(1, 1).get().getInt(BALANCE)).isEqualTo(INITIAL_BALANCE);
  }

  @Test
  public void get_AfterScannerCloseFailedInBranch_ShouldThrowIllegalStateException()
      throws TransactionException {
    // Act: the branch scans a partition and inserts a record into the scanned range while the
    // scanner is open, so closing the scanner fails.
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch = manager1.beginBranch(global.getId());
    TransactionCrudOperable.Scanner scanner = branch.getScanner(prepareScan(0));
    scanner.all();
    branch.insert(prepareInsert(0, 0, 100));
    assertThatThrownBy(scanner::close).isInstanceOf(IllegalArgumentException.class);

    // Assert: the branch takes no further CRUD after the failure.
    assertThatThrownBy(() -> branch.get(prepareGet(0, 0)))
        .isInstanceOf(IllegalStateException.class);
    branch.end(BranchTransaction.Status.FAILURE);
    global.rollback();
  }

  @Test
  public void commit_AfterUnsatisfiedConditionExceptionInBranch_ShouldPersistFollowingWrites()
      throws TransactionException {
    // Arrange
    putThenCommit(0, 0, INITIAL_BALANCE);

    // Act: the condition of the update is not satisfied. The branch goes on to write after that.
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    assertThatThrownBy(
            () ->
                branch1.update(
                    Update.newBuilder()
                        .namespace(namespace)
                        .table(TABLE)
                        .partitionKey(Key.ofInt(ACCOUNT_ID, 0))
                        .clusteringKey(Key.ofInt(ACCOUNT_TYPE, 0))
                        .intValue(BALANCE, 1)
                        .condition(
                            ConditionBuilder.updateIf(ConditionBuilder.column(BALANCE).isNullInt())
                                .build())
                        .build()))
        .isInstanceOf(UnsatisfiedConditionException.class);
    branch1.put(preparePut(0, 0, 100));
    branch2.put(preparePut(1, 1, 200));
    branch1.end(BranchTransaction.Status.SUCCESS);
    branch2.end(BranchTransaction.Status.SUCCESS);
    global.commit();

    // Assert: an unsatisfied condition leaves the transaction usable, so the writes are committed.
    assertThat(get(0, 0).get().getInt(BALANCE)).isEqualTo(100);
    assertThat(get(1, 1).get().getInt(BALANCE)).isEqualTo(200);
  }

  @Test
  public void end_WithSuccessTwice_ShouldThrowIllegalStateException() throws TransactionException {
    // Act
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch = manager1.beginBranch(global.getId());
    branch.end(BranchTransaction.Status.SUCCESS);

    // Assert: SUCCESS rejects a branch that has already been ended. The refusal changes nothing —
    // the branch stays ended with SUCCESS, so the transaction is still committable.
    assertThatThrownBy(() -> branch.end(BranchTransaction.Status.SUCCESS))
        .isInstanceOf(IllegalStateException.class);
    global.commit();
  }

  @Test
  public void end_WithSuccessAfterFailure_ShouldThrowIllegalStateException()
      throws TransactionException {
    // Act
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch = manager1.beginBranch(global.getId());
    branch.end(BranchTransaction.Status.FAILURE);

    // Assert: already-ended is already-ended, whichever outcome ended it.
    assertThatThrownBy(() -> branch.end(BranchTransaction.Status.SUCCESS))
        .isInstanceOf(IllegalStateException.class);
    global.rollback();
  }

  @Test
  public void end_WithFailureAfterSuccess_ShouldBeNoOp() throws TransactionException {
    // Act: this is the cell the initiator idiom published on BranchTransaction leans on — it ends
    // with SUCCESS, then ends with FAILURE from its catch block without checking whether the
    // branch was already ended. If FAILURE were to reject an ended branch, that idiom would
    // displace the failure it is handling.
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch = manager1.beginBranch(global.getId());
    branch.end(BranchTransaction.Status.SUCCESS);
    branch.end(BranchTransaction.Status.FAILURE);

    // Assert: the second call was quiet and left the branch ended rather than reviving it.
    assertThatThrownBy(() -> branch.get(prepareGet(0, 0)))
        .isInstanceOf(IllegalStateException.class);
    global.rollback();
  }

  @Test
  public void end_WithFailureTwice_ShouldBeIdempotent() throws TransactionException {
    // Act: a failure path may run more than once (nested cleanup, a retry wrapper), so repeating
    // FAILURE has to stay quiet.
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch = manager1.beginBranch(global.getId());
    branch.end(BranchTransaction.Status.FAILURE);
    branch.end(BranchTransaction.Status.FAILURE);

    // Assert: the second call left the branch ended rather than resetting it.
    assertThatThrownBy(() -> branch.get(prepareGet(0, 0)))
        .isInstanceOf(IllegalStateException.class);
    global.rollback();
  }

  @Test
  public void end_WithFailureAfterGlobalTransactionCommitted_ShouldThrowCrudExceptionAndEndBranch()
      throws TransactionException {
    // Act: the transaction is committed before the branch is ended, which the contract forbids.
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch = manager1.beginBranch(global.getId());
    branch.put(preparePut(0, 0, 100));
    global.commit();

    // Assert: the commit can no longer be rejected, so FAILURE must not be accepted silently. The
    // branch has been ended all the same, so it never needs to be ended again.
    assertThatThrownBy(() -> branch.end(BranchTransaction.Status.FAILURE))
        .isInstanceOf(CrudException.class);
    assertThatCode(() -> branch.end(BranchTransaction.Status.FAILURE)).doesNotThrowAnyException();
    assertThatThrownBy(() -> branch.get(prepareGet(0, 0)))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  public void end_WithFailureAfterGlobalTransactionRolledBack_ShouldThrowCrudException()
      throws TransactionException {
    // Act
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch = manager1.beginBranch(global.getId());
    branch.put(preparePut(0, 0, 100));
    global.rollback();

    // Assert: the transaction is gone, so whether it was committed or rolled back cannot always be
    // told. FAILURE is not accepted silently in either case.
    assertThatThrownBy(() -> branch.end(BranchTransaction.Status.FAILURE))
        .isInstanceOf(CrudException.class);
    assertThat(get(0, 0)).isNotPresent();
  }

  @Test
  public void end_WithNull_ShouldThrowNullPointerExceptionAndLeaveBranchUnended()
      throws TransactionException {
    // Act
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch = manager1.beginBranch(global.getId());

    // Assert: the rejection happens before any state change, so the branch is still usable — it
    // takes CRUD and can still be ended normally.
    assertThatThrownBy(() -> branch.end(null)).isInstanceOf(NullPointerException.class);
    branch.put(preparePut(0, 0, 100));
    branch.end(BranchTransaction.Status.SUCCESS);
    global.commit();
    assertThat(get(0, 0).get().getInt(BALANCE)).isEqualTo(100);
  }

  @Test
  public void end_WithSuccessAndOpenScanner_ShouldEndBranchWithFailure()
      throws TransactionException {
    // Arrange
    putThenCommit(0, 0, INITIAL_BALANCE);

    // Act
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch = manager1.beginBranch(global.getId());
    branch.put(preparePut(1, 0, 100));
    TransactionCrudOperable.Scanner scanner = branch.getScanner(prepareScan(0));
    scanner.one();

    // Assert: SUCCESS requires every scanner the branch handed out to be closed first. Refused, it
    // ends the branch with FAILURE instead, so the commit is rejected without the branch being
    // ended again. The scanner left open can still be closed.
    assertThatThrownBy(() -> branch.end(BranchTransaction.Status.SUCCESS))
        .isInstanceOf(IllegalStateException.class);
    scanner.close();
    assertThatThrownBy(() -> branch.end(BranchTransaction.Status.SUCCESS))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(global::commit).isInstanceOf(IllegalStateException.class);
    assertThat(get(1, 0)).isNotPresent();
  }

  @Test
  public void crud_AfterEnd_ShouldThrowIllegalStateExceptionWhicheverStatusWasDeclared()
      throws TransactionException {
    // Act
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch1 = manager1.beginBranch(global.getId());
    BranchTransaction branch2 = manager2.beginBranch(global.getId());
    branch1.end(BranchTransaction.Status.SUCCESS);
    branch2.end(BranchTransaction.Status.FAILURE);

    // Assert: an ended branch takes no further CRUD, whichever outcome ended it.
    assertThatThrownBy(() -> branch1.get(prepareGet(0, 0)))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> branch1.put(preparePut(0, 0, 100)))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> branch2.get(prepareGet(1, 1)))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> branch2.put(preparePut(1, 1, 200)))
        .isInstanceOf(IllegalStateException.class);
    global.rollback();
  }

  protected void putThenCommit(int id, int type, int balance) throws TransactionException {
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch = manager1.beginBranch(global.getId());
    branch.put(preparePut(id, type, balance));
    branch.end(BranchTransaction.Status.SUCCESS);
    global.commit();
  }

  protected Optional<Result> get(int id, int type) throws TransactionException {
    GlobalTransaction global = manager1.begin();
    BranchTransaction branch = manager1.beginBranch(global.getId());
    Optional<Result> result = branch.get(prepareGet(id, type));
    branch.end(BranchTransaction.Status.SUCCESS);
    global.commit();
    return result;
  }

  protected Put preparePut(int id, int type, int balance) {
    return Put.newBuilder()
        .namespace(namespace)
        .table(TABLE)
        .partitionKey(Key.ofInt(ACCOUNT_ID, id))
        .clusteringKey(Key.ofInt(ACCOUNT_TYPE, type))
        .intValue(BALANCE, balance)
        .build();
  }

  private Insert prepareInsert(int id, int type, int balance) {
    return Insert.newBuilder()
        .namespace(namespace)
        .table(TABLE)
        .partitionKey(Key.ofInt(ACCOUNT_ID, id))
        .clusteringKey(Key.ofInt(ACCOUNT_TYPE, type))
        .intValue(BALANCE, balance)
        .build();
  }

  private Delete prepareDelete(int id, int type) {
    return Delete.newBuilder()
        .namespace(namespace)
        .table(TABLE)
        .partitionKey(Key.ofInt(ACCOUNT_ID, id))
        .clusteringKey(Key.ofInt(ACCOUNT_TYPE, type))
        .build();
  }

  protected Scan prepareScan(int id) {
    return Scan.newBuilder()
        .namespace(namespace)
        .table(TABLE)
        .partitionKey(Key.ofInt(ACCOUNT_ID, id))
        .build();
  }

  protected Get prepareGet(int id, int type) {
    return Get.newBuilder()
        .namespace(namespace)
        .table(TABLE)
        .partitionKey(Key.ofInt(ACCOUNT_ID, id))
        .clusteringKey(Key.ofInt(ACCOUNT_TYPE, type))
        .build();
  }
}

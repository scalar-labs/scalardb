package com.scalar.db.transaction.consensuscommit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.scalar.db.api.Consistency;
import com.scalar.db.api.CrudOperable;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.DistributedStorageAdmin;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.TransactionCrudOperable;
import com.scalar.db.api.TransactionManagerCrudOperable;
import com.scalar.db.api.TransactionState;
import com.scalar.db.api.Update;
import com.scalar.db.api.Upsert;
import com.scalar.db.common.CoreError;
import com.scalar.db.common.DecoratedDistributedTransaction;
import com.scalar.db.common.ReadOnlyDistributedTransaction;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.exception.transaction.CommitConflictException;
import com.scalar.db.exception.transaction.CommitException;
import com.scalar.db.exception.transaction.CrudConflictException;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.UnknownTransactionStatusException;
import com.scalar.db.io.Key;
import com.scalar.db.transaction.consensuscommit.CoordinatorGroupCommitter.CoordinatorGroupCommitKeyManipulator;
import com.scalar.db.transaction.consensuscommit.CoordinatorStateAccessor.State;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class ConsensusCommitManagerTest {
  private static final String ANY_TX_ID = "any_id";

  @Mock private DistributedStorage storage;
  @Mock private DistributedStorageAdmin admin;
  @Mock private ConsensusCommitConfig consensusCommitConfig;
  @Mock private DatabaseConfig databaseConfig;
  @Mock private CoordinatorStateAccessor coordinator;
  @Mock private ParallelExecutor parallelExecutor;
  @Mock private AsyncExecutor asyncExecutor;
  @Mock private RecoveryExecutor recoveryExecutor;
  @Mock private CrudHandler crud;
  @Mock private CommitHandler commit;

  private ConsensusCommitManager manager;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();

    manager =
        new ConsensusCommitManager(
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
            Isolation.SNAPSHOT,
            null);
  }

  @Test
  public void begin_NoArgumentGiven_ReturnConsensusCommitWithSomeTxIdAndSnapshotIsolation()
      throws TransactionException {
    // Arrange

    // Act
    ConsensusCommit transaction = (ConsensusCommit) manager.begin();

    // Assert
    assertThat(transaction.getTransactionContext().transactionId).isNotNull();
    assertThat(transaction.getTransactionContext().isolation).isEqualTo(Isolation.SNAPSHOT);
    assertThat(transaction.getTransactionContext().readOnly).isFalse();
    assertThat(transaction.getCrudHandler()).isEqualTo(crud);
    assertThat(transaction.getCommitHandler()).isEqualTo(commit);
  }

  @Test
  public void begin_TxIdGiven_ReturnWithSpecifiedTxIdAndSnapshotIsolation()
      throws TransactionException {
    // Arrange

    // Act
    ConsensusCommit transaction = (ConsensusCommit) manager.begin(ANY_TX_ID);

    // Assert
    assertThat(transaction.getTransactionContext().transactionId).isEqualTo(ANY_TX_ID);
    assertThat(transaction.getTransactionContext().isolation).isEqualTo(Isolation.SNAPSHOT);
    assertThat(transaction.getTransactionContext().readOnly).isFalse();
    assertThat(transaction.getCrudHandler()).isEqualTo(crud);
    assertThat(transaction.getCommitHandler()).isEqualTo(commit);
  }

  @Test
  public void
      begin_TxIdGivenWithGroupCommitter_ReturnWithSpecifiedTxIdWithParentIdAndSnapshotIsolation()
          throws TransactionException {
    // Arrange
    CoordinatorGroupCommitKeyManipulator keyManipulator =
        new CoordinatorGroupCommitKeyManipulator();
    CoordinatorGroupCommitter groupCommitter = mock(CoordinatorGroupCommitter.class);
    String parentKey = keyManipulator.generateParentKey();
    String fullKey = keyManipulator.fullKey(parentKey, ANY_TX_ID);
    doReturn(fullKey).when(groupCommitter).reserve(anyString());
    ConsensusCommitManager managerWithGroupCommit =
        new ConsensusCommitManager(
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
            Isolation.SNAPSHOT,
            groupCommitter);

    // Act
    ConsensusCommit transaction = (ConsensusCommit) managerWithGroupCommit.begin(ANY_TX_ID);

    // Assert
    assertThat(transaction.getTransactionContext().transactionId).isEqualTo(fullKey);
    assertThat(transaction.getTransactionContext().isolation).isEqualTo(Isolation.SNAPSHOT);
    assertThat(transaction.getTransactionContext().readOnly).isFalse();
    assertThat(transaction.getCrudHandler()).isEqualTo(crud);
    assertThat(transaction.getCommitHandler()).isEqualTo(commit);
    assertThat(keyManipulator.isFullKey(transaction.getId())).isTrue();
    assertThat(transaction.getTransactionContext().groupCommitSlotReserved).isTrue();
    verify(groupCommitter).reserve(ANY_TX_ID);
  }

  @Test
  public void
      beginReadOnly_TxIdGivenWithGroupCommitterAndWriteOmissionEnabled_ShouldNotReserveGroupCommitSlot()
          throws TransactionException {
    // Arrange
    // With coordinator write omission enabled (default), a read-only transaction writes no
    // coordinator state row, so it must not reserve a group commit slot and keeps its bare tx ID.
    when(consensusCommitConfig.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(true);
    CoordinatorGroupCommitKeyManipulator keyManipulator =
        new CoordinatorGroupCommitKeyManipulator();
    CoordinatorGroupCommitter groupCommitter = mock(CoordinatorGroupCommitter.class);
    ConsensusCommitManager managerWithGroupCommit =
        new ConsensusCommitManager(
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
            Isolation.SNAPSHOT,
            groupCommitter);

    // Act
    ConsensusCommit transaction =
        (ConsensusCommit)
            ((DecoratedDistributedTransaction) managerWithGroupCommit.beginReadOnly(ANY_TX_ID))
                .getOriginalTransaction();

    // Assert
    assertThat(transaction.getTransactionContext().transactionId).isEqualTo(ANY_TX_ID);
    assertThat(transaction.getTransactionContext().isolation).isEqualTo(Isolation.SNAPSHOT);
    assertThat(transaction.getTransactionContext().readOnly).isTrue();
    assertThat(transaction.getCrudHandler()).isEqualTo(crud);
    assertThat(transaction.getCommitHandler()).isEqualTo(commit);
    assertThat(keyManipulator.isFullKey(transaction.getId())).isFalse();
    assertThat(transaction.getTransactionContext().groupCommitSlotReserved).isFalse();
    verify(groupCommitter, never()).reserve(ANY_TX_ID);
  }

  @Test
  public void
      beginReadOnly_TxIdGivenWithGroupCommitterAndWriteOmissionDisabled_ShouldReserveGroupCommitSlot()
          throws TransactionException {
    // Arrange
    // With coordinator write omission disabled, a read-only transaction writes a coordinator state
    // row, so it must reserve a group commit slot just like a writing transaction and get a group
    // commit full key. Otherwise its state would be committed via the non-group-commit path with a
    // bare (unreserved) transaction ID, which crashes the group committer.
    when(consensusCommitConfig.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(false);
    CoordinatorGroupCommitKeyManipulator keyManipulator =
        new CoordinatorGroupCommitKeyManipulator();
    CoordinatorGroupCommitter groupCommitter = mock(CoordinatorGroupCommitter.class);
    String parentKey = keyManipulator.generateParentKey();
    String fullKey = keyManipulator.fullKey(parentKey, ANY_TX_ID);
    doReturn(fullKey).when(groupCommitter).reserve(anyString());
    ConsensusCommitManager managerWithGroupCommit =
        new ConsensusCommitManager(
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
            Isolation.SNAPSHOT,
            groupCommitter);

    // Act
    ConsensusCommit transaction =
        (ConsensusCommit)
            ((DecoratedDistributedTransaction) managerWithGroupCommit.beginReadOnly(ANY_TX_ID))
                .getOriginalTransaction();

    // Assert
    assertThat(transaction.getTransactionContext().transactionId).isEqualTo(fullKey);
    assertThat(transaction.getTransactionContext().isolation).isEqualTo(Isolation.SNAPSHOT);
    assertThat(transaction.getTransactionContext().readOnly).isTrue();
    assertThat(keyManipulator.isFullKey(transaction.getId())).isTrue();
    assertThat(transaction.getTransactionContext().groupCommitSlotReserved).isTrue();
    verify(groupCommitter).reserve(ANY_TX_ID);
  }

  @Test
  public void begin_CalledTwice_ShouldReturnTransactionsWithSharedHandlers()
      throws TransactionException {
    // Arrange

    // Act
    ConsensusCommit transaction1 = (ConsensusCommit) manager.begin();
    ConsensusCommit transaction2 = (ConsensusCommit) manager.begin();

    // Assert
    assertThat(transaction1.getCrudHandler()).isSameAs(transaction2.getCrudHandler());
    assertThat(transaction1.getCommitHandler()).isSameAs(transaction2.getCommitHandler());
    assertThat(transaction1.getTransactionContext())
        .isNotSameAs(transaction2.getTransactionContext());
    assertThat(transaction1.getId()).isNotEqualTo(transaction2.getId());
  }

  @Test
  public void
      beginReadOnly_NoArgumentGiven_ReturnConsensusCommitWithSomeTxIdAndSnapshotIsolationInReadOnlyMode()
          throws TransactionException {
    // Arrange
    ConsensusCommitManager spied = spy(manager);

    // Act
    DistributedTransaction transaction = spied.beginReadOnly();

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(false));

    assertThat(transaction).isInstanceOf(ReadOnlyDistributedTransaction.class);
  }

  @Test
  public void beginReadOnly_TxIdGiven_ReturnWithSpecifiedTxIdAndSnapshotIsolationInReadOnlyMode()
      throws TransactionException {
    // Arrange
    ConsensusCommitManager spied = spy(manager);

    // Act
    DistributedTransaction transaction = spied.beginReadOnly(ANY_TX_ID);

    // Assert
    verify(spied).begin(eq(ANY_TX_ID), eq(Isolation.SNAPSHOT), eq(true), eq(false));

    assertThat(transaction).isInstanceOf(ReadOnlyDistributedTransaction.class);
  }

  @Test
  public void
      begin_TxIdAndAttributesWithIsolationGiven_ReturnWithSpecifiedTxIdAndSpecifiedIsolation() {
    // Arrange
    Map<String, String> attributes = new HashMap<>();
    ConsensusCommitOperationAttributes.setTransactionIsolation(attributes, Isolation.SERIALIZABLE);

    // Act
    ConsensusCommit transaction = (ConsensusCommit) manager.begin(ANY_TX_ID, attributes);

    // Assert
    assertThat(transaction.getTransactionContext().transactionId).isEqualTo(ANY_TX_ID);
    assertThat(transaction.getTransactionContext().isolation).isEqualTo(Isolation.SERIALIZABLE);
    assertThat(transaction.getTransactionContext().readOnly).isFalse();
  }

  @Test
  public void
      begin_TxIdAndAttributesWithoutIsolationGiven_ReturnWithSpecifiedTxIdAndDefaultIsolation() {
    // Arrange
    Map<String, String> attributes = new HashMap<>();

    // Act
    ConsensusCommit transaction = (ConsensusCommit) manager.begin(ANY_TX_ID, attributes);

    // Assert
    assertThat(transaction.getTransactionContext().transactionId).isEqualTo(ANY_TX_ID);
    assertThat(transaction.getTransactionContext().isolation).isEqualTo(Isolation.SNAPSHOT);
    assertThat(transaction.getTransactionContext().readOnly).isFalse();
  }

  @Test
  public void
      beginReadOnly_TxIdAndAttributesWithIsolationGiven_ReturnWithSpecifiedTxIdAndSpecifiedIsolationInReadOnlyMode() {
    // Arrange
    Map<String, String> attributes = new HashMap<>();
    ConsensusCommitOperationAttributes.setTransactionIsolation(attributes, Isolation.SERIALIZABLE);

    // Act
    DistributedTransaction transaction = manager.beginReadOnly(ANY_TX_ID, attributes);

    // Assert
    assertThat(transaction).isInstanceOf(ReadOnlyDistributedTransaction.class);
    ConsensusCommit inner =
        (ConsensusCommit) ((DecoratedDistributedTransaction) transaction).getOriginalTransaction();
    assertThat(inner.getTransactionContext().transactionId).isEqualTo(ANY_TX_ID);
    assertThat(inner.getTransactionContext().isolation).isEqualTo(Isolation.SERIALIZABLE);
    assertThat(inner.getTransactionContext().readOnly).isTrue();
  }

  @Test
  public void
      beginReadOnly_TxIdAndAttributesWithoutIsolationGiven_ReturnWithSpecifiedTxIdAndDefaultIsolationInReadOnlyMode() {
    // Arrange
    Map<String, String> attributes = new HashMap<>();

    // Act
    DistributedTransaction transaction = manager.beginReadOnly(ANY_TX_ID, attributes);

    // Assert
    assertThat(transaction).isInstanceOf(ReadOnlyDistributedTransaction.class);
    ConsensusCommit inner =
        (ConsensusCommit) ((DecoratedDistributedTransaction) transaction).getOriginalTransaction();
    assertThat(inner.getTransactionContext().transactionId).isEqualTo(ANY_TX_ID);
    assertThat(inner.getTransactionContext().isolation).isEqualTo(Isolation.SNAPSHOT);
    assertThat(inner.getTransactionContext().readOnly).isTrue();
  }

  @Test
  public void
      begin_TxIdAndAttributesWithOneOperationModeEnabledGiven_ReturnOneOperationTransaction() {
    // Arrange
    Map<String, String> attributes = new HashMap<>();
    ConsensusCommitOperationAttributes.enableOneOperationMode(attributes);

    // Act
    DistributedTransaction transaction = manager.begin(ANY_TX_ID, attributes);

    // Assert
    assertThat(transaction).isInstanceOf(OneOperationDistributedTransaction.class);
    ConsensusCommit inner =
        (ConsensusCommit) ((DecoratedDistributedTransaction) transaction).getOriginalTransaction();
    assertThat(inner.getTransactionContext().transactionId).isEqualTo(ANY_TX_ID);
    assertThat(inner.getTransactionContext().isolation).isEqualTo(Isolation.SNAPSHOT);
    assertThat(inner.getTransactionContext().readOnly).isFalse();
    assertThat(inner.getTransactionContext().oneOperation).isTrue();
  }

  @Test
  public void
      begin_TxIdAndAttributesWithOneOperationModeAndIsolationGiven_ReturnOneOperationTransactionWithSpecifiedIsolation() {
    // Arrange
    Map<String, String> attributes = new HashMap<>();
    ConsensusCommitOperationAttributes.enableOneOperationMode(attributes);
    ConsensusCommitOperationAttributes.setTransactionIsolation(attributes, Isolation.SERIALIZABLE);

    // Act
    DistributedTransaction transaction = manager.begin(ANY_TX_ID, attributes);

    // Assert
    assertThat(transaction).isInstanceOf(OneOperationDistributedTransaction.class);
    ConsensusCommit inner =
        (ConsensusCommit) ((DecoratedDistributedTransaction) transaction).getOriginalTransaction();
    assertThat(inner.getTransactionContext().isolation).isEqualTo(Isolation.SERIALIZABLE);
    assertThat(inner.getTransactionContext().oneOperation).isTrue();
  }

  @Test
  public void begin_TxIdAndAttributesWithOneOperationModeFalseGiven_ReturnConsensusCommit() {
    // Arrange
    Map<String, String> attributes = new HashMap<>();
    attributes.put(ConsensusCommitOperationAttributes.ONE_OPERATION_MODE_ENABLED, "false");

    // Act
    DistributedTransaction transaction = manager.begin(ANY_TX_ID, attributes);

    // Assert
    assertThat(transaction).isInstanceOf(ConsensusCommit.class);
    assertThat(((ConsensusCommit) transaction).getTransactionContext().oneOperation).isFalse();
  }

  @Test
  public void
      beginReadOnly_TxIdAndAttributesWithOneOperationModeEnabledGiven_ReturnReadOnlyTransactionInOneOperationMode() {
    // Arrange
    Map<String, String> attributes = new HashMap<>();
    ConsensusCommitOperationAttributes.enableOneOperationMode(attributes);

    // Act
    DistributedTransaction transaction = manager.beginReadOnly(ANY_TX_ID, attributes);

    // Assert
    assertThat(transaction).isInstanceOf(ReadOnlyDistributedTransaction.class);
    ConsensusCommit inner =
        (ConsensusCommit) ((DecoratedDistributedTransaction) transaction).getOriginalTransaction();
    assertThat(inner.getTransactionContext().transactionId).isEqualTo(ANY_TX_ID);
    assertThat(inner.getTransactionContext().isolation).isEqualTo(Isolation.SNAPSHOT);
    assertThat(inner.getTransactionContext().readOnly).isTrue();
    assertThat(inner.getTransactionContext().oneOperation).isTrue();
  }

  @Test
  public void
      beginReadOnly_AttributesWithOneOperationModeEnabledGiven_MutationShouldBeRejectedAsReadOnly() {
    // Arrange
    Map<String, String> attributes = new HashMap<>();
    ConsensusCommitOperationAttributes.enableOneOperationMode(attributes);
    DistributedTransaction transaction = manager.beginReadOnly(ANY_TX_ID, attributes);

    // Act Assert
    assertThatThrownBy(() -> transaction.insert(mock(Insert.class)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            CoreError.MUTATION_NOT_ALLOWED_IN_READ_ONLY_TRANSACTION.buildMessage(ANY_TX_ID));
  }

  @Test
  public void
      beginReadOnly_AttributesWithOneOperationModeEnabledGiven_BatchWithMutationShouldBeRejectedAsReadOnly() {
    // Arrange
    Map<String, String> attributes = new HashMap<>();
    ConsensusCommitOperationAttributes.enableOneOperationMode(attributes);
    DistributedTransaction transaction = manager.beginReadOnly(ANY_TX_ID, attributes);

    // Act Assert
    assertThatThrownBy(() -> transaction.batch(Arrays.asList(mock(Get.class), mock(Insert.class))))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            CoreError.MUTATION_NOT_ALLOWED_IN_READ_ONLY_TRANSACTION.buildMessage(ANY_TX_ID));
  }

  @Test
  public void
      beginReadOnly_AttributesWithOneOperationModeEnabledGiven_BatchWithTwoSelectionsShouldBeRejected() {
    // Arrange
    Map<String, String> attributes = new HashMap<>();
    ConsensusCommitOperationAttributes.enableOneOperationMode(attributes);
    DistributedTransaction transaction = manager.beginReadOnly(ANY_TX_ID, attributes);

    // Act Assert
    assertThatThrownBy(() -> transaction.batch(Arrays.asList(mock(Get.class), mock(Get.class))))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            CoreError.CONSENSUS_COMMIT_MULTIPLE_OPERATIONS_NOT_ALLOWED_IN_ONE_OPERATION_MODE
                .buildMessage(ANY_TX_ID));
  }

  @Test
  public void
      start_TxIdAndAttributesWithOneOperationModeEnabledGiven_ShouldBeginInOneOperationMode()
          throws TransactionException {
    // Arrange
    ConsensusCommitManager spied = spy(manager);
    Map<String, String> attributes = new HashMap<>();
    ConsensusCommitOperationAttributes.enableOneOperationMode(attributes);

    // Act
    DistributedTransaction transaction = spied.start(ANY_TX_ID, attributes);

    // Assert
    verify(spied).begin(eq(ANY_TX_ID), eq(Isolation.SNAPSHOT), eq(false), eq(true));
    assertThat(transaction).isInstanceOf(OneOperationDistributedTransaction.class);
  }

  @Test
  public void
      startReadOnly_TxIdAndAttributesWithOneOperationModeEnabledGiven_ShouldBeginInOneOperationMode()
          throws TransactionException {
    // Arrange
    ConsensusCommitManager spied = spy(manager);
    Map<String, String> attributes = new HashMap<>();
    ConsensusCommitOperationAttributes.enableOneOperationMode(attributes);

    // Act
    DistributedTransaction transaction = spied.startReadOnly(ANY_TX_ID, attributes);

    // Assert
    verify(spied).begin(eq(ANY_TX_ID), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    assertThat(transaction).isInstanceOf(ReadOnlyDistributedTransaction.class);
  }

  @Test
  public void start_NoArgumentGiven_ReturnConsensusCommitWithSomeTxIdAndSnapshotIsolation()
      throws TransactionException {
    // Arrange

    // Act
    ConsensusCommit transaction = (ConsensusCommit) manager.start();

    // Assert
    assertThat(transaction.getTransactionContext().transactionId).isNotNull();
    assertThat(transaction.getTransactionContext().isolation).isEqualTo(Isolation.SNAPSHOT);
    assertThat(transaction.getTransactionContext().readOnly).isFalse();
    assertThat(transaction.getCrudHandler()).isEqualTo(crud);
    assertThat(transaction.getCommitHandler()).isEqualTo(commit);
  }

  @Test
  public void start_TxIdGiven_ReturnWithSpecifiedTxIdAndSnapshotIsolation()
      throws TransactionException {
    // Arrange

    // Act
    ConsensusCommit transaction = (ConsensusCommit) manager.start(ANY_TX_ID);

    // Assert
    assertThat(transaction.getTransactionContext().transactionId).isEqualTo(ANY_TX_ID);
    assertThat(transaction.getTransactionContext().isolation).isEqualTo(Isolation.SNAPSHOT);
    assertThat(transaction.getTransactionContext().readOnly).isFalse();
    assertThat(transaction.getCrudHandler()).isEqualTo(crud);
    assertThat(transaction.getCommitHandler()).isEqualTo(commit);
  }

  @Test
  public void start_SerializableGiven_ReturnConsensusCommitWithSomeTxIdAndSerializable() {
    // Arrange

    // Act
    ConsensusCommit transaction =
        (ConsensusCommit) manager.start(com.scalar.db.api.Isolation.SERIALIZABLE);

    // Assert
    assertThat(transaction.getTransactionContext().transactionId).isNotNull();
    assertThat(transaction.getTransactionContext().isolation).isEqualTo(Isolation.SERIALIZABLE);
    assertThat(transaction.getTransactionContext().readOnly).isFalse();
    assertThat(transaction.getCrudHandler()).isEqualTo(crud);
    assertThat(transaction.getCommitHandler()).isEqualTo(commit);
  }

  @Test
  public void start_NullIsolationGiven_ThrowNullPointerExceptionException() {
    // Arrange

    // Act Assert
    assertThatThrownBy(() -> manager.start((com.scalar.db.api.Isolation) null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  public void start_CalledTwice_ShouldReturnTransactionsWithSharedHandlers()
      throws TransactionException {
    // Arrange

    // Act
    ConsensusCommit transaction1 = (ConsensusCommit) manager.start();
    ConsensusCommit transaction2 = (ConsensusCommit) manager.start();

    // Assert
    assertThat(transaction1.getCrudHandler()).isSameAs(transaction2.getCrudHandler());
    assertThat(transaction1.getCommitHandler()).isSameAs(transaction2.getCommitHandler());
    assertThat(transaction1.getTransactionContext())
        .isNotSameAs(transaction2.getTransactionContext());
    assertThat(transaction1.getId()).isNotEqualTo(transaction2.getId());
  }

  @Test
  public void
      startReadOnly_NoArgumentGiven_ReturnConsensusCommitWithSomeTxIdAndSnapshotIsolationInReadOnlyMode()
          throws TransactionException {
    // Arrange
    ConsensusCommitManager spied = spy(manager);

    // Act
    DistributedTransaction transaction = spied.startReadOnly();

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(false));

    assertThat(transaction).isInstanceOf(ReadOnlyDistributedTransaction.class);
  }

  @Test
  public void startReadOnly_TxIdGiven_ReturnWithSpecifiedTxIdAndSnapshotIsolationInReadOnlyMode()
      throws TransactionException {
    // Arrange
    ConsensusCommitManager spied = spy(manager);

    // Act
    DistributedTransaction transaction = spied.startReadOnly(ANY_TX_ID);

    // Assert
    verify(spied).begin(eq(ANY_TX_ID), eq(Isolation.SNAPSHOT), eq(true), eq(false));

    assertThat(transaction).isInstanceOf(ReadOnlyDistributedTransaction.class);
  }

  @Test
  public void check_StateReturned_ReturnTheState() throws CoordinatorException {
    // Arrange
    TransactionState expected = TransactionState.COMMITTED;
    when(coordinator.getState(ANY_TX_ID))
        .thenReturn(Optional.of(new State(ANY_TX_ID, expected, System.currentTimeMillis())));

    // Act
    TransactionState actual = manager.getState(ANY_TX_ID);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void check_StateIsEmpty_ReturnUnknown() throws CoordinatorException {
    // Arrange
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.empty());

    // Act
    TransactionState actual = manager.getState(ANY_TX_ID);

    // Assert
    assertThat(actual).isEqualTo(TransactionState.UNKNOWN);
  }

  @Test
  public void check_CoordinatorExceptionThrown_ReturnUnknown() throws CoordinatorException {
    // Arrange
    CoordinatorException toThrow = mock(CoordinatorException.class);
    when(coordinator.getState(ANY_TX_ID)).thenThrow(toThrow);

    // Act
    TransactionState actual = manager.getState(ANY_TX_ID);

    // Assert
    assertThat(actual).isEqualTo(TransactionState.UNKNOWN);
  }

  @Test
  public void rollback_CommitHandlerReturnsAborted_ShouldReturnTheState()
      throws TransactionException {
    // Arrange
    TransactionState expected = TransactionState.ABORTED;
    when(commit.forceAbortState(ANY_TX_ID)).thenReturn(expected);

    // Act
    TransactionState actual = manager.rollback(ANY_TX_ID);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void rollback_CommitHandlerReturnsCommitted_ShouldReturnTheState()
      throws TransactionException {
    // Arrange
    TransactionState expected = TransactionState.COMMITTED;
    when(commit.forceAbortState(ANY_TX_ID)).thenReturn(expected);

    // Act
    TransactionState actual = manager.rollback(ANY_TX_ID);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void rollback_CommitHandlerThrowsUnknownTransactionStatusException_ShouldReturnUnknown()
      throws TransactionException {
    // Arrange
    when(commit.forceAbortState(ANY_TX_ID)).thenThrow(UnknownTransactionStatusException.class);

    // Act
    TransactionState actual = manager.rollback(ANY_TX_ID);

    // Assert
    assertThat(actual).isEqualTo(TransactionState.UNKNOWN);
  }

  @Test
  public void abort_CommitHandlerReturnsAborted_ShouldReturnTheState() throws TransactionException {
    // Arrange
    TransactionState expected = TransactionState.ABORTED;
    when(commit.forceAbortState(ANY_TX_ID)).thenReturn(expected);

    // Act
    TransactionState actual = manager.abort(ANY_TX_ID);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void abort_CommitHandlerReturnsCommitted_ShouldReturnTheState()
      throws TransactionException {
    // Arrange
    TransactionState expected = TransactionState.COMMITTED;
    when(commit.forceAbortState(ANY_TX_ID)).thenReturn(expected);

    // Act
    TransactionState actual = manager.abort(ANY_TX_ID);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void abort_CommitHandlerThrowsUnknownTransactionStatusException_ShouldReturnUnknown()
      throws TransactionException {
    // Arrange
    when(commit.forceAbortState(ANY_TX_ID)).thenThrow(UnknownTransactionStatusException.class);

    // Act
    TransactionState actual = manager.abort(ANY_TX_ID);

    // Assert
    assertThat(actual).isEqualTo(TransactionState.UNKNOWN);
  }

  @Test
  public void get_ShouldGet() throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Get get =
        Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build();

    Result result = mock(Result.class);
    when(transaction.get(get)).thenReturn(Optional.of(result));

    // Act
    Optional<Result> actual = spied.get(get);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(transaction).get(get);
    verify(transaction).commit();
    assertThat(actual).isEqualTo(Optional.of(result));
  }

  @Test
  public void get_CrudExceptionThrownByTransactionGet_ShouldThrowCrudException()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Get get =
        Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build();
    when(transaction.get(get)).thenThrow(CrudException.class);

    // Act Assert
    assertThatThrownBy(() -> spied.get(get)).isInstanceOf(CrudException.class);

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(transaction).get(get);
    verify(transaction).rollback();
  }

  @Test
  public void
      get_RuntimeExceptionThrownByTransactionGet_ShouldRollbackTransactionAndThrowSameException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Get get =
        Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build();
    IllegalArgumentException exception = new IllegalArgumentException("error");
    when(transaction.get(get)).thenThrow(exception);

    // Act Assert
    assertThatThrownBy(() -> spied.get(get)).isSameAs(exception);

    verify(transaction).rollback();
    verify(transaction, never()).commit();
  }

  @Test
  public void
      get_RuntimeExceptionThrownByTransactionGetAndRollbackFailed_ShouldThrowExceptionFromGet()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Get get =
        Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build();
    IllegalArgumentException exception = new IllegalArgumentException("error");
    when(transaction.get(get)).thenThrow(exception);
    doThrow(new IllegalStateException("rollback error")).when(transaction).rollback();

    // Act Assert
    assertThatThrownBy(() -> spied.get(get)).isSameAs(exception);

    verify(transaction).rollback();
    verify(transaction, never()).commit();
  }

  @Test
  public void
      insert_IllegalArgumentExceptionThrownByOperationCheckWithGroupCommitter_ShouldReleaseGroupCommitSlot()
          throws TransactionException {
    // Arrange
    CoordinatorGroupCommitKeyManipulator keyManipulator =
        new CoordinatorGroupCommitKeyManipulator();
    String fullKey = keyManipulator.fullKey(keyManipulator.generateParentKey(), ANY_TX_ID);
    CoordinatorGroupCommitter groupCommitter = mock(CoordinatorGroupCommitter.class);
    doReturn(fullKey).when(groupCommitter).reserve(anyString());
    ConsensusCommitManager managerWithGroupCommit =
        new ConsensusCommitManager(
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
            Isolation.SNAPSHOT,
            groupCommitter);

    // The mocked admin returns no metadata, so the operation check rejects the table as unknown
    Insert insert =
        Insert.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .intValue("col", 0)
            .build();

    // Act Assert
    assertThatThrownBy(() -> managerWithGroupCommit.insert(insert))
        .isInstanceOf(IllegalArgumentException.class);

    verify(groupCommitter).reserve(anyString());
    verify(groupCommitter).remove(fullKey);
  }

  @Test
  public void
      get_CommitConflictExceptionThrownByTransactionCommit_ShouldThrowCrudConflictException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Get get =
        Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build();
    doThrow(CommitConflictException.class).when(transaction).commit();

    // Act Assert
    assertThatThrownBy(() -> spied.get(get)).isInstanceOf(CrudConflictException.class);

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(transaction).get(get);
    verify(transaction, never()).rollback();
  }

  @Test
  public void
      get_UnknownTransactionStatusExceptionThrownByTransactionCommit_ShouldThrowUnknownTransactionStatusException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Get get =
        Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build();
    doThrow(UnknownTransactionStatusException.class).when(transaction).commit();

    // Act Assert
    assertThatThrownBy(() -> spied.get(get)).isInstanceOf(UnknownTransactionStatusException.class);

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(transaction).get(get);
    verify(transaction).commit();
    verify(transaction, never()).rollback();
  }

  @Test
  public void get_CommitExceptionThrownByTransactionCommit_ShouldThrowUCrudException()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Get get =
        Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build();
    doThrow(CommitException.class).when(transaction).commit();

    // Act Assert
    assertThatThrownBy(() -> spied.get(get)).isInstanceOf(CrudException.class);

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(transaction).get(get);
    verify(transaction).commit();
    verify(transaction, never()).rollback();
  }

  @Test
  public void get_WithIsolationAttribute_ShouldBeginWithSpecifiedIsolation()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SERIALIZABLE), eq(true), eq(true));

    Get get =
        Get.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .attribute(ConsensusCommitOperationAttributes.TRANSACTION_ISOLATION, "SERIALIZABLE")
            .build();

    Result result = mock(Result.class);
    when(transaction.get(get)).thenReturn(Optional.of(result));

    // Act
    Optional<Result> actual = spied.get(get);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SERIALIZABLE), eq(true), eq(true));
    verify(transaction).get(get);
    verify(transaction).commit();
    assertThat(actual).isEqualTo(Optional.of(result));
  }

  @Test
  public void scan_ShouldScan() throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build();

    List<Result> results =
        Arrays.asList(mock(Result.class), mock(Result.class), mock(Result.class));
    when(transaction.scan(scan)).thenReturn(results);

    // Act
    List<Result> actual = spied.scan(scan);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(transaction).scan(scan);
    verify(transaction).commit();
    assertThat(actual).isEqualTo(results);
  }

  @Test
  public void scan_WithIsolationAttribute_ShouldBeginWithSpecifiedIsolation()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SERIALIZABLE), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .attribute(ConsensusCommitOperationAttributes.TRANSACTION_ISOLATION, "SERIALIZABLE")
            .build();

    List<Result> results =
        Arrays.asList(mock(Result.class), mock(Result.class), mock(Result.class));
    when(transaction.scan(scan)).thenReturn(results);

    // Act
    List<Result> actual = spied.scan(scan);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SERIALIZABLE), eq(true), eq(true));
    verify(transaction).scan(scan);
    verify(transaction).commit();
    assertThat(actual).isEqualTo(results);
  }

  @Test
  public void getScannerAndScannerOne_ShouldReturnScannerAndReturnProperResult() throws Exception {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    Result result1 = mock(Result.class);
    Result result2 = mock(Result.class);
    Result result3 = mock(Result.class);

    when(scanner.one())
        .thenReturn(Optional.of(result1))
        .thenReturn(Optional.of(result2))
        .thenReturn(Optional.of(result3))
        .thenReturn(Optional.empty());

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThat(actual.one()).hasValue(result1);
    assertThat(actual.one()).hasValue(result2);
    assertThat(actual.one()).hasValue(result3);
    assertThat(actual.one()).isEmpty();
    actual.close();

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(transaction).commit();
    verify(scanner).close();
  }

  @Test
  public void getScannerAndScannerAll_ShouldReturnScannerAndReturnProperResults() throws Exception {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    Result result1 = mock(Result.class);
    Result result2 = mock(Result.class);
    Result result3 = mock(Result.class);

    when(scanner.all())
        .thenReturn(Arrays.asList(result1, result2, result3))
        .thenReturn(Collections.emptyList());

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    List<Result> results = actual.all();
    assertThat(results).containsExactly(result1, result2, result3);
    assertThat(actual.all()).isEmpty();
    actual.close();

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(transaction).commit();
    verify(scanner).close();
  }

  @Test
  public void getScannerAndScannerIterator_ShouldReturnScannerAndReturnProperResults()
      throws Exception {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    Result result1 = mock(Result.class);
    Result result2 = mock(Result.class);
    Result result3 = mock(Result.class);

    when(scanner.one())
        .thenReturn(Optional.of(result1))
        .thenReturn(Optional.of(result2))
        .thenReturn(Optional.of(result3))
        .thenReturn(Optional.empty());

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);

    Iterator<Result> iterator = actual.iterator();
    assertThat(iterator.hasNext()).isTrue();
    assertThat(iterator.next()).isEqualTo(result1);
    assertThat(iterator.hasNext()).isTrue();
    assertThat(iterator.next()).isEqualTo(result2);
    assertThat(iterator.hasNext()).isTrue();
    assertThat(iterator.next()).isEqualTo(result3);
    assertThat(iterator.hasNext()).isFalse();
    actual.close();

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(transaction).commit();
    verify(scanner).close();
  }

  @Test
  public void
      getScanner_CrudExceptionThrownByTransactionGetScanner_ShouldRollbackTransactionAndThrowCrudException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    when(transaction.getScanner(scan)).thenThrow(CrudException.class);

    // Act Assert
    assertThatThrownBy(() -> spied.getScanner(scan)).isInstanceOf(CrudException.class);

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(transaction).rollback();
  }

  @Test
  public void
      getScannerAndScannerOne_CrudExceptionThrownByScannerOne_ShouldRollbackTransactionAndThrowCrudException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    when(scanner.one()).thenThrow(CrudException.class);

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThatThrownBy(actual::one).isInstanceOf(CrudException.class);

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(scanner).close();
    verify(transaction).rollback();
  }

  @Test
  public void
      getScannerAndScannerAll_CrudExceptionThrownByScannerAll_ShouldRollbackTransactionAndThrowCrudException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);
    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    when(scanner.all()).thenThrow(CrudException.class);

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThatThrownBy(actual::all).isInstanceOf(CrudException.class);

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(scanner).close();
    verify(transaction).rollback();
  }

  @Test
  public void
      getScannerAndScannerClose_CrudExceptionThrownByScannerClose_ShouldRollbackTransactionAndThrowCrudException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);
    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    doThrow(CrudException.class).when(scanner).close();

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThatThrownBy(actual::close).isInstanceOf(CrudException.class);

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(scanner).close();
    verify(transaction).rollback();
  }

  @Test
  public void
      getScanner_RuntimeExceptionThrownByTransactionGetScanner_ShouldRollbackTransactionAndThrowSameException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    IllegalArgumentException exception = new IllegalArgumentException("error");
    when(transaction.getScanner(scan)).thenThrow(exception);

    // Act Assert
    assertThatThrownBy(() -> spied.getScanner(scan)).isSameAs(exception);

    verify(transaction).rollback();
    verify(transaction, never()).commit();
  }

  @Test
  public void
      getScannerAndScannerOne_RuntimeExceptionThrownByScannerOne_ShouldRollbackTransactionAndThrowSameException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    RuntimeException exception = new RuntimeException("error");
    when(scanner.one()).thenThrow(exception);

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThatThrownBy(actual::one).isSameAs(exception);
    actual.close();

    verify(scanner).close();
    verify(transaction).rollback();
    verify(transaction, never()).commit();
  }

  @Test
  public void
      getScannerAndScannerOne_RuntimeExceptionThrownByScannerOneAndScannerClose_ShouldRollbackTransactionAndThrowExceptionFromOne()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    RuntimeException exception = new RuntimeException("error");
    RuntimeException closeException = new RuntimeException("close error");
    when(scanner.one()).thenThrow(exception);
    doThrow(closeException).when(scanner).close();

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThatThrownBy(actual::one).isSameAs(exception).hasSuppressedException(closeException);

    verify(scanner).close();
    verify(transaction).rollback();
    verify(transaction, never()).commit();
  }

  @Test
  public void
      getScannerAndScannerAll_RuntimeExceptionThrownByScannerAll_ShouldRollbackTransactionAndThrowSameException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    RuntimeException exception = new RuntimeException("error");
    when(scanner.all()).thenThrow(exception);

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThatThrownBy(actual::all).isSameAs(exception);
    actual.close();

    verify(scanner).close();
    verify(transaction).rollback();
    verify(transaction, never()).commit();
  }

  @Test
  public void
      getScannerAndScannerAll_RuntimeExceptionThrownByScannerAllAndScannerClose_ShouldRollbackTransactionAndThrowExceptionFromAll()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    RuntimeException exception = new RuntimeException("error");
    RuntimeException closeException = new RuntimeException("close error");
    when(scanner.all()).thenThrow(exception);
    doThrow(closeException).when(scanner).close();

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThatThrownBy(actual::all).isSameAs(exception).hasSuppressedException(closeException);

    verify(scanner).close();
    verify(transaction).rollback();
    verify(transaction, never()).commit();
  }

  @Test
  public void
      getScannerAndScannerClose_RuntimeExceptionThrownByScannerClose_ShouldRollbackTransactionAndThrowSameException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    RuntimeException exception = new RuntimeException("error");
    doThrow(exception).when(scanner).close();

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThatThrownBy(actual::close).isSameAs(exception);

    verify(scanner).close();
    verify(transaction).rollback();
    verify(transaction, never()).commit();
  }

  @Test
  public void
      getScannerAndScannerClose_CommitConflictExceptionThrownByTransactionCommit_ShouldThrowCrudConflictExceptionWithoutRollingBack()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    doThrow(CommitConflictException.class).when(transaction).commit();

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThatThrownBy(actual::close).isInstanceOf(CrudConflictException.class);

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(scanner).close();
    verify(transaction, never()).rollback();
  }

  @Test
  public void
      getScannerAndScannerClose_UnknownTransactionStatusExceptionByTransactionCommit_ShouldThrowUnknownTransactionStatusException()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    doThrow(UnknownTransactionStatusException.class).when(transaction).commit();

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThatThrownBy(actual::close).isInstanceOf(UnknownTransactionStatusException.class);

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(scanner).close();
  }

  @Test
  public void
      getScannerAndScannerClose_CommitExceptionThrownByTransactionCommit_ShouldThrowCrudExceptionWithoutRollingBack()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    doThrow(CommitException.class).when(transaction).commit();

    Scan scan =
        Scan.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("p1", "val"))
            .build();

    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan)).thenReturn(scanner);

    // Act Assert
    TransactionManagerCrudOperable.Scanner actual = spied.getScanner(scan);
    assertThatThrownBy(actual::close).isInstanceOf(CrudException.class);

    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(scanner).close();
    verify(transaction, never()).rollback();
  }

  @Test
  public void put_ShouldPut() throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));

    Put put =
        Put.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .intValue("col", 0)
            .build();

    // Act
    spied.put(put);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));
    verify(transaction).put(put);
    verify(transaction).commit();
  }

  @Test
  public void put_WithIsolationAttribute_ShouldBeginWithSpecifiedIsolation()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(true));

    Put put =
        Put.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .intValue("col", 0)
            .attribute(ConsensusCommitOperationAttributes.TRANSACTION_ISOLATION, "SERIALIZABLE")
            .build();

    // Act
    spied.put(put);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(true));
    verify(transaction).put(put);
    verify(transaction).commit();
  }

  @Test
  public void put_MultiplePutsGiven_ShouldPutWithoutOneOperationMode() throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(false));

    List<Put> puts =
        Arrays.asList(
            Put.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 0))
                .intValue("col", 0)
                .build(),
            Put.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 1))
                .intValue("col", 1)
                .build(),
            Put.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 2))
                .intValue("col", 2)
                .build());

    // Act
    spied.put(puts);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(false));
    verify(transaction).put(puts);
    verify(transaction).commit();
  }

  @Test
  public void put_SinglePutInListGiven_ShouldPutInOneOperationMode() throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));

    List<Put> puts =
        Collections.singletonList(
            Put.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 0))
                .intValue("col", 0)
                .build());

    // Act
    spied.put(puts);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));
    verify(transaction).put(puts);
    verify(transaction).commit();
  }

  @Test
  public void insert_ShouldInsert() throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));

    Insert insert =
        Insert.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .intValue("col", 0)
            .build();

    // Act
    spied.insert(insert);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));
    verify(transaction).insert(insert);
    verify(transaction).commit();
  }

  @Test
  public void insert_WithIsolationAttribute_ShouldBeginWithSpecifiedIsolation()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(true));

    Insert insert =
        Insert.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .intValue("col", 0)
            .attribute(ConsensusCommitOperationAttributes.TRANSACTION_ISOLATION, "SERIALIZABLE")
            .build();

    // Act
    spied.insert(insert);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(true));
    verify(transaction).insert(insert);
    verify(transaction).commit();
  }

  @Test
  public void upsert_ShouldUpsert() throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));

    Upsert upsert =
        Upsert.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .intValue("col", 0)
            .build();

    // Act
    spied.upsert(upsert);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));
    verify(transaction).upsert(upsert);
    verify(transaction).commit();
  }

  @Test
  public void upsert_WithIsolationAttribute_ShouldBeginWithSpecifiedIsolation()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(true));

    Upsert upsert =
        Upsert.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .intValue("col", 0)
            .attribute(ConsensusCommitOperationAttributes.TRANSACTION_ISOLATION, "SERIALIZABLE")
            .build();

    // Act
    spied.upsert(upsert);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(true));
    verify(transaction).upsert(upsert);
    verify(transaction).commit();
  }

  @Test
  public void update_ShouldUpdate() throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));

    Update update =
        Update.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .intValue("col", 0)
            .build();

    // Act
    spied.update(update);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));
    verify(transaction).update(update);
    verify(transaction).commit();
  }

  @Test
  public void update_WithIsolationAttribute_ShouldBeginWithSpecifiedIsolation()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(true));

    Update update =
        Update.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .intValue("col", 0)
            .attribute(ConsensusCommitOperationAttributes.TRANSACTION_ISOLATION, "SERIALIZABLE")
            .build();

    // Act
    spied.update(update);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(true));
    verify(transaction).update(update);
    verify(transaction).commit();
  }

  @Test
  public void delete_ShouldDelete() throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));

    Delete delete =
        Delete.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build();

    // Act
    spied.delete(delete);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));
    verify(transaction).delete(delete);
    verify(transaction).commit();
  }

  @Test
  public void delete_WithIsolationAttribute_ShouldBeginWithSpecifiedIsolation()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(true));

    Delete delete =
        Delete.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 0))
            .attribute(ConsensusCommitOperationAttributes.TRANSACTION_ISOLATION, "SERIALIZABLE")
            .build();

    // Act
    spied.delete(delete);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(true));
    verify(transaction).delete(delete);
    verify(transaction).commit();
  }

  @Test
  public void delete_MultipleDeletesGiven_ShouldDeleteWithoutOneOperationMode()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(false));

    List<Delete> deletes =
        Arrays.asList(
            Delete.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 0))
                .build(),
            Delete.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 1))
                .build(),
            Delete.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 2))
                .build());

    // Act
    spied.delete(deletes);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(false));
    verify(transaction).delete(deletes);
    verify(transaction).commit();
  }

  @Test
  public void delete_SingleDeleteInListGiven_ShouldDeleteInOneOperationMode()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));

    List<Delete> deletes =
        Collections.singletonList(
            Delete.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 0))
                .build());

    // Act
    spied.delete(deletes);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));
    verify(transaction).delete(deletes);
    verify(transaction).commit();
  }

  @Test
  public void mutate_MultipleMutationsGiven_ShouldMutateWithoutOneOperationMode()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(false));

    List<Mutation> mutations =
        Arrays.asList(
            Put.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 0))
                .intValue("col", 0)
                .build(),
            Insert.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 1))
                .intValue("col", 1)
                .build(),
            Upsert.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 2))
                .intValue("col", 2)
                .build(),
            Update.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 3))
                .intValue("col", 3)
                .build(),
            Delete.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 4))
                .build());

    // Act
    spied.mutate(mutations);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(false));
    verify(transaction).mutate(mutations);
    verify(transaction).commit();
  }

  @Test
  public void mutate_WithIsolationAttribute_ShouldBeginWithSpecifiedIsolation()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(false));

    List<Mutation> mutations =
        Arrays.asList(
            Put.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 0))
                .intValue("col", 0)
                .attribute(ConsensusCommitOperationAttributes.TRANSACTION_ISOLATION, "SERIALIZABLE")
                .build(),
            Delete.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 1))
                .build());

    // Act
    spied.mutate(mutations);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(false));
    verify(transaction).mutate(mutations);
    verify(transaction).commit();
  }

  @Test
  public void mutate_SingleMutationGiven_ShouldMutateInOneOperationMode()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));

    List<Mutation> mutations =
        Collections.singletonList(
            Put.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 0))
                .intValue("col", 0)
                .build());

    // Act
    spied.mutate(mutations);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(true));
    verify(transaction).mutate(mutations);
    verify(transaction).commit();
  }

  @Test
  public void batch_SingleOperationGiven_ShouldBatchInOneOperationMode()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));

    List<Operation> operations =
        Collections.singletonList(
            Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build());

    @SuppressWarnings("unchecked")
    List<CrudOperable.BatchResult> batchResults = mock(List.class);

    when(transaction.batch(operations)).thenReturn(batchResults);

    // Act
    List<CrudOperable.BatchResult> actual = spied.batch(operations);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(true));
    verify(transaction).batch(operations);
    verify(transaction).commit();
    assertThat(actual).isEqualTo(batchResults);
  }

  @Test
  public void batch_WithIsolationAttribute_ShouldBeginWithSpecifiedIsolation()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SERIALIZABLE), eq(true), eq(true));

    List<Operation> operations =
        Collections.singletonList(
            Get.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 0))
                .attribute(ConsensusCommitOperationAttributes.TRANSACTION_ISOLATION, "SERIALIZABLE")
                .build());

    @SuppressWarnings("unchecked")
    List<CrudOperable.BatchResult> batchResults = mock(List.class);

    when(transaction.batch(operations)).thenReturn(batchResults);

    // Act
    List<CrudOperable.BatchResult> actual = spied.batch(operations);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SERIALIZABLE), eq(true), eq(true));
    verify(transaction).batch(operations);
    verify(transaction).commit();
    assertThat(actual).isEqualTo(batchResults);
  }

  @Test
  public void batch_MultipleOperationsGiven_ShouldBatchWithoutOneOperationMode()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(false));

    List<Operation> operations =
        Arrays.asList(
            Insert.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 0))
                .intValue("col", 0)
                .build(),
            Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 1)).build());

    @SuppressWarnings("unchecked")
    List<CrudOperable.BatchResult> batchResults = mock(List.class);

    when(transaction.batch(operations)).thenReturn(batchResults);

    // Act
    List<CrudOperable.BatchResult> actual = spied.batch(operations);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(false));
    verify(transaction).batch(operations);
    verify(transaction).commit();
    assertThat(actual).isEqualTo(batchResults);
  }

  @Test
  public void batch_MultipleOperationsWithOneOperationModeAttributeGiven_ShouldIgnoreAttribute()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(false));

    List<Operation> operations =
        Arrays.asList(
            Insert.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 0))
                .intValue("col", 0)
                .attribute(ConsensusCommitOperationAttributes.ONE_OPERATION_MODE_ENABLED, "true")
                .build(),
            Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 1)).build());

    @SuppressWarnings("unchecked")
    List<CrudOperable.BatchResult> batchResults = mock(List.class);

    when(transaction.batch(operations)).thenReturn(batchResults);

    // Act
    List<CrudOperable.BatchResult> actual = spied.batch(operations);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(false), eq(false));
    verify(transaction).batch(operations);
    verify(transaction).commit();
    assertThat(actual).isEqualTo(batchResults);
  }

  @Test
  public void batch_MultipleSelectionsGiven_ShouldBatchInReadOnlyModeWithoutOneOperationMode()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(false));

    List<Operation> operations =
        Arrays.asList(
            Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 0)).build(),
            Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 1)).build());

    @SuppressWarnings("unchecked")
    List<CrudOperable.BatchResult> batchResults = mock(List.class);

    when(transaction.batch(operations)).thenReturn(batchResults);

    // Act
    List<CrudOperable.BatchResult> actual = spied.batch(operations);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SNAPSHOT), eq(true), eq(false));
    verify(transaction).batch(operations);
    verify(transaction).commit();
    assertThat(actual).isEqualTo(batchResults);
  }

  @Test
  public void
      batch_MultipleOperationsWithIsolationAttributeGiven_ShouldBeginWithSpecifiedIsolation()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = mock(DistributedTransaction.class);

    ConsensusCommitManager spied = spy(manager);
    doReturn(transaction)
        .when(spied)
        .begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(false));

    List<Operation> operations =
        Arrays.asList(
            Insert.newBuilder()
                .namespace("ns")
                .table("tbl")
                .partitionKey(Key.ofInt("pk", 0))
                .intValue("col", 0)
                .attribute(ConsensusCommitOperationAttributes.TRANSACTION_ISOLATION, "SERIALIZABLE")
                .build(),
            Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 1)).build());

    @SuppressWarnings("unchecked")
    List<CrudOperable.BatchResult> batchResults = mock(List.class);

    when(transaction.batch(operations)).thenReturn(batchResults);

    // Act
    List<CrudOperable.BatchResult> actual = spied.batch(operations);

    // Assert
    verify(spied).begin(anyString(), eq(Isolation.SERIALIZABLE), eq(false), eq(false));
    verify(transaction).batch(operations);
    verify(transaction).commit();
    assertThat(actual).isEqualTo(batchResults);
  }

  @Test
  public void
      putAndDeleteAndMutateAndBatch_EmptyListGiven_ShouldThrowIllegalArgumentExceptionAndRollback() {
    // Arrange
    CoordinatorGroupCommitKeyManipulator keyManipulator =
        new CoordinatorGroupCommitKeyManipulator();
    String fullKey = keyManipulator.fullKey(keyManipulator.generateParentKey(), ANY_TX_ID);
    CoordinatorGroupCommitter groupCommitter = mock(CoordinatorGroupCommitter.class);
    doReturn(fullKey).when(groupCommitter).reserve(anyString());
    // Coordinator write omission is disabled in the mocked config, so the batch, which is regarded
    // as read-only when it is empty, reserves a group commit slot too
    ConsensusCommitManager managerWithGroupCommit =
        new ConsensusCommitManager(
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
            Isolation.SNAPSHOT,
            groupCommitter);

    // Act Assert
    assertThatThrownBy(() -> managerWithGroupCommit.put(Collections.<Put>emptyList()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> managerWithGroupCommit.delete(Collections.<Delete>emptyList()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> managerWithGroupCommit.mutate(Collections.emptyList()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> managerWithGroupCommit.batch(Collections.emptyList()))
        .isInstanceOf(IllegalArgumentException.class);

    verify(groupCommitter, times(4)).reserve(anyString());
    verify(groupCommitter, times(4)).remove(fullKey);
  }

  // ------------------------------------------------------------
  // finishTransaction
  // ------------------------------------------------------------

  private static final String ANY_NAMESPACE = "ns";
  private static final String ANY_TABLE = "tbl";

  private com.scalar.db.transaction.consensuscommit.proto.v1.WriteSet writeSetWithSinglePutEntry() {
    return com.scalar.db.transaction.consensuscommit.proto.v1.WriteSet.newBuilder()
        .setSchemaVersion(1)
        .setEntryGroups(
            com.scalar.db.transaction.consensuscommit.proto.v1.EntryGroups.newBuilder()
                .addEntryGroups(
                    com.scalar.db.transaction.consensuscommit.proto.v1.EntryGroup.newBuilder()
                        .addEntries(putEntry("pk-1"))))
        .build();
  }

  private Result preparedRecord(String txId) {
    Result record = mock(Result.class);
    when(record.getText(Attribute.ID)).thenReturn(txId);
    when(record.isNull(Attribute.STATE)).thenReturn(false);
    when(record.getInt(Attribute.STATE)).thenReturn(TransactionState.PREPARED.get());
    return record;
  }

  private com.scalar.db.transaction.consensuscommit.proto.v1.Entry putEntry(String pkValue) {
    return com.scalar.db.transaction.consensuscommit.proto.v1.Entry.newBuilder()
        .setNamespaceName(ANY_NAMESPACE)
        .setTableName(ANY_TABLE)
        .setPartitionKey(
            com.scalar.db.transaction.consensuscommit.proto.v1.Key.newBuilder()
                .addColumns(
                    com.scalar.db.transaction.consensuscommit.proto.v1.Column.newBuilder()
                        .setName("pk")
                        .setTextValue(
                            com.scalar.db.transaction.consensuscommit.proto.v1.Column.TextValue
                                .newBuilder()
                                .setValue(pkValue))))
        .build();
  }

  @Test
  public void finishTransaction_CommittedTransactionWithSinglePut_ShouldRecoverAndDeleteState()
      throws Exception {
    // Arrange
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithSinglePutEntry(),
            TransactionState.COMMITTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    Result record = preparedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));

    // Act
    boolean finished = manager.finishTransaction(ANY_TX_ID);

    // Assert
    assertThat(finished).isTrue();
    verify(coordinator).getState(ANY_TX_ID);
    verify(storage).get(any(Get.class));
    verify(recoveryExecutor)
        .executeSynchronously(any(Get.class), any(TransactionResult.class), eq(state));
    verify(coordinator).deleteState(ANY_TX_ID);
  }

  @Test
  public void finishTransaction_AbortedTransactionWithSinglePut_ShouldRecoverAndDeleteState()
      throws Exception {
    // Arrange
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithSinglePutEntry(),
            TransactionState.ABORTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    Result record = preparedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));

    // Act
    boolean finished = manager.finishTransaction(ANY_TX_ID);

    // Assert
    assertThat(finished).isTrue();
    verify(recoveryExecutor)
        .executeSynchronously(any(Get.class), any(TransactionResult.class), eq(state));
    verify(coordinator).deleteState(ANY_TX_ID);
  }

  @Test
  public void finishTransaction_GroupCommitWithThreeChildren_ShouldRecoverAllAndDeleteParentState()
      throws Exception {
    // Arrange
    CoordinatorGroupCommitKeyManipulator keyManipulator =
        new CoordinatorGroupCommitKeyManipulator();
    String parentId = keyManipulator.generateParentKey();
    String fullChildId1 = keyManipulator.fullKey(parentId, "child-1");
    com.scalar.db.transaction.consensuscommit.proto.v1.WriteSet writeSet =
        com.scalar.db.transaction.consensuscommit.proto.v1.WriteSet.newBuilder()
            .setSchemaVersion(1)
            .setEntryGroups(
                com.scalar.db.transaction.consensuscommit.proto.v1.EntryGroups.newBuilder()
                    .addEntryGroups(
                        com.scalar.db.transaction.consensuscommit.proto.v1.EntryGroup.newBuilder()
                            .setChildId("child-1")
                            .addEntries(putEntry("pk-1a"))
                            .addEntries(putEntry("pk-1b")))
                    .addEntryGroups(
                        com.scalar.db.transaction.consensuscommit.proto.v1.EntryGroup.newBuilder()
                            .setChildId("child-2")
                            .addEntries(putEntry("pk-2a"))
                            .addEntries(putEntry("pk-2b")))
                    .addEntryGroups(
                        com.scalar.db.transaction.consensuscommit.proto.v1.EntryGroup.newBuilder()
                            .setChildId("child-3")
                            .addEntries(putEntry("pk-3a"))
                            .addEntries(putEntry("pk-3b"))))
            .build();
    String fullChildId2 = keyManipulator.fullKey(parentId, "child-2");
    String fullChildId3 = keyManipulator.fullKey(parentId, "child-3");
    State state =
        new State(parentId, writeSet, TransactionState.COMMITTED, System.currentTimeMillis());
    when(coordinator.getState(fullChildId1)).thenReturn(Optional.of(state));
    Result r1 = preparedRecord(fullChildId1);
    Result r2 = preparedRecord(fullChildId2);
    Result r3 = preparedRecord(fullChildId3);
    when(storage.get(any(Get.class)))
        .thenReturn(Optional.of(r1))
        .thenReturn(Optional.of(r1))
        .thenReturn(Optional.of(r2))
        .thenReturn(Optional.of(r2))
        .thenReturn(Optional.of(r3))
        .thenReturn(Optional.of(r3));

    // Act
    boolean finished = manager.finishTransaction(fullChildId1);

    // Assert — 6 records recovered (3 children x 2 entries), parent state deleted exactly once.
    assertThat(finished).isTrue();
    verify(recoveryExecutor, org.mockito.Mockito.times(6))
        .executeSynchronously(any(Get.class), any(TransactionResult.class), eq(state));
    verify(coordinator).deleteState(parentId);
  }

  @Test
  public void finishTransaction_StateRowMissing_ShouldReturnTrue() throws Exception {
    // Arrange
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.empty());

    // Act
    boolean finished = manager.finishTransaction(ANY_TX_ID);

    // Assert — the state row is already gone, so finishing is a no-op that reports success.
    assertThat(finished).isTrue();
    verify(recoveryExecutor, never()).executeSynchronously(any(), any(), any(State.class));
    verify(coordinator, never()).deleteState(anyString());
  }

  @Test
  public void finishTransaction_NoWriteSetRecorded_ShouldReturnFalseWithoutThrowing()
      throws Exception {
    // Arrange — State whose tx_write_set is NULL (terminated via
    // DistributedTransactionManager#rollback()/abort(), lazy-recovery abort, pre-feature row,
    // etc.).
    State state = new State(ANY_TX_ID, TransactionState.ABORTED, System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));

    // Act
    boolean finished = manager.finishTransaction(ANY_TX_ID);

    // Assert — the transaction is not applicable (no write set), so the call reports false and
    // leaves the state row for lazy recovery instead of throwing.
    assertThat(finished).isFalse();
    verify(recoveryExecutor, never()).executeSynchronously(any(), any(), any(State.class));
    verify(coordinator, never()).deleteState(anyString());
  }

  @Test
  public void finishTransaction_GetStateFails_ShouldThrowTransactionExceptionWithCause()
      throws Exception {
    // Arrange
    CoordinatorException cause = new CoordinatorException("boom");
    when(coordinator.getState(ANY_TX_ID)).thenThrow(cause);

    // Act + Assert
    assertThatThrownBy(() -> manager.finishTransaction(ANY_TX_ID))
        .isInstanceOf(TransactionException.class)
        .hasCause(cause);
    verify(coordinator, never()).deleteState(anyString());
  }

  @Test
  public void finishTransaction_StorageGetFails_ShouldThrowTransactionExceptionWithCause()
      throws Exception {
    // Arrange
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithSinglePutEntry(),
            TransactionState.COMMITTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    com.scalar.db.exception.storage.ExecutionException cause =
        new com.scalar.db.exception.storage.ExecutionException("storage down");
    when(storage.get(any(Get.class))).thenThrow(cause);

    // Act + Assert
    assertThatThrownBy(() -> manager.finishTransaction(ANY_TX_ID))
        .isInstanceOf(TransactionException.class)
        .hasCause(cause);
    verify(coordinator, never()).deleteState(anyString());
  }

  @Test
  public void finishTransaction_RecordAlreadyGone_ShouldSkipEntryAndDeleteState() throws Exception {
    // Arrange
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithSinglePutEntry(),
            TransactionState.COMMITTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    when(storage.get(any(Get.class))).thenReturn(Optional.empty());

    // Act
    boolean finished = manager.finishTransaction(ANY_TX_ID);

    // Assert — record was missing, so recovery is not invoked, but the state row is still cleaned
    // up because the transaction itself is terminal.
    assertThat(finished).isTrue();
    verify(recoveryExecutor, never()).executeSynchronously(any(), any(), any(State.class));
    verify(coordinator).deleteState(ANY_TX_ID);
  }

  @Test
  public void finishTransaction_ReadOnlyCommit_ShouldSkipRecoveryAndDeleteState() throws Exception {
    // Arrange — A read-only commit persists a non-null WriteSet whose payload is an EntryGroups
    // with an empty values list (when coordinatorWriteOmissionOnReadOnlyEnabled=false). The payload
    // oneof is set, so the unsupported-payload rejection must not fire either. No recovery runs,
    // and the state row is still cleaned up.
    com.scalar.db.transaction.consensuscommit.proto.v1.WriteSet emptyWriteSet =
        com.scalar.db.transaction.consensuscommit.proto.v1.WriteSet.newBuilder()
            .setSchemaVersion(1)
            .setEntryGroups(
                com.scalar.db.transaction.consensuscommit.proto.v1.EntryGroups.getDefaultInstance())
            .build();
    State state =
        new State(ANY_TX_ID, emptyWriteSet, TransactionState.COMMITTED, System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));

    // Act
    boolean finished = manager.finishTransaction(ANY_TX_ID);

    // Assert
    assertThat(finished).isTrue();
    verify(storage, never()).get(any(Get.class));
    verify(recoveryExecutor, never()).executeSynchronously(any(), any(), any(State.class));
    verify(coordinator).deleteState(ANY_TX_ID);
  }

  @Test
  public void finishTransaction_WriteSetWithUnsetPayload_ShouldFailAssertionWithoutDeletingState()
      throws Exception {
    // Arrange — The encoder always sets a payload case, so an unset one is unreachable by
    // construction and is guarded by an assertion. What matters is that recovery does not run and
    // the state row survives, rather than the loop silently treating the row as having no entry
    // groups and deleting the state row anyway.
    com.scalar.db.transaction.consensuscommit.proto.v1.WriteSet writeSetWithUnsetPayload =
        com.scalar.db.transaction.consensuscommit.proto.v1.WriteSet.newBuilder()
            .setSchemaVersion(1)
            .build();
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithUnsetPayload,
            TransactionState.COMMITTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));

    // Act + Assert
    assertThatThrownBy(() -> manager.finishTransaction(ANY_TX_ID))
        .isInstanceOf(AssertionError.class);
    verify(storage, never()).get(any(Get.class));
    verify(recoveryExecutor, never()).executeSynchronously(any(), any(), any(State.class));
    verify(coordinator, never()).deleteState(anyString());
  }

  @Test
  public void finishTransaction_RecordAlreadyFinalized_ShouldSkipRecoveryAndDeleteState()
      throws Exception {
    // Arrange — Record's tx_state is already COMMITTED (someone else recovered it). The recovery
    // mutation would no-op via NoMutationException, so we filter it out up front.
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithSinglePutEntry(),
            TransactionState.COMMITTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    Result finalizedRecord = mock(Result.class);
    when(finalizedRecord.getText(Attribute.ID)).thenReturn(ANY_TX_ID);
    when(finalizedRecord.isNull(Attribute.STATE)).thenReturn(false);
    when(finalizedRecord.getInt(Attribute.STATE)).thenReturn(TransactionState.COMMITTED.get());
    when(storage.get(any(Get.class))).thenReturn(Optional.of(finalizedRecord));

    // Act
    boolean finished = manager.finishTransaction(ANY_TX_ID);

    // Assert
    assertThat(finished).isTrue();
    verify(recoveryExecutor, never()).executeSynchronously(any(), any(), any(State.class));
    verify(coordinator).deleteState(ANY_TX_ID);
  }

  @Test
  public void finishTransaction_RecordOverwrittenByUnrelatedTx_ShouldSkipRecoveryAndDeleteState()
      throws Exception {
    // Arrange — Record's tx_id no longer matches the transaction we are finishing because an
    // unrelated transaction has since overwritten it. Recovery would no-op via NoMutationException
    // on the tx_id mismatch, so we filter it out up front.
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithSinglePutEntry(),
            TransactionState.COMMITTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    Result overwrittenRecord = preparedRecord("some-other-tx-id");
    when(storage.get(any(Get.class))).thenReturn(Optional.of(overwrittenRecord));

    // Act
    boolean finished = manager.finishTransaction(ANY_TX_ID);

    // Assert
    assertThat(finished).isTrue();
    verify(recoveryExecutor, never()).executeSynchronously(any(), any(), any(State.class));
    verify(coordinator).deleteState(ANY_TX_ID);
  }

  @Test
  public void
      finishTransaction_RecoverFailsWithExecutionException_ShouldThrowTransactionExceptionWithCause()
          throws Exception {
    // Arrange
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithSinglePutEntry(),
            TransactionState.COMMITTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    Result record = preparedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));
    com.scalar.db.exception.storage.ExecutionException cause =
        new com.scalar.db.exception.storage.ExecutionException("recovery storage down");
    doThrow(cause)
        .when(recoveryExecutor)
        .executeSynchronously(any(Get.class), any(TransactionResult.class), eq(state));

    // Act + Assert
    assertThatThrownBy(() -> manager.finishTransaction(ANY_TX_ID))
        .isInstanceOf(TransactionException.class)
        .hasCause(cause);
    verify(coordinator, never()).deleteState(anyString());
  }

  @Test
  public void
      finishTransaction_DeleteStateFailsWithCoordinatorException_ShouldThrowTransactionExceptionWithCause()
          throws Exception {
    // Arrange
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithSinglePutEntry(),
            TransactionState.COMMITTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    Result record = preparedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));
    CoordinatorException cause = new CoordinatorException("delete failed");
    doThrow(cause).when(coordinator).deleteState(ANY_TX_ID);

    // Act + Assert
    assertThatThrownBy(() -> manager.finishTransaction(ANY_TX_ID))
        .isInstanceOf(TransactionException.class)
        .hasCause(cause);
  }

  @Test
  public void
      finishTransaction_CalledTwiceAfterTransientStorageFailure_SecondCallShouldSucceedAndDeleteState()
          throws Exception {
    // Arrange — first call fails on storage.get with a transient error; the state row is left
    // intact. Second call sees the state row again and proceeds to completion.
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithSinglePutEntry(),
            TransactionState.COMMITTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    com.scalar.db.exception.storage.ExecutionException firstAttemptCause =
        new com.scalar.db.exception.storage.ExecutionException("transient storage hiccup");
    Result record = preparedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenThrow(firstAttemptCause).thenReturn(Optional.of(record));

    // Act + Assert — first call throws
    assertThatThrownBy(() -> manager.finishTransaction(ANY_TX_ID))
        .isInstanceOf(TransactionException.class)
        .hasCause(firstAttemptCause);
    verify(coordinator, never()).deleteState(anyString());

    // Second call recovers and cleans up the state row
    boolean finished = manager.finishTransaction(ANY_TX_ID);
    assertThat(finished).isTrue();
    verify(recoveryExecutor)
        .executeSynchronously(any(Get.class), any(TransactionResult.class), eq(state));
    verify(coordinator).deleteState(ANY_TX_ID);
  }

  @Test
  public void finishTransaction_RecordInDeletedState_ShouldExecuteRecoveryAndDeleteState()
      throws Exception {
    // Arrange — shouldRecover allows DELETED records to proceed to executeSynchronously (the
    // recovery handler rolls them back when the state row is ABORTED, or rolls them forward —
    // composing a Delete — when it is COMMITTED). This test exercises the DELETED-state branch
    // of shouldRecover via the happy COMMITTED-state path.
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithSinglePutEntry(),
            TransactionState.COMMITTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    Result deletedRecord = mock(Result.class);
    when(deletedRecord.getText(Attribute.ID)).thenReturn(ANY_TX_ID);
    when(deletedRecord.isNull(Attribute.STATE)).thenReturn(false);
    when(deletedRecord.getInt(Attribute.STATE)).thenReturn(TransactionState.DELETED.get());
    when(storage.get(any(Get.class))).thenReturn(Optional.of(deletedRecord));

    // Act
    boolean finished = manager.finishTransaction(ANY_TX_ID);

    // Assert
    assertThat(finished).isTrue();
    verify(recoveryExecutor)
        .executeSynchronously(any(Get.class), any(TransactionResult.class), eq(state));
    verify(coordinator).deleteState(ANY_TX_ID);
  }

  @Test
  public void
      finishTransaction_RecordInDeletedStateWithAbortedCoordinator_ShouldExecuteRecoveryAndDeleteState()
          throws Exception {
    // Arrange — the rollback counterpart of the previous test: an in-flight Delete left the record
    // in DELETED state while the Coordinator row says ABORTED. shouldRecover passes the DELETED
    // record through to executeSynchronously, where the recovery handler rolls it back to its
    // before-image. This exercises the DELETED-state branch of shouldRecover via the ABORTED-state
    // path.
    State state =
        new State(
            ANY_TX_ID,
            writeSetWithSinglePutEntry(),
            TransactionState.ABORTED,
            System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    Result deletedRecord = mock(Result.class);
    when(deletedRecord.getText(Attribute.ID)).thenReturn(ANY_TX_ID);
    when(deletedRecord.isNull(Attribute.STATE)).thenReturn(false);
    when(deletedRecord.getInt(Attribute.STATE)).thenReturn(TransactionState.DELETED.get());
    when(storage.get(any(Get.class))).thenReturn(Optional.of(deletedRecord));

    // Act
    boolean finished = manager.finishTransaction(ANY_TX_ID);

    // Assert
    assertThat(finished).isTrue();
    verify(recoveryExecutor)
        .executeSynchronously(any(Get.class), any(TransactionResult.class), eq(state));
    verify(coordinator).deleteState(ANY_TX_ID);
  }

  // ------------------------------------------------------------
  // recoverRecord
  // ------------------------------------------------------------

  // Key-shape and table-existence validation is delegated to the storage-layer OperationChecker
  // invoked by storage.get, so it is not re-tested here (covered by OperationChecker's own tests
  // and the integration tests).

  private Result committedRecord(String txId) {
    Result record = mock(Result.class);
    when(record.getText(Attribute.ID)).thenReturn(txId);
    when(record.isNull(Attribute.STATE)).thenReturn(false);
    when(record.getInt(Attribute.STATE)).thenReturn(TransactionState.COMMITTED.get());
    return record;
  }

  @Test
  public void recoverRecord_UncommittedRecordGiven_ShouldRecoverWithStateAndReturnTrue()
      throws Exception {
    // Arrange
    Result record = preparedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));
    State state = new State(ANY_TX_ID, TransactionState.COMMITTED, System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    when(recoveryExecutor.executeSynchronously(
            any(Get.class), any(TransactionResult.class), eq(Optional.of(state))))
        .thenReturn(true);

    // Act
    boolean recovered =
        manager.recoverRecord(
            ANY_NAMESPACE, ANY_TABLE, Key.ofText("pk", "pv"), Key.ofText("ck", "cv"));

    // Assert
    assertThat(recovered).isTrue();
    verify(coordinator).getState(ANY_TX_ID);
    verify(recoveryExecutor)
        .executeSynchronously(any(Get.class), any(TransactionResult.class), eq(Optional.of(state)));
    // recoverRecord must never perform Coordinator state cleanup (delete the state row).
    verify(coordinator, never()).deleteState(anyString());

    // The Get is built with linearizable consistency and the supplied keys (no projections).
    ArgumentCaptor<Get> getCaptor = ArgumentCaptor.forClass(Get.class);
    verify(storage).get(getCaptor.capture());
    Get get = getCaptor.getValue();
    assertThat(get.forNamespace()).hasValue(ANY_NAMESPACE);
    assertThat(get.forTable()).hasValue(ANY_TABLE);
    assertThat((Object) get.getPartitionKey()).isEqualTo(Key.ofText("pk", "pv"));
    assertThat(get.getClusteringKey()).hasValue(Key.ofText("ck", "cv"));
    assertThat(get.getConsistency()).isEqualTo(Consistency.LINEARIZABLE);
    assertThat(get.getProjections()).isEmpty();
  }

  @Test
  public void recoverRecord_PartitionKeyOnly_ShouldBuildGetWithoutClusteringKey() throws Exception {
    // Arrange
    Result record = preparedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));
    State state = new State(ANY_TX_ID, TransactionState.ABORTED, System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    when(recoveryExecutor.executeSynchronously(
            any(Get.class), any(TransactionResult.class), eq(Optional.of(state))))
        .thenReturn(true);

    // Act
    boolean recovered =
        manager.recoverRecord(ANY_NAMESPACE, ANY_TABLE, Key.ofText("pk", "pv"), null);

    // Assert
    assertThat(recovered).isTrue();
    ArgumentCaptor<Get> getCaptor = ArgumentCaptor.forClass(Get.class);
    verify(storage).get(getCaptor.capture());
    Get get = getCaptor.getValue();
    assertThat((Object) get.getPartitionKey()).isEqualTo(Key.ofText("pk", "pv"));
    assertThat(get.getClusteringKey()).isEmpty();
    assertThat(get.getConsistency()).isEqualTo(Consistency.LINEARIZABLE);
  }

  @Test
  public void recoverRecord_StateAbsent_ShouldDelegateWithEmptyStateAndReturnResult()
      throws Exception {
    // Arrange
    Result record = preparedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.empty());
    when(recoveryExecutor.executeSynchronously(
            any(Get.class), any(TransactionResult.class), eq(Optional.empty())))
        .thenReturn(true);

    // Act
    boolean recovered =
        manager.recoverRecord(
            ANY_NAMESPACE, ANY_TABLE, Key.ofText("pk", "pv"), Key.ofText("ck", "cv"));

    // Assert
    assertThat(recovered).isTrue();
    verify(recoveryExecutor)
        .executeSynchronously(any(Get.class), any(TransactionResult.class), eq(Optional.empty()));
    verify(coordinator, never()).deleteState(anyString());
  }

  @Test
  public void recoverRecord_RecordAbsent_ShouldReturnTrueWithoutRecovery() throws Exception {
    // Arrange
    when(storage.get(any(Get.class))).thenReturn(Optional.empty());

    // Act
    boolean recovered =
        manager.recoverRecord(
            ANY_NAMESPACE, ANY_TABLE, Key.ofText("pk", "pv"), Key.ofText("ck", "cv"));

    // Assert
    assertThat(recovered).isTrue();
    verify(coordinator, never()).getState(anyString());
    verify(recoveryExecutor, never())
        .executeSynchronously(any(), any(), ArgumentMatchers.<Optional<State>>any());
  }

  @Test
  public void recoverRecord_AlreadyCommittedRecord_ShouldReturnTrueWithoutRecovery()
      throws Exception {
    // Arrange
    Result record = committedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));

    // Act
    boolean recovered =
        manager.recoverRecord(
            ANY_NAMESPACE, ANY_TABLE, Key.ofText("pk", "pv"), Key.ofText("ck", "cv"));

    // Assert
    assertThat(recovered).isTrue();
    verify(coordinator, never()).getState(anyString());
    verify(recoveryExecutor, never())
        .executeSynchronously(any(), any(), ArgumentMatchers.<Optional<State>>any());
  }

  @Test
  public void recoverRecord_DeemedAsCommittedRecord_ShouldReturnTrueWithoutRecovery()
      throws Exception {
    // Arrange — an imported-table row with no transaction metadata (tx_state is null). getState()
    // deems such a record COMMITTED, so recoverRecord must no-op without consulting the
    // coordinator.
    Result record = mock(Result.class);
    when(record.isNull(Attribute.STATE)).thenReturn(true);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));

    // Act
    boolean recovered =
        manager.recoverRecord(
            ANY_NAMESPACE, ANY_TABLE, Key.ofText("pk", "pv"), Key.ofText("ck", "cv"));

    // Assert
    assertThat(recovered).isTrue();
    verify(coordinator, never()).getState(anyString());
    verify(recoveryExecutor, never())
        .executeSynchronously(any(), any(), ArgumentMatchers.<Optional<State>>any());
  }

  @Test
  public void recoverRecord_CoordinatorGetStateFails_ShouldThrowTransactionException()
      throws Exception {
    // Arrange
    Result record = preparedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));
    CoordinatorException toThrow = mock(CoordinatorException.class);
    when(toThrow.getMessage()).thenReturn("coordinator down");
    doThrow(toThrow).when(coordinator).getState(ANY_TX_ID);

    // Act + Assert
    assertThatThrownBy(
            () ->
                manager.recoverRecord(
                    ANY_NAMESPACE, ANY_TABLE, Key.ofText("pk", "pv"), Key.ofText("ck", "cv")))
        .isInstanceOf(TransactionException.class)
        .hasMessageStartingWith("DB-CORE-30069:");
    verify(coordinator, never()).deleteState(anyString());
  }

  @Test
  public void recoverRecord_StorageGetFails_ShouldThrowTransactionException() throws Exception {
    // Arrange
    com.scalar.db.exception.storage.ExecutionException cause =
        new com.scalar.db.exception.storage.ExecutionException("storage down");
    when(storage.get(any(Get.class))).thenThrow(cause);

    // Act + Assert
    assertThatThrownBy(
            () ->
                manager.recoverRecord(
                    ANY_NAMESPACE, ANY_TABLE, Key.ofText("pk", "pv"), Key.ofText("ck", "cv")))
        .isInstanceOf(TransactionException.class)
        .hasCause(cause)
        .hasMessageStartingWith("DB-CORE-30069:");
    // The record could not be read, so neither the coordinator nor the recovery executor is
    // touched.
    verify(coordinator, never()).getState(anyString());
    verify(recoveryExecutor, never())
        .executeSynchronously(any(), any(), ArgumentMatchers.<Optional<State>>any());
    verify(coordinator, never()).deleteState(anyString());
  }

  @Test
  public void recoverRecord_RecoveryExecutorFails_ShouldThrowTransactionException()
      throws Exception {
    // Arrange
    Result record = preparedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));
    State state = new State(ANY_TX_ID, TransactionState.COMMITTED, System.currentTimeMillis());
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.of(state));
    com.scalar.db.exception.storage.ExecutionException cause =
        new com.scalar.db.exception.storage.ExecutionException("recovery storage down");
    doThrow(cause)
        .when(recoveryExecutor)
        .executeSynchronously(any(Get.class), any(TransactionResult.class), eq(Optional.of(state)));

    // Act + Assert
    assertThatThrownBy(
            () ->
                manager.recoverRecord(
                    ANY_NAMESPACE, ANY_TABLE, Key.ofText("pk", "pv"), Key.ofText("ck", "cv")))
        .isInstanceOf(TransactionException.class)
        .hasCause(cause)
        .hasMessageStartingWith("DB-CORE-30069:");
    // recoverRecord must never perform Coordinator state cleanup, even on failure.
    verify(coordinator, never()).deleteState(anyString());
  }

  @Test
  public void
      recoverRecord_RecoveryExecutorThrowsCoordinatorException_ShouldThrowTransactionException()
          throws Exception {
    // Arrange — no coordinator state, and the no-state recovery path throws CoordinatorException
    // (the second arm of recoverRecord's ExecutionException | CoordinatorException multicatch).
    Result record = preparedRecord(ANY_TX_ID);
    when(storage.get(any(Get.class))).thenReturn(Optional.of(record));
    when(coordinator.getState(ANY_TX_ID)).thenReturn(Optional.empty());
    CoordinatorException cause = mock(CoordinatorException.class);
    when(cause.getMessage()).thenReturn("coordinator down");
    doThrow(cause)
        .when(recoveryExecutor)
        .executeSynchronously(any(Get.class), any(TransactionResult.class), eq(Optional.empty()));

    // Act + Assert
    assertThatThrownBy(
            () ->
                manager.recoverRecord(
                    ANY_NAMESPACE, ANY_TABLE, Key.ofText("pk", "pv"), Key.ofText("ck", "cv")))
        .isInstanceOf(TransactionException.class)
        .hasCause(cause)
        .hasMessageStartingWith("DB-CORE-30069:");
    // recoverRecord must never perform Coordinator state cleanup, even on failure.
    verify(coordinator, never()).deleteState(anyString());
  }

  @Test
  public void setBeforePreparationHook_HookGiven_ShouldSetItToCommitHandler() {
    // Arrange
    BeforePreparationHook beforePreparationHook = mock(BeforePreparationHook.class);

    // Act
    manager.setBeforePreparationHook(beforePreparationHook);

    // Assert
    verify(commit).setBeforePreparationHook(beforePreparationHook);
  }

  @Test
  public void close_WithGroupCommitter_ShouldCloseEachExecutorAfterTheOnesHandingWorkToIt() {
    // Arrange
    CoordinatorGroupCommitter groupCommitter = mock(CoordinatorGroupCommitter.class);
    ConsensusCommitManager managerWithGroupCommit =
        new ConsensusCommitManager(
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
            Isolation.SNAPSHOT,
            groupCommitter);

    // Act
    managerWithGroupCommit.close();

    // Assert

    // The groups the group committer drains commit or roll back their records on the asynchronous
    // executor, and a rollback there triggers recovery, so each executor is closed only after the
    // ones that hand work to it
    InOrder inOrder =
        inOrder(groupCommitter, asyncExecutor, recoveryExecutor, parallelExecutor, storage, admin);
    inOrder.verify(groupCommitter).close();
    inOrder.verify(asyncExecutor).close();
    inOrder.verify(recoveryExecutor).close();
    inOrder.verify(parallelExecutor).close();
    inOrder.verify(storage).close();
    inOrder.verify(admin).close();
  }
}

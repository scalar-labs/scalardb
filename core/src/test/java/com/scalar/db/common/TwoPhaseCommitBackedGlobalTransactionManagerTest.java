package com.scalar.db.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.scalar.db.api.BranchTransaction;
import com.scalar.db.api.Get;
import com.scalar.db.api.GlobalTransaction;
import com.scalar.db.api.TwoPhaseCommitCoordinator;
import com.scalar.db.api.TwoPhaseCommitParticipant;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.io.Key;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

class TwoPhaseCommitBackedGlobalTransactionManagerTest {

  private static final String TX_ID = "tx-1";
  private static final String CANONICAL_ID = "canonical-tx-1";

  @Mock private TwoPhaseCommitCoordinator coordinator;
  @Mock private TwoPhaseCommitParticipant participant;

  @BeforeEach
  void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
  }

  private TwoPhaseCommitBackedGlobalTransactionManager manager() {
    return new TwoPhaseCommitBackedGlobalTransactionManager(coordinator, participant, null);
  }

  private static Map<String, String> attrs(String k, String v) {
    Map<String, String> m = new HashMap<>();
    m.put(k, v);
    return m;
  }

  private static Get get() {
    return Get.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofInt("pk", 1)).build();
  }

  @Test
  void begin_ShouldDelegateToCoordinatorBeginAndReturnGlobalTransactionWithCanonicalId()
      throws Exception {
    Map<String, String> attributes = attrs("k", "v");
    when(coordinator.begin(null, false, attributes)).thenReturn(CANONICAL_ID);

    GlobalTransaction transaction = manager().begin(attributes);

    verify(coordinator).begin(null, false, attributes);
    assertThat(transaction).isInstanceOf(TwoPhaseCommitBackedGlobalTransaction.class);
    assertThat(transaction.getId()).isEqualTo(CANONICAL_ID);
  }

  @Test
  void beginReadOnly_ShouldDelegateToCoordinatorBeginWithReadOnlyTrue() throws Exception {
    Map<String, String> attributes = attrs("k", "v");
    when(coordinator.begin(null, true, attributes)).thenReturn(CANONICAL_ID);

    GlobalTransaction transaction = manager().beginReadOnly(attributes);

    verify(coordinator).begin(null, true, attributes);
    assertThat(transaction).isInstanceOf(TwoPhaseCommitBackedGlobalTransaction.class);
    assertThat(transaction.getId()).isEqualTo(CANONICAL_ID);
  }

  @Test
  void beginBranch_WithEmptyAttributes_ShouldEnlistParticipantAndReturnStateManagedBranch()
      throws Exception {
    BranchTransaction branch = manager().beginBranch(TX_ID, Collections.emptyMap());
    branch.get(get());

    verify(coordinator).enlist(TX_ID, participant);
    assertThat(branch).isInstanceOf(StateManagedBranchTransaction.class);
    assertThat(branch.getGlobalTransactionId()).isEqualTo(TX_ID);
    verify(participant).get(TX_ID, get());
    branch.end(BranchTransaction.Status.SUCCESS);
  }

  @Test
  void beginBranch_WithNonEmptyAttributes_ShouldPropagateThemInsideStateManagedBranch()
      throws Exception {
    BranchTransaction branch = manager().beginBranch(TX_ID, attrs("k", "v"));
    branch.get(get());

    verify(coordinator).enlist(TX_ID, participant);
    assertThat(branch).isInstanceOf(StateManagedBranchTransaction.class);
    verify(participant).get(TX_ID, Get.newBuilder(get()).attribute("k", "v").build());
    branch.end(BranchTransaction.Status.SUCCESS);
  }

  @Test
  void beginBranch_WithDefaultNamespace_ShouldApplyItToOperationsOfBranch() throws Exception {
    TwoPhaseCommitBackedGlobalTransactionManager managerWithDefaultNamespace =
        new TwoPhaseCommitBackedGlobalTransactionManager(coordinator, participant, "ns");
    BranchTransaction branch =
        managerWithDefaultNamespace.beginBranch(TX_ID, Collections.emptyMap());

    branch.get(Get.newBuilder().table("tbl").partitionKey(Key.ofInt("pk", 1)).build());

    verify(participant).get(TX_ID, get());
  }

  @Test
  void beginBranch_WhenEnlistFails_ShouldPropagateTransactionException() throws Exception {
    // A registration failure other than not-found reaches the caller as-is, not masked as
    // not-found: beginBranch is the surface where non-not-found registration failures propagate.
    TransactionException exception = new TransactionException("enlist failed", TX_ID);
    doThrow(exception).when(coordinator).enlist(TX_ID, participant);

    assertThatThrownBy(() -> manager().beginBranch(TX_ID, Collections.emptyMap()))
        .isSameAs(exception);
  }

  @Test
  void beginBranch_WhenParticipantIsNull_ShouldThrowUnsupportedOperationException() {
    TwoPhaseCommitBackedGlobalTransactionManager coordinatorOnlyManager =
        new TwoPhaseCommitBackedGlobalTransactionManager(coordinator, null, null);

    assertThatThrownBy(() -> coordinatorOnlyManager.beginBranch(TX_ID, Collections.emptyMap()))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  void close_ShouldCloseCoordinatorAndParticipant() {
    manager().close();

    verify(coordinator).close();
    verify(participant).close();
  }

  @Test
  void close_WhenParticipantIsNull_ShouldCloseOnlyCoordinator() {
    TwoPhaseCommitBackedGlobalTransactionManager coordinatorOnlyManager =
        new TwoPhaseCommitBackedGlobalTransactionManager(coordinator, null, null);

    coordinatorOnlyManager.close();

    verify(coordinator).close();
    verifyNoInteractions(participant);
  }

  @Test
  void close_WhenClosingCoordinatorThrows_ShouldStillCloseParticipant() {
    RuntimeException exception = new RuntimeException("closing failed");
    doThrow(exception).when(coordinator).close();

    assertThatThrownBy(() -> manager().close()).isSameAs(exception);

    verify(participant).close();
  }
}

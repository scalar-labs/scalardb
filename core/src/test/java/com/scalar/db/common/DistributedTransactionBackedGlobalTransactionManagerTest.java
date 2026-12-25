package com.scalar.db.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.scalar.db.api.BranchTransaction;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.Get;
import com.scalar.db.api.GlobalTransaction;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.io.Key;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

class DistributedTransactionBackedGlobalTransactionManagerTest {

  @Mock private ResumableDistributedTransactionManager manager;
  @Mock private RollbackOnlyMarkableDistributedTransaction transaction;

  private DistributedTransactionBackedGlobalTransactionManager globalManager;

  @BeforeEach
  void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
    globalManager = new DistributedTransactionBackedGlobalTransactionManager(manager);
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
  void begin_ShouldDelegateToManagerBeginAndWrapTransaction() throws Exception {
    Map<String, String> attributes = attrs("k", "v");
    when(manager.begin(attributes)).thenReturn(transaction);
    when(transaction.getId()).thenReturn("tx-1");

    GlobalTransaction global = globalManager.begin(attributes);

    verify(manager).begin(attributes);
    assertThat(global).isInstanceOf(DistributedTransactionBackedGlobalTransaction.class);
    assertThat(global.getId()).isEqualTo("tx-1");
  }

  @Test
  void beginReadOnly_ShouldDelegateToManagerBeginReadOnlyAndWrapTransaction() throws Exception {
    Map<String, String> attributes = attrs("k", "v");
    when(manager.beginReadOnly(attributes)).thenReturn(transaction);
    when(transaction.getId()).thenReturn("tx-2");

    GlobalTransaction global = globalManager.beginReadOnly(attributes);

    verify(manager).beginReadOnly(attributes);
    assertThat(global).isInstanceOf(DistributedTransactionBackedGlobalTransaction.class);
    assertThat(global.getId()).isEqualTo("tx-2");
  }

  @Test
  void beginBranch_WithEmptyAttributes_ShouldReturnStateManagedBranchOfResumedTransaction()
      throws Exception {
    when(manager.resume("tx-1")).thenReturn(transaction);

    BranchTransaction branch = globalManager.beginBranch("tx-1", Collections.emptyMap());
    branch.get(get());

    verify(manager).resume("tx-1");
    assertThat(branch).isInstanceOf(StateManagedBranchTransaction.class);
    verify(transaction).get(get());
    branch.end(BranchTransaction.Status.SUCCESS);
  }

  @Test
  void beginBranch_WithNonEmptyAttributes_ShouldPropagateThemInsideStateManagedBranch()
      throws Exception {
    when(manager.resume("tx-1")).thenReturn(transaction);

    BranchTransaction branch = globalManager.beginBranch("tx-1", attrs("k", "v"));
    branch.get(get());

    verify(manager).resume("tx-1");
    assertThat(branch).isInstanceOf(StateManagedBranchTransaction.class);
    verify(transaction).get(Get.newBuilder(get()).attribute("k", "v").build());
    branch.end(BranchTransaction.Status.SUCCESS);
  }

  @Test
  void beginBranch_ResumeThrowsTransactionNotFoundException_ShouldPropagateIt() throws Exception {
    TransactionNotFoundException exception = new TransactionNotFoundException("not found", "tx-1");
    when(manager.resume("tx-1")).thenThrow(exception);

    assertThatThrownBy(() -> globalManager.beginBranch("tx-1", Collections.emptyMap()))
        .isSameAs(exception);
  }

  @Test
  void beginBranch_ResumedTransactionCannotBeMarked_ShouldThrowIllegalArgumentException()
      throws Exception {
    when(manager.resume("tx-1")).thenReturn(mock(DistributedTransaction.class));

    assertThatThrownBy(() -> globalManager.beginBranch("tx-1", Collections.emptyMap()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void close_ShouldDelegateToManagerClose() {
    globalManager.close();

    verify(manager).close();
  }
}

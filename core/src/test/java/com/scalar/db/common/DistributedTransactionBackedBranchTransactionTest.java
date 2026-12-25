package com.scalar.db.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.scalar.db.api.BranchTransaction.Status;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.TransactionCrudOperable;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.io.Key;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

class DistributedTransactionBackedBranchTransactionTest {

  private static final String NS = "ns";
  private static final String TBL = "tbl";

  @Mock private RollbackOnlyMarkableDistributedTransaction transaction;
  @Mock private Result result;

  private DistributedTransactionBackedBranchTransaction branch;

  @BeforeEach
  void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
    branch = new DistributedTransactionBackedBranchTransaction(transaction);
  }

  private static Scan scan() {
    return Scan.newBuilder().namespace(NS).table(TBL).partitionKey(Key.ofInt("pk", 1)).build();
  }

  private static Get get() {
    return Get.newBuilder().namespace(NS).table(TBL).partitionKey(Key.ofInt("pk", 1)).build();
  }

  private static Insert insert(int pk) {
    return Insert.newBuilder()
        .namespace(NS)
        .table(TBL)
        .partitionKey(Key.ofInt("pk", pk))
        .intValue("v", 1)
        .build();
  }

  @Test
  void constructor_TransactionCannotBeMarkedAsRollbackOnly_ShouldThrowIllegalArgumentException() {
    DistributedTransaction unmarkable = mock(DistributedTransaction.class);

    assertThatThrownBy(() -> new DistributedTransactionBackedBranchTransaction(unmarkable))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void getId_ShouldDelegateToTransaction() {
    when(transaction.getId()).thenReturn("tx-1");

    assertThat(branch.getId()).isEqualTo("tx-1");
    verify(transaction).getId();
  }

  @Test
  void getGlobalTransactionId_ShouldReturnIdOfTransaction() {
    when(transaction.getId()).thenReturn("tx-1");

    assertThat(branch.getGlobalTransactionId()).isEqualTo("tx-1");
    verify(transaction).getId();
  }

  @Test
  void get_ShouldDelegateToTransaction() throws Exception {
    Get get = get();
    when(transaction.get(get)).thenReturn(Optional.of(result));

    Optional<Result> actual = branch.get(get);

    assertThat(actual).contains(result);
    verify(transaction).get(get);
  }

  @Test
  void getScanner_ShouldReturnScannerOfTransaction() throws Exception {
    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(transaction.getScanner(scan())).thenReturn(scanner);

    assertThat(branch.getScanner(scan())).isSameAs(scanner);
  }

  @Test
  void insert_ShouldDelegateToTransaction() throws Exception {
    Insert insert = insert(1);

    branch.insert(insert);

    verify(transaction).insert(insert);
  }

  @Test
  void mutate_ShouldDelegateToTransaction() throws Exception {
    List<? extends Mutation> mutations = Arrays.asList(insert(1), insert(2));

    branch.mutate(mutations);

    verify(transaction).mutate(mutations);
  }

  @Test
  void end_WithSuccess_ShouldNotTouchTransaction() throws Exception {
    branch.end(Status.SUCCESS);

    verifyNoInteractions(transaction);
  }

  @Test
  void end_WithFailure_ShouldMarkTransactionAsRollbackOnly() throws Exception {
    branch.end(Status.FAILURE);

    verify(transaction).markRollbackOnly();
    verifyNoMoreInteractions(transaction);
  }

  @Test
  void end_WithFailure_WhenMarkingFails_ShouldThrowCrudExceptionWithCause() throws Exception {
    when(transaction.getId()).thenReturn("tx-1");

    for (Exception exception :
        Arrays.asList(
            new IllegalStateException("already committed"),
            new TransactionNotFoundException("not found", "tx-1"),
            new TransactionException("failed", "tx-1"),
            // An exception without a message, such as a NullPointerException
            new RuntimeException())) {
      doThrow(exception).when(transaction).markRollbackOnly();

      assertThatThrownBy(() -> branch.end(Status.FAILURE))
          .isInstanceOf(CrudException.class)
          .hasCauseReference(exception)
          .hasMessageStartingWith(
              CoreError.MARKING_TRANSACTION_AS_ROLLBACK_ONLY_FAILED.buildMessage(
                  exception.getMessage()))
          .hasMessageEndingWith("Transaction ID: tx-1");
    }
  }
}

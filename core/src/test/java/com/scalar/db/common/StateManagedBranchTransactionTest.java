package com.scalar.db.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.scalar.db.api.BranchTransaction;
import com.scalar.db.api.BranchTransaction.Status;
import com.scalar.db.api.CrudOperable;
import com.scalar.db.api.Delete;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.TransactionCrudOperable;
import com.scalar.db.api.Update;
import com.scalar.db.api.Upsert;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.UnsatisfiedConditionException;
import com.scalar.db.io.Key;
import com.scalar.db.util.ThrowableConsumer;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

class StateManagedBranchTransactionTest {

  private static final String NS = "ns";
  private static final String TBL = "tbl";
  private static final String TX_ID = "tx-1";

  @Mock private BranchTransaction wrapped;
  @Mock private TransactionCrudOperable.Scanner wrappedScanner;
  @Mock private Result result;

  private StateManagedBranchTransaction branch;

  @BeforeEach
  void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
    when(wrapped.getId()).thenReturn(TX_ID);
    when(wrapped.getGlobalTransactionId()).thenReturn(TX_ID);
    when(wrapped.getScanner(any(Scan.class))).thenReturn(wrappedScanner);
    branch = new StateManagedBranchTransaction(wrapped);
  }

  private static Key partitionKey() {
    return Key.ofInt("pk", 1);
  }

  private static Get get() {
    return Get.newBuilder().namespace(NS).table(TBL).partitionKey(partitionKey()).build();
  }

  private static Scan scan() {
    return Scan.newBuilder().namespace(NS).table(TBL).partitionKey(partitionKey()).build();
  }

  private static Put put() {
    return Put.newBuilder().namespace(NS).table(TBL).partitionKey(partitionKey()).build();
  }

  private static Insert insert() {
    return Insert.newBuilder().namespace(NS).table(TBL).partitionKey(partitionKey()).build();
  }

  private static Upsert upsert() {
    return Upsert.newBuilder().namespace(NS).table(TBL).partitionKey(partitionKey()).build();
  }

  private static Update update() {
    return Update.newBuilder().namespace(NS).table(TBL).partitionKey(partitionKey()).build();
  }

  private static Delete delete() {
    return Delete.newBuilder().namespace(NS).table(TBL).partitionKey(partitionKey()).build();
  }

  @SuppressWarnings("deprecation")
  private static Map<String, ThrowableConsumer<BranchTransaction, Exception>> crudOperations() {
    Map<String, ThrowableConsumer<BranchTransaction, Exception>> operations = new LinkedHashMap<>();
    operations.put("get", b -> b.get(get()));
    operations.put("scan", b -> b.scan(scan()));
    operations.put("getScanner", b -> b.getScanner(scan()));
    operations.put("put", b -> b.put(put()));
    operations.put("puts", b -> b.put(Collections.singletonList(put())));
    operations.put("insert", b -> b.insert(insert()));
    operations.put("upsert", b -> b.upsert(upsert()));
    operations.put("update", b -> b.update(update()));
    operations.put("delete", b -> b.delete(delete()));
    operations.put("deletes", b -> b.delete(Collections.singletonList(delete())));
    operations.put("mutate", b -> b.mutate(Arrays.asList(insert(), delete())));
    operations.put("batch", b -> b.batch(Arrays.asList(get(), insert())));
    return operations;
  }

  private void assertRejectedDueToFailure(Throwable thrown, Throwable failure) {
    assertThat(thrown)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(CoreError.TRANSACTION_ALREADY_FAILED.buildMessage(failure))
        .hasCause(failure);
  }

  private void assertRejectedDueToEnd(Throwable thrown) {
    assertThat(thrown)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(CoreError.BRANCH_TRANSACTION_ALREADY_ENDED.buildMessage(TX_ID));
  }

  private CrudException makeBranchFail() throws CrudException {
    CrudException failure = new CrudException("crud failed", TX_ID);
    when(wrapped.get(any(Get.class))).thenThrow(failure);
    assertThatThrownBy(() -> branch.get(get())).isSameAs(failure);
    return failure;
  }

  // Asserts that the target has already been ended with FAILURE, once: CRUD and SUCCESS are
  // rejected, and FAILURE does not reach the wrapped branch again
  private void assertEndedWithFailure(BranchTransaction target) throws Exception {
    verify(wrapped).end(Status.FAILURE);
    assertRejectedDueToEnd(catchThrowable(() -> target.get(get())));
    assertRejectedDueToEnd(catchThrowable(() -> target.end(Status.SUCCESS)));
    target.end(Status.FAILURE);
    verify(wrapped).end(Status.FAILURE);
  }

  // ---------------------------------------------------------------------------------------------
  // CRUD
  // ---------------------------------------------------------------------------------------------

  @Test
  void crud_ShouldDelegateToWrappedBranch() throws Exception {
    List<CrudOperable.BatchResult> batchResults =
        Collections.singletonList(Mockito.mock(CrudOperable.BatchResult.class));
    when(wrapped.get(get())).thenReturn(Optional.of(result));
    when(wrapped.scan(scan())).thenReturn(Collections.singletonList(result));
    when(wrapped.batch(Collections.singletonList(get()))).thenReturn(batchResults);

    assertThat(branch.get(get())).contains(result);
    assertThat(branch.scan(scan())).containsExactly(result);
    assertThat(branch.batch(Collections.singletonList(get()))).isSameAs(batchResults);
    branch.insert(insert());
    branch.upsert(upsert());
    branch.update(update());
    branch.delete(delete());
    branch.mutate(Arrays.asList(insert(), delete()));

    verify(wrapped).insert(insert());
    verify(wrapped).upsert(upsert());
    verify(wrapped).update(update());
    verify(wrapped).delete(delete());
    verify(wrapped).mutate(Arrays.asList(insert(), delete()));
  }

  @Test
  void crud_WrappedBranchThrowsException_ShouldRethrowItAndMakeBranchFail() {
    for (Exception failure :
        Arrays.asList(
            new CrudException("crud failed", TX_ID), new IllegalArgumentException("illegal"))) {
      crudOperations()
          .forEach(
              (name, operation) -> {
                // Arrange: every method of the wrapped branch that takes an operation fails
                BranchTransaction failing =
                    Mockito.mock(
                        BranchTransaction.class,
                        invocation -> {
                          if (invocation.getArguments().length == 0) {
                            return TX_ID;
                          }
                          throw failure;
                        });
                BranchTransaction target = new StateManagedBranchTransaction(failing);

                // Act Assert
                assertThat(catchThrowable(() -> operation.accept(target)))
                    .describedAs(name)
                    .isSameAs(failure);
                assertRejectedDueToFailure(catchThrowable(() -> target.insert(insert())), failure);
                assertRejectedDueToFailure(
                    catchThrowable(() -> target.end(Status.SUCCESS)), failure);
              });
    }
  }

  @Test
  void crud_AfterFailure_ShouldThrowIllegalStateExceptionWithoutDelegating() throws Exception {
    CrudException failure = makeBranchFail();
    Mockito.clearInvocations(wrapped);

    crudOperations()
        .forEach(
            (name, operation) ->
                assertRejectedDueToFailure(
                    catchThrowable(() -> operation.accept(branch)), failure));

    Mockito.verifyNoInteractions(wrapped);
  }

  @Test
  void crud_WrappedBranchThrowsUnsatisfiedConditionException_ShouldKeepBranchUsable()
      throws Exception {
    UnsatisfiedConditionException unsatisfied =
        new UnsatisfiedConditionException("unsatisfied", TX_ID);
    doThrow(unsatisfied).when(wrapped).update(any(Update.class));

    assertThatThrownBy(() -> branch.update(update())).isSameAs(unsatisfied);

    branch.insert(insert());
    branch.end(Status.SUCCESS);
    verify(wrapped).insert(insert());
    verify(wrapped).end(Status.SUCCESS);
  }

  @Test
  void crud_AfterEnd_ShouldThrowIllegalStateExceptionWhicheverStatusWasDeclared() throws Exception {
    for (Status status : Status.values()) {
      BranchTransaction target = new StateManagedBranchTransaction(wrapped);
      target.end(status);

      crudOperations()
          .forEach(
              (name, operation) ->
                  assertRejectedDueToEnd(catchThrowable(() -> operation.accept(target))));
    }

    verify(wrapped, never()).get(any(Get.class));
    verify(wrapped, never()).insert(any(Insert.class));
  }

  // ---------------------------------------------------------------------------------------------
  // Scanners
  // ---------------------------------------------------------------------------------------------

  @Test
  void scanner_ShouldDelegateToWrappedScanner() throws Exception {
    when(wrappedScanner.one()).thenReturn(Optional.of(result));
    when(wrappedScanner.all()).thenReturn(Collections.singletonList(result));

    TransactionCrudOperable.Scanner scanner = branch.getScanner(scan());

    assertThat(scanner.one()).contains(result);
    assertThat(scanner.all()).containsExactly(result);
    scanner.close();
    verify(wrappedScanner).close();
  }

  @Test
  void scanner_WrappedScannerThrowsException_ShouldMakeBranchFail() throws Exception {
    CrudException failure = new CrudException("scanner failed", TX_ID);
    when(wrappedScanner.one()).thenThrow(failure);
    when(wrappedScanner.all()).thenThrow(failure);
    doThrow(failure).when(wrappedScanner).close();
    Map<String, ThrowableConsumer<TransactionCrudOperable.Scanner, Exception>> operations =
        new LinkedHashMap<>();
    operations.put("one", TransactionCrudOperable.Scanner::one);
    operations.put("all", TransactionCrudOperable.Scanner::all);
    operations.put("close", TransactionCrudOperable.Scanner::close);

    for (Map.Entry<String, ThrowableConsumer<TransactionCrudOperable.Scanner, Exception>> entry :
        operations.entrySet()) {
      BranchTransaction target = new StateManagedBranchTransaction(wrapped);
      TransactionCrudOperable.Scanner scanner = target.getScanner(scan());

      assertThat(catchThrowable(() -> entry.getValue().accept(scanner)))
          .describedAs(entry.getKey())
          .isSameAs(failure);

      assertRejectedDueToFailure(catchThrowable(() -> target.get(get())), failure);
      assertRejectedDueToFailure(catchThrowable(() -> target.end(Status.SUCCESS)), failure);
    }
  }

  @Test
  void scannerIterator_WrappedScannerThrowsException_ShouldMakeBranchFail() throws Exception {
    CrudException failure = new CrudException("scanner failed", TX_ID);
    when(wrappedScanner.one()).thenReturn(Optional.of(result)).thenThrow(failure);
    Iterator<Result> iterator = branch.getScanner(scan()).iterator();
    assertThat(iterator.next()).isSameAs(result);

    assertThatThrownBy(iterator::hasNext).isInstanceOf(RuntimeException.class).hasCause(failure);

    assertRejectedDueToFailure(catchThrowable(() -> branch.get(get())), failure);
    assertRejectedDueToFailure(catchThrowable(() -> branch.end(Status.SUCCESS)), failure);
  }

  @Test
  void scanner_AfterFailure_ShouldRejectReadsAndIgnoreClose() throws Exception {
    TransactionCrudOperable.Scanner scanner = branch.getScanner(scan());
    CrudException failure = makeBranchFail();

    assertRejectedDueToFailure(catchThrowable(scanner::one), failure);
    assertRejectedDueToFailure(catchThrowable(scanner::all), failure);
    scanner.close();

    Mockito.verifyNoInteractions(wrappedScanner);
  }

  @Test
  void scanner_AfterEndWithFailure_ShouldRejectReadsAndDelegateClose() throws Exception {
    TransactionCrudOperable.Scanner scanner = branch.getScanner(scan());
    branch.end(Status.FAILURE);

    assertRejectedDueToEnd(catchThrowable(scanner::one));
    assertRejectedDueToEnd(catchThrowable(scanner::all));
    verify(wrappedScanner, never()).one();
    verify(wrappedScanner, never()).all();

    scanner.close();
    verify(wrappedScanner).close();
  }

  @Test
  void scanner_ClosedAndAfterEndWithSuccess_ShouldRejectReads() throws Exception {
    TransactionCrudOperable.Scanner scanner = branch.getScanner(scan());
    scanner.close();
    branch.end(Status.SUCCESS);

    assertRejectedDueToEnd(catchThrowable(scanner::one));
    assertRejectedDueToEnd(catchThrowable(scanner::all));
    verify(wrappedScanner, never()).one();
    verify(wrappedScanner, never()).all();
  }

  // ---------------------------------------------------------------------------------------------
  // end
  // ---------------------------------------------------------------------------------------------

  @Test
  void end_ShouldDelegateToWrappedBranch() throws Exception {
    for (Status status : Status.values()) {
      new StateManagedBranchTransaction(wrapped).end(status);

      verify(wrapped).end(status);
    }
  }

  @Test
  void end_WithSuccessTwice_ShouldThrowIllegalStateExceptionAndKeepBranchEnded() throws Exception {
    branch.end(Status.SUCCESS);

    assertRejectedDueToEnd(catchThrowable(() -> branch.end(Status.SUCCESS)));

    // The branch had already been ended, so the rejection does not end it with FAILURE, and FAILURE
    // is still the no-op that it is for an already-ended branch
    branch.end(Status.FAILURE);
    verify(wrapped).end(Status.SUCCESS);
    verify(wrapped, never()).end(Status.FAILURE);
  }

  @Test
  void end_WithFailureTwice_ShouldBeIdempotent() throws Exception {
    branch.end(Status.FAILURE);

    branch.end(Status.FAILURE);

    verify(wrapped).end(Status.FAILURE);
    assertRejectedDueToEnd(catchThrowable(() -> branch.get(get())));
  }

  @Test
  void end_WithSuccessAfterFailure_ShouldThrowIllegalStateException() throws Exception {
    branch.end(Status.FAILURE);

    assertRejectedDueToEnd(catchThrowable(() -> branch.end(Status.SUCCESS)));

    verify(wrapped, never()).end(Status.SUCCESS);
    verify(wrapped).end(Status.FAILURE);
  }

  @Test
  void end_WithSuccessOnFailedBranch_ShouldThrowIllegalStateExceptionAndEndBranchWithFailure()
      throws Exception {
    CrudException failure = makeBranchFail();

    assertRejectedDueToFailure(catchThrowable(() -> branch.end(Status.SUCCESS)), failure);

    verify(wrapped, never()).end(Status.SUCCESS);
    assertEndedWithFailure(branch);
  }

  @Test
  void end_WithFailureOnFailedBranch_ShouldEndBranchWithFailure() throws Exception {
    makeBranchFail();

    branch.end(Status.FAILURE);

    assertEndedWithFailure(branch);
  }

  @Test
  void end_WithNull_ShouldThrowNullPointerExceptionAndLeaveBranchUnended() throws Exception {
    assertThatThrownBy(() -> branch.end(null)).isInstanceOf(NullPointerException.class);

    branch.end(Status.SUCCESS);
    verify(wrapped).end(Status.SUCCESS);
  }

  @Test
  void end_WithSuccessAndOpenScanner_ShouldThrowIllegalStateExceptionAndEndBranchWithFailure()
      throws Exception {
    TransactionCrudOperable.Scanner scanner1 = branch.getScanner(scan());
    TransactionCrudOperable.Scanner scanner2 = branch.getScanner(scan());
    scanner1.close();

    assertThatThrownBy(() -> branch.end(Status.SUCCESS))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(CoreError.BRANCH_TRANSACTION_SCANNER_NOT_CLOSED.buildMessage(TX_ID));

    verify(wrapped, never()).end(Status.SUCCESS);
    assertEndedWithFailure(branch);
    // As after FAILURE, the scanner left open can still be closed
    scanner2.close();
    verify(wrappedScanner, times(2)).close();
  }

  @Test
  void end_WithFailureAndOpenScanner_ShouldDelegateWithoutClosingScanner() throws Exception {
    branch.getScanner(scan());

    branch.end(Status.FAILURE);

    verify(wrapped).end(Status.FAILURE);
    verify(wrappedScanner, never()).close();
  }

  @Test
  void end_WithSuccessAndWrappedBranchThrowsException_ShouldEndBranchWithFailure()
      throws Exception {
    for (Exception failure :
        Arrays.asList(
            new CrudException("ending failed", TX_ID),
            // Exempt for a CRUD operation, but not for ending the branch
            new UnsatisfiedConditionException("unsatisfied", TX_ID),
            new IllegalStateException("illegal"))) {
      Mockito.clearInvocations(wrapped);
      doThrow(failure).when(wrapped).end(Status.SUCCESS);
      BranchTransaction target = new StateManagedBranchTransaction(wrapped);

      assertThatThrownBy(() -> target.end(Status.SUCCESS)).isSameAs(failure);

      verify(wrapped).end(Status.SUCCESS);
      assertEndedWithFailure(target);
    }
  }

  @Test
  void end_WithSuccessRejectedAndWrappedBranchFailsToEndWithFailure_ShouldSuppressThatFailure()
      throws Exception {
    branch.getScanner(scan());
    CrudException endFailure = new CrudException("ending failed", TX_ID);
    doThrow(endFailure).when(wrapped).end(Status.FAILURE);

    Throwable thrown = catchThrowable(() -> branch.end(Status.SUCCESS));

    assertThat(thrown)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(CoreError.BRANCH_TRANSACTION_SCANNER_NOT_CLOSED.buildMessage(TX_ID));
    assertThat(thrown.getSuppressed()).containsExactly(endFailure);
    assertEndedWithFailure(branch);
  }

  @Test
  void end_WithFailureAndWrappedBranchThrowsException_ShouldEndBranch() throws Exception {
    CrudException failure = new CrudException("ending failed", TX_ID);
    doThrow(failure).when(wrapped).end(Status.FAILURE);

    assertThatThrownBy(() -> branch.end(Status.FAILURE)).isSameAs(failure);

    assertEndedWithFailure(branch);
  }

  @Test
  void end_ShouldBeScopedToTheHandle() throws Exception {
    StateManagedBranchTransaction second = new StateManagedBranchTransaction(wrapped);
    makeBranchFail();
    branch.end(Status.FAILURE);

    second.insert(insert());
    second.end(Status.SUCCESS);

    verify(wrapped).end(Status.SUCCESS);
  }
}

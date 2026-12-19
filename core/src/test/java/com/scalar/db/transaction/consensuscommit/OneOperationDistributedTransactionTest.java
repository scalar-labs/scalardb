package com.scalar.db.transaction.consensuscommit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.scalar.db.api.CrudOperable.BatchResult;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.TransactionCrudOperable.Scanner;
import com.scalar.db.api.Update;
import com.scalar.db.api.Upsert;
import com.scalar.db.common.CoreError;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.UnsatisfiedConditionException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

class OneOperationDistributedTransactionTest {

  private static final String TRANSACTION_ID = "test-tx-id";

  private static final Get FIRST_GET = mock(Get.class);
  private static final Get GET = mock(Get.class);
  private static final Scan SCAN = mock(Scan.class);
  private static final Put PUT = mock(Put.class);
  private static final Put PUT2 = mock(Put.class);
  private static final Delete DELETE = mock(Delete.class);
  private static final Delete DELETE2 = mock(Delete.class);
  private static final Insert INSERT = mock(Insert.class);
  private static final Update UPDATE = mock(Update.class);
  private static final Upsert UPSERT = mock(Upsert.class);

  @Mock private DistributedTransaction transaction;

  private OneOperationDistributedTransaction oneOperationTransaction;

  @BeforeEach
  void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();

    when(transaction.getId()).thenReturn(TRANSACTION_ID);
    oneOperationTransaction = new OneOperationDistributedTransaction(transaction);
  }

  @FunctionalInterface
  private interface TransactionOperation {
    void execute(DistributedTransaction transaction) throws CrudException;
  }

  private static Stream<Arguments> operations() {
    return Stream.of(
        Arguments.of("get", (TransactionOperation) t -> t.get(GET)),
        Arguments.of("scan", (TransactionOperation) t -> t.scan(SCAN)),
        Arguments.of("getScanner", (TransactionOperation) t -> t.getScanner(SCAN)),
        Arguments.of("put", (TransactionOperation) t -> t.put(PUT)),
        Arguments.of("insert", (TransactionOperation) t -> t.insert(INSERT)),
        Arguments.of("upsert", (TransactionOperation) t -> t.upsert(UPSERT)),
        Arguments.of("update", (TransactionOperation) t -> t.update(UPDATE)),
        Arguments.of("delete", (TransactionOperation) t -> t.delete(DELETE)),
        Arguments.of(
            "put with a list", (TransactionOperation) t -> t.put(Collections.singletonList(PUT))),
        Arguments.of(
            "delete with a list",
            (TransactionOperation) t -> t.delete(Collections.singletonList(DELETE))),
        Arguments.of(
            "mutate", (TransactionOperation) t -> t.mutate(Collections.singletonList(PUT))),
        Arguments.of("batch", (TransactionOperation) t -> t.batch(Collections.singletonList(GET))));
  }

  private static Stream<Arguments> operationsWithTwoElements() {
    return Stream.of(
        Arguments.of(
            "put with a list", (TransactionOperation) t -> t.put(Arrays.asList(PUT, PUT2))),
        Arguments.of(
            "delete with a list",
            (TransactionOperation) t -> t.delete(Arrays.asList(DELETE, DELETE2))),
        Arguments.of(
            "mutate", (TransactionOperation) t -> t.mutate(Arrays.<Mutation>asList(PUT, DELETE))),
        Arguments.of(
            "batch", (TransactionOperation) t -> t.batch(Arrays.<Operation>asList(GET, PUT))));
  }

  private static Stream<Arguments> operationsWithEmptyList() {
    return Stream.of(
        Arguments.of(
            "put with a list", (TransactionOperation) t -> t.put(Collections.<Put>emptyList())),
        Arguments.of(
            "delete with a list",
            (TransactionOperation) t -> t.delete(Collections.<Delete>emptyList())),
        Arguments.of(
            "mutate", (TransactionOperation) t -> t.mutate(Collections.<Mutation>emptyList())),
        Arguments.of(
            "batch", (TransactionOperation) t -> t.batch(Collections.<Operation>emptyList())));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("operations")
  void operation_AsFirstOperation_ShouldPassItToTransaction(
      String name, TransactionOperation operation) throws CrudException {
    // Act
    operation.execute(oneOperationTransaction);

    // Assert
    operation.execute(verify(transaction));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("operations")
  void operation_AfterFirstOperationSucceeded_ShouldThrowIllegalStateException(
      String name, TransactionOperation operation) throws CrudException {
    // Arrange
    oneOperationTransaction.get(FIRST_GET);

    // Act Assert
    assertThatThrownBy(() -> operation.execute(oneOperationTransaction))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            CoreError.CONSENSUS_COMMIT_MULTIPLE_OPERATIONS_NOT_ALLOWED_IN_ONE_OPERATION_MODE
                .buildMessage(TRANSACTION_ID));
    operation.execute(verify(transaction, never()));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("operationsWithTwoElements")
  void operation_WithTwoElementsAsFirstOperation_ShouldThrowIllegalStateException(
      String name, TransactionOperation operation) throws CrudException {
    // Act Assert
    assertThatThrownBy(() -> operation.execute(oneOperationTransaction))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            CoreError.CONSENSUS_COMMIT_MULTIPLE_OPERATIONS_NOT_ALLOWED_IN_ONE_OPERATION_MODE
                .buildMessage(TRANSACTION_ID));
    operation.execute(verify(transaction, never()));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("operationsWithEmptyList")
  void operation_WithEmptyList_ShouldPassItToTransaction(
      String name, TransactionOperation operation) throws CrudException {
    // Act
    operation.execute(oneOperationTransaction);

    // Assert
    operation.execute(verify(transaction));
  }

  @Test
  void mutate_WithEmptyListRejectedByTransaction_ShouldThrowExceptionFromTransaction()
      throws CrudException {
    // Arrange
    IllegalArgumentException exception = new IllegalArgumentException("empty");
    doThrow(exception).when(transaction).mutate(Collections.emptyList());

    // Act Assert
    assertThatThrownBy(() -> oneOperationTransaction.mutate(Collections.emptyList()))
        .isSameAs(exception);
  }

  @Test
  void get_AfterFirstOperationFailedWithCrudException_ShouldThrowIllegalStateException()
      throws CrudException {
    // Arrange
    CrudException exception = new CrudException("failed", TRANSACTION_ID);
    when(transaction.get(FIRST_GET)).thenThrow(exception);
    assertThatThrownBy(() -> oneOperationTransaction.get(FIRST_GET)).isSameAs(exception);

    // Act Assert
    assertThatThrownBy(() -> oneOperationTransaction.get(GET))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            CoreError.CONSENSUS_COMMIT_MULTIPLE_OPERATIONS_NOT_ALLOWED_IN_ONE_OPERATION_MODE
                .buildMessage(TRANSACTION_ID));
    verify(transaction, never()).get(GET);
  }

  @Test
  void
      get_AfterFirstOperationFailedWithUnsatisfiedConditionException_ShouldThrowIllegalStateException()
          throws CrudException {
    // Arrange
    UnsatisfiedConditionException exception =
        new UnsatisfiedConditionException("unsatisfied", TRANSACTION_ID);
    doThrow(exception).when(transaction).update(UPDATE);
    assertThatThrownBy(() -> oneOperationTransaction.update(UPDATE)).isSameAs(exception);

    // Act Assert
    assertThatThrownBy(() -> oneOperationTransaction.get(GET))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            CoreError.CONSENSUS_COMMIT_MULTIPLE_OPERATIONS_NOT_ALLOWED_IN_ONE_OPERATION_MODE
                .buildMessage(TRANSACTION_ID));
    verify(transaction, never()).get(GET);
  }

  @Test
  void get_ShouldReturnResultOfTransaction() throws CrudException {
    // Arrange
    Optional<Result> expected = Optional.of(mock(Result.class));
    when(transaction.get(GET)).thenReturn(expected);

    // Act
    Optional<Result> actual = oneOperationTransaction.get(GET);

    // Assert
    assertThat(actual).isSameAs(expected);
  }

  @Test
  void scan_ShouldReturnResultsOfTransaction() throws CrudException {
    // Arrange
    List<Result> expected = Arrays.asList(mock(Result.class), mock(Result.class));
    when(transaction.scan(SCAN)).thenReturn(expected);

    // Act
    List<Result> actual = oneOperationTransaction.scan(SCAN);

    // Assert
    assertThat(actual).isSameAs(expected);
  }

  @Test
  void batch_ShouldReturnResultsOfTransaction() throws CrudException {
    // Arrange
    List<BatchResult> expected = Collections.singletonList(mock(BatchResult.class));
    when(transaction.batch(any())).thenReturn(expected);

    // Act
    List<BatchResult> actual = oneOperationTransaction.batch(Collections.singletonList(GET));

    // Assert
    assertThat(actual).isSameAs(expected);
  }

  @Test
  void getScanner_ShouldReturnScannerOfTransactionWhoseReadsAreNotCounted() throws Exception {
    // Arrange
    Scanner expected = mock(Scanner.class);
    when(transaction.getScanner(SCAN)).thenReturn(expected);

    // Act
    Scanner actual = oneOperationTransaction.getScanner(SCAN);
    actual.one();
    actual.one();
    actual.all();
    actual.close();

    // Assert
    assertThat(actual).isSameAs(expected);
    verify(expected, times(2)).one();
    verify(expected).all();
    verify(expected).close();
  }

  @Test
  void commit_WithoutOperation_ShouldPassItToTransaction() throws Exception {
    // Act
    oneOperationTransaction.commit();

    // Assert
    verify(transaction).commit();
  }

  @Test
  void rollback_WithoutOperation_ShouldPassItToTransaction() throws Exception {
    // Act
    oneOperationTransaction.rollback();

    // Assert
    verify(transaction).rollback();
  }

  @Test
  void commit_AfterOneOperation_ShouldPassItToTransaction() throws Exception {
    // Arrange
    oneOperationTransaction.get(GET);

    // Act
    oneOperationTransaction.commit();

    // Assert
    verify(transaction).get(GET);
    verify(transaction).commit();
  }
}

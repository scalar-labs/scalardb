package com.scalar.db.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.only;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.DistributedTransactionManager;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Isolation;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.SerializableStrategy;
import com.scalar.db.api.TransactionCrudOperable;
import com.scalar.db.api.Update;
import com.scalar.db.api.Upsert;
import com.scalar.db.exception.transaction.AbortException;
import com.scalar.db.exception.transaction.CommitException;
import com.scalar.db.exception.transaction.CrudConflictException;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.RollbackException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.UnknownTransactionStatusException;
import com.scalar.db.exception.transaction.UnsatisfiedConditionException;
import com.scalar.db.util.ThrowableConsumer;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

public class StateManagedDistributedTransactionManagerTest {

  @Mock private DistributedTransactionManager wrappedTransactionManager;

  private StateManagedDistributedTransactionManager transactionManager;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();

    // Arrange
    transactionManager = new StateManagedDistributedTransactionManager(wrappedTransactionManager);
  }

  @Test
  public void begin_ShouldReturnStateManagedTransaction() throws TransactionException {
    // Arrange
    when(wrappedTransactionManager.begin()).thenReturn(mock(DistributedTransaction.class));
    when(wrappedTransactionManager.begin(anyString()))
        .thenReturn(mock(DistributedTransaction.class));

    // Act
    DistributedTransaction transaction1 = transactionManager.begin();
    DistributedTransaction transaction2 = transactionManager.begin("txId");

    // Assert
    assertThat(transaction1)
        .isInstanceOf(StateManagedDistributedTransactionManager.StateManagedTransaction.class);
    assertThat(transaction2)
        .isInstanceOf(StateManagedDistributedTransactionManager.StateManagedTransaction.class);
  }

  @Test
  public void start_ShouldReturnStateManagedTransaction() throws TransactionException {
    // Arrange
    when(wrappedTransactionManager.start()).thenReturn(mock(DistributedTransaction.class));
    when(wrappedTransactionManager.start(anyString()))
        .thenReturn(mock(DistributedTransaction.class));

    when(wrappedTransactionManager.start(any(Isolation.class)))
        .thenReturn(mock(DistributedTransaction.class));
    when(wrappedTransactionManager.start(anyString(), any(Isolation.class)))
        .thenReturn(mock(DistributedTransaction.class));
    when(wrappedTransactionManager.start(any(Isolation.class), any(SerializableStrategy.class)))
        .thenReturn(mock(DistributedTransaction.class));
    when(wrappedTransactionManager.start(any(SerializableStrategy.class)))
        .thenReturn(mock(DistributedTransaction.class));
    when(wrappedTransactionManager.start(anyString(), any(SerializableStrategy.class)))
        .thenReturn(mock(DistributedTransaction.class));
    when(wrappedTransactionManager.start(
            anyString(), any(Isolation.class), any(SerializableStrategy.class)))
        .thenReturn(mock(DistributedTransaction.class));

    // Act
    DistributedTransaction transaction1 = transactionManager.start();
    DistributedTransaction transaction2 = transactionManager.start("txId");
    DistributedTransaction transaction3 = transactionManager.start(Isolation.SERIALIZABLE);
    DistributedTransaction transaction4 = transactionManager.start("txId", Isolation.SERIALIZABLE);
    DistributedTransaction transaction5 =
        transactionManager.start(
            Isolation.SERIALIZABLE,
            com.scalar.db.transaction.consensuscommit.SerializableStrategy.EXTRA_READ);
    DistributedTransaction transaction6 =
        transactionManager.start(
            com.scalar.db.transaction.consensuscommit.SerializableStrategy.EXTRA_READ);
    DistributedTransaction transaction7 =
        transactionManager.start(
            "txId", com.scalar.db.transaction.consensuscommit.SerializableStrategy.EXTRA_READ);
    DistributedTransaction transaction8 =
        transactionManager.start(
            "txId",
            Isolation.SERIALIZABLE,
            com.scalar.db.transaction.consensuscommit.SerializableStrategy.EXTRA_READ);

    // Assert
    assertThat(transaction1)
        .isInstanceOf(StateManagedDistributedTransactionManager.StateManagedTransaction.class);
    assertThat(transaction2)
        .isInstanceOf(StateManagedDistributedTransactionManager.StateManagedTransaction.class);
    assertThat(transaction3)
        .isInstanceOf(StateManagedDistributedTransactionManager.StateManagedTransaction.class);
    assertThat(transaction4)
        .isInstanceOf(StateManagedDistributedTransactionManager.StateManagedTransaction.class);
    assertThat(transaction5)
        .isInstanceOf(StateManagedDistributedTransactionManager.StateManagedTransaction.class);
    assertThat(transaction6)
        .isInstanceOf(StateManagedDistributedTransactionManager.StateManagedTransaction.class);
    assertThat(transaction7)
        .isInstanceOf(StateManagedDistributedTransactionManager.StateManagedTransaction.class);
    assertThat(transaction8)
        .isInstanceOf(StateManagedDistributedTransactionManager.StateManagedTransaction.class);
  }

  @SuppressFBWarnings({"SIC_INNER_SHOULD_BE_STATIC", "EI_EXPOSE_REP2"})
  @SuppressWarnings("ClassCanBeStatic")
  @Nested
  public class StateManagedTransactionTest {

    @Mock private DistributedTransaction wrappedTransaction;

    @Mock private TransactionCrudOperable.Scanner wrappedScanner;

    private StateManagedDistributedTransactionManager.StateManagedTransaction transaction;

    @BeforeEach
    public void setUp() throws Exception {
      MockitoAnnotations.openMocks(this).close();

      // Arrange
      when(wrappedTransaction.getScanner(any())).thenReturn(wrappedScanner);
      transaction =
          new StateManagedDistributedTransactionManager.StateManagedTransaction(wrappedTransaction);
    }

    @Test
    public void crud_ShouldNotThrowAnyException() {
      // Arrange
      Get get = mock(Get.class);
      Scan scan = mock(Scan.class);
      Put put = mock(Put.class);
      @SuppressWarnings("unchecked")
      List<Put> puts = (List<Put>) mock(List.class);
      Delete delete = mock(Delete.class);
      @SuppressWarnings("unchecked")
      List<Delete> deletes = (List<Delete>) mock(List.class);
      Insert insert = mock(Insert.class);
      Upsert upsert = mock(Upsert.class);
      Update update = mock(Update.class);
      @SuppressWarnings("unchecked")
      List<Mutation> mutations = (List<Mutation>) mock(List.class);
      @SuppressWarnings("unchecked")
      List<Operation> operations = (List<Operation>) mock(List.class);

      // Act Assert
      assertThatCode(() -> transaction.get(get)).doesNotThrowAnyException();
      assertThatCode(() -> transaction.scan(scan)).doesNotThrowAnyException();
      assertThatCode(() -> transaction.getScanner(scan)).doesNotThrowAnyException();
      assertThatCode(() -> transaction.put(put)).doesNotThrowAnyException();
      assertThatCode(() -> transaction.put(puts)).doesNotThrowAnyException();
      assertThatCode(() -> transaction.delete(delete)).doesNotThrowAnyException();
      assertThatCode(() -> transaction.delete(deletes)).doesNotThrowAnyException();
      assertThatCode(() -> transaction.insert(insert)).doesNotThrowAnyException();
      assertThatCode(() -> transaction.upsert(upsert)).doesNotThrowAnyException();
      assertThatCode(() -> transaction.update(update)).doesNotThrowAnyException();
      assertThatCode(() -> transaction.mutate(mutations)).doesNotThrowAnyException();
      assertThatCode(() -> transaction.batch(operations)).doesNotThrowAnyException();
    }

    @Test
    public void crud_AfterCommit_ShouldThrowIllegalStateException()
        throws CommitException, UnknownTransactionStatusException {
      // Arrange
      Get get = mock(Get.class);
      Scan scan = mock(Scan.class);
      Put put = mock(Put.class);
      @SuppressWarnings("unchecked")
      List<Put> puts = (List<Put>) mock(List.class);
      Delete delete = mock(Delete.class);
      @SuppressWarnings("unchecked")
      List<Delete> deletes = (List<Delete>) mock(List.class);
      Insert insert = mock(Insert.class);
      Upsert upsert = mock(Upsert.class);
      Update update = mock(Update.class);
      @SuppressWarnings("unchecked")
      List<Mutation> mutations = (List<Mutation>) mock(List.class);
      @SuppressWarnings("unchecked")
      List<Operation> operations = (List<Operation>) mock(List.class);

      transaction.commit();

      // Act Assert
      assertThatThrownBy(() -> transaction.get(get)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.scan(scan)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.getScanner(scan))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.put(put)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.put(puts)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.delete(delete))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.delete(deletes))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.insert(insert))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.upsert(upsert))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.update(update))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.mutate(mutations))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.batch(operations))
          .isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void crud_AfterRollback_ShouldThrowIllegalStateException() throws RollbackException {
      // Arrange
      Get get = mock(Get.class);
      Scan scan = mock(Scan.class);
      Put put = mock(Put.class);
      @SuppressWarnings("unchecked")
      List<Put> puts = (List<Put>) mock(List.class);
      Delete delete = mock(Delete.class);
      @SuppressWarnings("unchecked")
      List<Delete> deletes = (List<Delete>) mock(List.class);
      Insert insert = mock(Insert.class);
      Upsert upsert = mock(Upsert.class);
      Update update = mock(Update.class);
      @SuppressWarnings("unchecked")
      List<Mutation> mutations = (List<Mutation>) mock(List.class);
      @SuppressWarnings("unchecked")
      List<Operation> operations = (List<Operation>) mock(List.class);

      transaction.rollback();

      // Act Assert
      assertThatThrownBy(() -> transaction.get(get)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.scan(scan)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.getScanner(scan))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.put(put)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.put(puts)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.delete(delete))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.delete(deletes))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.insert(insert))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.upsert(upsert))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.update(update))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.mutate(mutations))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> transaction.batch(operations))
          .isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void commit_ShouldNotThrowAnyException() {
      // Arrange

      // Act Assert
      assertThatCode(() -> transaction.commit()).doesNotThrowAnyException();
    }

    @Test
    public void commit_Twice_ShouldThrowIllegalStateException()
        throws CommitException, UnknownTransactionStatusException {
      // Arrange
      transaction.commit();

      // Act Assert
      assertThatThrownBy(() -> transaction.commit()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void commit_AfterCommitFailed_ShouldThrowIllegalStateException()
        throws TransactionException {
      // Arrange
      doThrow(CommitException.class).when(wrappedTransaction).commit();
      assertThatThrownBy(() -> transaction.commit()).isInstanceOf(CommitException.class);

      // Act Assert
      assertThatThrownBy(() -> transaction.commit()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void commit_AfterRollback_ShouldThrowIllegalStateException() throws RollbackException {
      // Arrange
      transaction.rollback();

      // Act Assert
      assertThatThrownBy(() -> transaction.commit()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void rollback_ShouldNotThrowAnyException() {
      // Arrange

      // Act Assert
      assertThatCode(() -> transaction.rollback()).doesNotThrowAnyException();
    }

    @Test
    public void
        rollback_AfterCommitFailed_ShouldNotThrowAnyExceptionAndNotCallWrappedTransactionRollback()
            throws TransactionException {
      // Arrange
      doThrow(CommitException.class).when(wrappedTransaction).commit();
      assertThatThrownBy(() -> transaction.commit()).isInstanceOf(CommitException.class);

      // Act Assert
      assertThatCode(() -> transaction.rollback()).doesNotThrowAnyException();

      verify(wrappedTransaction, never()).rollback();
    }

    @Test
    public void
        rollback_AfterCommit_ShouldNotThrowAnyExceptionAndNotCallWrappedTransactionRollback()
            throws TransactionException {
      // Arrange
      transaction.commit();

      // Act Assert
      assertThatCode(() -> transaction.rollback()).doesNotThrowAnyException();

      verify(wrappedTransaction, never()).rollback();
    }

    @Test
    public void rollback_Twice_ShouldNotThrowAnyExceptionAndCallWrappedTransactionRollbackOnlyOnce()
        throws RollbackException {
      // Arrange
      transaction.rollback();

      // Act Assert
      assertThatCode(() -> transaction.rollback()).doesNotThrowAnyException();

      verify(wrappedTransaction, only()).rollback();
    }

    @Test
    public void abort_ShouldNotThrowAnyException() {
      // Arrange

      // Act Assert
      assertThatCode(() -> transaction.abort()).doesNotThrowAnyException();
    }

    @Test
    public void
        abort_AfterCommitFailed_ShouldNotThrowAnyExceptionAndNotCallWrappedTransactionAbort()
            throws TransactionException {
      // Arrange
      doThrow(CommitException.class).when(wrappedTransaction).commit();
      assertThatThrownBy(() -> transaction.commit()).isInstanceOf(CommitException.class);

      // Act Assert
      assertThatCode(() -> transaction.abort()).doesNotThrowAnyException();

      verify(wrappedTransaction, never()).abort();
    }

    @Test
    public void abort_AfterCommit_ShouldNotThrowAnyExceptionAndNotCallWrappedTransactionAbort()
        throws TransactionException {
      // Arrange
      transaction.commit();

      // Act Assert
      assertThatCode(() -> transaction.abort()).doesNotThrowAnyException();

      verify(wrappedTransaction, never()).abort();
    }

    @Test
    public void abort_Twice_ShouldNotThrowAnyExceptionAndCallWrappedTransactionAbortOnlyOnce()
        throws AbortException {
      // Arrange
      transaction.abort();

      // Act Assert
      assertThatCode(() -> transaction.abort()).doesNotThrowAnyException();

      verify(wrappedTransaction, only()).abort();
    }

    @Test
    public void crud_ShouldNotRollBackWrappedTransaction() throws Exception {
      // Arrange

      // Act
      for (ThrowableConsumer<DistributedTransaction, CrudException> operation :
          crudOperations().values()) {
        operation.accept(transaction);
      }
      transaction.commit();

      // Assert
      verify(wrappedTransaction, never()).rollback();
      verify(wrappedTransaction).commit();
    }

    @Test
    public void
        crud_WrappedTransactionThrowsCrudException_ShouldThrowSameExceptionAndRollBackWrappedTransaction()
            throws Exception {
      for (Map.Entry<String, ThrowableConsumer<DistributedTransaction, CrudException>> entry :
          crudOperations().entrySet()) {
        // Arrange
        CrudException exception = new CrudException("error", "txId");
        DistributedTransaction wrapped = transactionThrowingOnCrud(exception);
        DistributedTransaction failed =
            new StateManagedDistributedTransactionManager.StateManagedTransaction(wrapped);

        // Act Assert
        assertThatThrownBy(() -> entry.getValue().accept(failed))
            .as(entry.getKey())
            .isSameAs(exception);

        verify(wrapped).rollback();
        assertThatThrownBy(failed::commit)
            .as(entry.getKey())
            .isInstanceOf(IllegalStateException.class)
            .hasCauseReference(exception);
        verify(wrapped, never()).commit();
      }
    }

    @Test
    public void crud_WrappedTransactionThrowsAnyKindOfException_ShouldMakeTransactionFail()
        throws Exception {
      for (Exception exception :
          Arrays.asList(
              new CrudException("error", "txId"),
              new CrudConflictException("conflict", "txId"),
              new IllegalArgumentException("illegal argument"),
              new IllegalStateException("illegal state"),
              new RuntimeException("unexpected"))) {
        // Arrange
        DistributedTransaction wrapped = transactionThrowingOnCrud(exception);
        DistributedTransaction failed =
            new StateManagedDistributedTransactionManager.StateManagedTransaction(wrapped);

        // Act Assert
        assertThatThrownBy(() -> failed.get(mock(Get.class))).isSameAs(exception);

        verify(wrapped).rollback();
        assertThatThrownBy(failed::commit)
            .isInstanceOf(IllegalStateException.class)
            .hasCauseReference(exception);
        verify(wrapped, never()).commit();
      }
    }

    @Test
    public void
        crud_WrappedTransactionThrowsUnsatisfiedConditionException_ShouldKeepTransactionActive()
            throws Exception {
      for (Map.Entry<String, ThrowableConsumer<DistributedTransaction, CrudException>> entry :
          crudOperations().entrySet()) {
        // Arrange
        UnsatisfiedConditionException exception =
            new UnsatisfiedConditionException("unsatisfied", "txId");
        DistributedTransaction wrapped = transactionThrowingOnCrud(exception);
        DistributedTransaction active =
            new StateManagedDistributedTransactionManager.StateManagedTransaction(wrapped);

        // Act Assert
        assertThatThrownBy(() -> entry.getValue().accept(active))
            .as(entry.getKey())
            .isSameAs(exception);

        // The following operation and commit reach the wrapped transaction
        assertThatThrownBy(() -> entry.getValue().accept(active))
            .as(entry.getKey())
            .isSameAs(exception);
        assertThatCode(active::commit).as(entry.getKey()).doesNotThrowAnyException();
        verify(wrapped).commit();
        verify(wrapped, never()).rollback();
      }
    }

    @Test
    public void crud_AfterFailure_ShouldThrowIllegalStateExceptionWithFailureAsCause()
        throws Exception {
      // Arrange
      CrudException exception = new CrudException("error", "txId");
      DistributedTransaction wrapped = transactionThrowingOnCrud(exception);
      DistributedTransaction failed =
          new StateManagedDistributedTransactionManager.StateManagedTransaction(wrapped);
      Get get = mock(Get.class);
      assertThatThrownBy(() -> failed.get(get)).isSameAs(exception);

      // Act Assert
      for (Map.Entry<String, ThrowableConsumer<DistributedTransaction, CrudException>> entry :
          crudOperations().entrySet()) {
        // If the operation reached the wrapped transaction, it would throw the CrudException
        assertThatThrownBy(() -> entry.getValue().accept(failed))
            .as(entry.getKey())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining(CrudException.class.getName())
            .hasMessageContaining("error")
            .hasCauseReference(exception);
      }

      verify(wrapped).get(get);
      verify(wrapped, times(1)).rollback();
    }

    @Test
    public void crud_AfterFailureWithoutMessage_ShouldThrowIllegalStateExceptionWithClassName()
        throws Exception {
      // Arrange
      NullPointerException exception = new NullPointerException();
      doThrow(exception).when(wrappedTransaction).get(any());
      Get get = mock(Get.class);
      assertThatThrownBy(() -> transaction.get(get)).isSameAs(exception);

      // Act Assert
      assertThatThrownBy(() -> transaction.get(get))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining(NullPointerException.class.getName())
          .hasCauseReference(exception);
    }

    @Test
    public void commit_AfterFailure_ShouldThrowIllegalStateExceptionWithoutCommittingWrapped()
        throws Exception {
      // Arrange
      CrudException exception = new CrudException("error", "txId");
      doThrow(exception).when(wrappedTransaction).get(any());
      assertThatThrownBy(() -> transaction.get(mock(Get.class))).isSameAs(exception);

      // Act Assert
      assertThatThrownBy(() -> transaction.commit())
          .isInstanceOf(IllegalStateException.class)
          .hasCauseReference(exception);
      assertThatThrownBy(() -> transaction.commit())
          .isInstanceOf(IllegalStateException.class)
          .hasCauseReference(exception);

      verify(wrappedTransaction, never()).commit();
      verify(wrappedTransaction, times(1)).rollback();
    }

    @Test
    public void rollback_AfterFailure_ShouldNotThrowAnyExceptionAndNotRollBackWrappedAgain()
        throws Exception {
      // Arrange
      doThrow(new CrudException("error", "txId")).when(wrappedTransaction).get(any());
      assertThatThrownBy(() -> transaction.get(mock(Get.class))).isInstanceOf(CrudException.class);

      // Act Assert
      assertThatCode(() -> transaction.rollback()).doesNotThrowAnyException();
      assertThatCode(() -> transaction.rollback()).doesNotThrowAnyException();

      // The wrapped transaction was rolled back only when the operation failed
      verify(wrappedTransaction, times(1)).rollback();

      // After the rollback, the transaction is just a rolled-back one
      assertThatThrownBy(() -> transaction.get(mock(Get.class)))
          .isInstanceOf(IllegalStateException.class)
          .hasNoCause();
      assertThatThrownBy(() -> transaction.commit())
          .isInstanceOf(IllegalStateException.class)
          .hasNoCause();
    }

    @Test
    public void abort_AfterFailure_ShouldNotThrowAnyExceptionAndNotAbortWrapped() throws Exception {
      // Arrange
      doThrow(new CrudException("error", "txId")).when(wrappedTransaction).get(any());
      assertThatThrownBy(() -> transaction.get(mock(Get.class))).isInstanceOf(CrudException.class);

      // Act Assert
      assertThatCode(() -> transaction.abort()).doesNotThrowAnyException();

      verify(wrappedTransaction, never()).abort();
      verify(wrappedTransaction, times(1)).rollback();
      assertThatThrownBy(() -> transaction.get(mock(Get.class)))
          .isInstanceOf(IllegalStateException.class)
          .hasNoCause();
    }

    @Test
    public void rollback_AfterCommitRejectedDueToFailure_ShouldNotCallWrappedTransaction()
        throws Exception {
      // Arrange
      doThrow(new CrudException("error", "txId")).when(wrappedTransaction).get(any());
      assertThatThrownBy(() -> transaction.get(mock(Get.class))).isInstanceOf(CrudException.class);
      assertThatThrownBy(() -> transaction.commit()).isInstanceOf(IllegalStateException.class);

      // Act Assert
      assertThatCode(() -> transaction.rollback()).doesNotThrowAnyException();

      verify(wrappedTransaction, never()).commit();
      verify(wrappedTransaction, times(1)).rollback();
    }

    @Test
    public void crud_WrappedTransactionRollbackFailsOnFailure_ShouldThrowOriginalException()
        throws Exception {
      for (Exception rollbackException :
          Arrays.asList(
              new RollbackException("rollback failed", "txId"),
              new RuntimeException("unexpected"))) {
        // Arrange
        CrudException exception = new CrudException("error", "txId");
        DistributedTransaction wrapped = transactionThrowingOnCrud(exception);
        doThrow(rollbackException).when(wrapped).rollback();
        DistributedTransaction failed =
            new StateManagedDistributedTransactionManager.StateManagedTransaction(wrapped);

        // Act Assert
        assertThatThrownBy(() -> failed.get(mock(Get.class))).isSameAs(exception);

        assertThatThrownBy(failed::commit)
            .isInstanceOf(IllegalStateException.class)
            .hasCauseReference(exception);
        assertThatCode(failed::rollback).doesNotThrowAnyException();
        verify(wrapped, times(1)).rollback();
        verify(wrapped, never()).commit();
      }
    }

    @Test
    public void getScanner_ReturnedScanner_ShouldDelegateToWrappedScanner() throws Exception {
      // Arrange
      Result result = mock(Result.class);
      when(wrappedScanner.one()).thenReturn(Optional.of(result));
      when(wrappedScanner.all()).thenReturn(Arrays.asList(result, result));
      TransactionCrudOperable.Scanner scanner = transaction.getScanner(mock(Scan.class));

      // Act Assert
      assertThat(scanner.one()).containsSame(result);
      assertThat(scanner.all()).containsExactly(result, result);
      scanner.close();

      verify(wrappedScanner).close();
      verify(wrappedTransaction, never()).rollback();
      assertThatCode(() -> transaction.commit()).doesNotThrowAnyException();
    }

    @Test
    public void getScanner_ReturnedScanner_ShouldReadAllRecordsWithSingleIterator()
        throws Exception {
      // Arrange
      Result result1 = mock(Result.class);
      Result result2 = mock(Result.class);
      Result result3 = mock(Result.class);
      when(wrappedScanner.one())
          .thenReturn(Optional.of(result1))
          .thenReturn(Optional.of(result2))
          .thenReturn(Optional.of(result3))
          .thenReturn(Optional.empty());
      TransactionCrudOperable.Scanner scanner = transaction.getScanner(mock(Scan.class));

      // Act
      List<Result> results = new ArrayList<>();
      Iterator<Result> iterator = scanner.iterator();
      results.add(iterator.next());
      // The second call returns the same iterator, so no record is skipped
      Iterator<Result> sameIterator = scanner.iterator();
      while (sameIterator.hasNext()) {
        results.add(sameIterator.next());
      }

      // Assert
      assertThat(sameIterator).isSameAs(iterator);
      assertThat(results).containsExactly(result1, result2, result3);
    }

    @Test
    public void scannerRead_WrappedScannerThrowsCrudException_ShouldMakeTransactionFail()
        throws Exception {
      for (Map.Entry<String, ThrowableConsumer<TransactionCrudOperable.Scanner, CrudException>>
          entry : scannerReads().entrySet()) {
        // Arrange
        CrudException exception = new CrudException("error", "txId");
        DistributedTransaction wrapped = mock(DistributedTransaction.class);
        TransactionCrudOperable.Scanner wrappedScannerThrowing =
            mock(TransactionCrudOperable.Scanner.class);
        when(wrapped.getScanner(any())).thenReturn(wrappedScannerThrowing);
        when(wrappedScannerThrowing.one()).thenThrow(exception);
        when(wrappedScannerThrowing.all()).thenThrow(exception);
        DistributedTransaction failed =
            new StateManagedDistributedTransactionManager.StateManagedTransaction(wrapped);
        TransactionCrudOperable.Scanner scanner = failed.getScanner(mock(Scan.class));

        // Act Assert
        assertThatThrownBy(() -> entry.getValue().accept(scanner))
            .as(entry.getKey())
            .isSameAs(exception);

        verify(wrapped).rollback();
        assertThatThrownBy(failed::commit)
            .as(entry.getKey())
            .isInstanceOf(IllegalStateException.class)
            .hasCauseReference(exception);
        verify(wrapped, never()).commit();
      }
    }

    @Test
    public void scannerRead_WrappedScannerThrowsUnsatisfiedConditionException_ShouldKeepActive()
        throws Exception {
      // Arrange
      UnsatisfiedConditionException exception =
          new UnsatisfiedConditionException("unsatisfied", "txId");
      when(wrappedScanner.one()).thenThrow(exception);
      TransactionCrudOperable.Scanner scanner = transaction.getScanner(mock(Scan.class));

      // Act Assert
      assertThatThrownBy(scanner::one).isSameAs(exception);

      verify(wrappedTransaction, never()).rollback();
      assertThatCode(() -> transaction.commit()).doesNotThrowAnyException();
    }

    @Test
    public void scannerClose_WrappedScannerThrowsException_ShouldMakeTransactionFail()
        throws Exception {
      for (Exception exception :
          Arrays.asList(
              new CrudConflictException("conflict", "txId"),
              new IllegalArgumentException("illegal argument"))) {
        // Arrange
        DistributedTransaction wrapped = mock(DistributedTransaction.class);
        TransactionCrudOperable.Scanner wrappedScannerThrowing =
            mock(TransactionCrudOperable.Scanner.class);
        when(wrapped.getScanner(any())).thenReturn(wrappedScannerThrowing);
        doThrow(exception).when(wrappedScannerThrowing).close();
        DistributedTransaction failed =
            new StateManagedDistributedTransactionManager.StateManagedTransaction(wrapped);
        TransactionCrudOperable.Scanner scanner = failed.getScanner(mock(Scan.class));

        // Act Assert
        assertThatThrownBy(scanner::close).isSameAs(exception);

        verify(wrapped).rollback();
        assertThatThrownBy(failed::commit)
            .isInstanceOf(IllegalStateException.class)
            .hasCauseReference(exception);
        verify(wrapped, never()).commit();
      }
    }

    @Test
    public void scannerIterator_WrappedScannerThrowsCrudException_ShouldMakeTransactionFail()
        throws Exception {
      // Arrange
      CrudException exception = new CrudException("error", "txId");
      when(wrappedScanner.one()).thenThrow(exception);
      TransactionCrudOperable.Scanner scanner = transaction.getScanner(mock(Scan.class));
      Iterator<Result> iterator = scanner.iterator();

      // Act Assert
      assertThatThrownBy(iterator::hasNext)
          .isInstanceOf(RuntimeException.class)
          .hasCauseReference(exception);

      // The failure is the exception that the wrapped scanner threw
      verify(wrappedTransaction).rollback();
      assertThatThrownBy(() -> transaction.commit())
          .isInstanceOf(IllegalStateException.class)
          .hasCauseReference(exception);
    }

    @Test
    public void scannerRead_AfterFailure_ShouldThrowIllegalStateExceptionWithFailureAsCause()
        throws Exception {
      // Arrange
      TransactionCrudOperable.Scanner scanner = transaction.getScanner(mock(Scan.class));
      // The transaction fails in an operation other than the ones of the scanner
      CrudException exception = new CrudException("error", "txId");
      doThrow(exception).when(wrappedTransaction).get(any());
      assertThatThrownBy(() -> transaction.get(mock(Get.class))).isSameAs(exception);

      // Act Assert
      for (Map.Entry<String, ThrowableConsumer<TransactionCrudOperable.Scanner, CrudException>>
          entry : scannerReads().entrySet()) {
        assertThatThrownBy(() -> entry.getValue().accept(scanner))
            .as(entry.getKey())
            .isInstanceOf(IllegalStateException.class)
            .hasCauseReference(exception);
      }
      assertThatThrownBy(() -> scanner.iterator().hasNext())
          .isInstanceOf(IllegalStateException.class)
          .hasCauseReference(exception);

      verify(wrappedScanner, never()).one();
      verify(wrappedScanner, never()).all();
    }

    @Test
    public void scannerClose_AfterFailure_ShouldNotThrowAnyExceptionAndNotCloseWrappedScanner()
        throws Exception {
      // Arrange
      TransactionCrudOperable.Scanner scanner = transaction.getScanner(mock(Scan.class));
      doThrow(new CrudException("error", "txId")).when(wrappedScanner).one();
      doThrow(new CrudException("close failed", "txId")).when(wrappedScanner).close();
      assertThatThrownBy(scanner::one).isInstanceOf(CrudException.class);

      // Act Assert
      assertThatCode(scanner::close).doesNotThrowAnyException();
      assertThatCode(scanner::close).doesNotThrowAnyException();

      verify(wrappedScanner, never()).close();
    }

    @Test
    public void scanner_AfterCommit_ShouldDelegateToWrappedScannerWithoutChangingStatus()
        throws Exception {
      // Arrange
      TransactionCrudOperable.Scanner scanner = transaction.getScanner(mock(Scan.class));
      IllegalStateException exception = new IllegalStateException("closed");
      when(wrappedScanner.one()).thenThrow(exception);
      when(wrappedScanner.all()).thenThrow(exception);
      doThrow(exception).when(wrappedScanner).close();
      transaction.commit();

      // Act Assert
      assertThatThrownBy(scanner::one).isSameAs(exception);
      assertThatThrownBy(scanner::all).isSameAs(exception);
      assertThatThrownBy(scanner::close).isSameAs(exception);

      // The transaction remains a committed one
      verify(wrappedTransaction, never()).rollback();
      assertThatThrownBy(() -> transaction.get(mock(Get.class)))
          .isInstanceOf(IllegalStateException.class)
          .hasNoCause();
    }

    @Test
    public void scanner_AfterRollback_ShouldDelegateToWrappedScannerWithoutChangingStatus()
        throws Exception {
      // Arrange
      TransactionCrudOperable.Scanner scanner = transaction.getScanner(mock(Scan.class));
      IllegalStateException exception = new IllegalStateException("closed");
      when(wrappedScanner.one()).thenThrow(exception);
      when(wrappedScanner.all()).thenThrow(exception);
      doThrow(exception).when(wrappedScanner).close();
      transaction.rollback();

      // Act Assert
      assertThatThrownBy(scanner::one).isSameAs(exception);
      assertThatThrownBy(scanner::all).isSameAs(exception);
      assertThatThrownBy(scanner::close).isSameAs(exception);

      // The transaction remains a rolled-back one
      verify(wrappedTransaction, times(1)).rollback();
      assertThatThrownBy(() -> transaction.get(mock(Get.class)))
          .isInstanceOf(IllegalStateException.class)
          .hasNoCause();
    }

    @Test
    public void markRollbackOnly_ShouldRollBackWrappedAndRejectFollowingOperationsAndCommit()
        throws Exception {
      // Act
      transaction.markRollbackOnly();

      // Assert: the wrapped transaction is rolled back at that point
      verify(wrappedTransaction, times(1)).rollback();

      String message = CoreError.TRANSACTION_MARKED_AS_ROLLBACK_ONLY.buildMessage();
      for (Map.Entry<String, ThrowableConsumer<DistributedTransaction, CrudException>> entry :
          crudOperations().entrySet()) {
        assertThatThrownBy(() -> entry.getValue().accept(transaction))
            .as(entry.getKey())
            .isInstanceOf(IllegalStateException.class)
            .hasMessage(message)
            .hasNoCause();
      }
      assertThatThrownBy(() -> transaction.commit())
          .isInstanceOf(IllegalStateException.class)
          .hasMessage(message)
          .hasNoCause();
      verify(wrappedTransaction, never()).get(any());
      verify(wrappedTransaction, never()).commit();

      // A rollback is accepted, and it doesn't roll back the wrapped transaction again
      transaction.rollback();
      verify(wrappedTransaction, times(1)).rollback();
      assertThatThrownBy(() -> transaction.commit())
          .isInstanceOf(IllegalStateException.class)
          .hasMessage(CoreError.TRANSACTION_NOT_ACTIVE.buildMessage("ROLLED_BACK"));
    }

    @Test
    public void markRollbackOnly_WrappedTransactionRollbackFails_ShouldStillRejectCommit()
        throws Exception {
      for (Exception rollbackException :
          Arrays.asList(
              new RollbackException("rollback failed", "txId"),
              new RuntimeException("unexpected"))) {
        // Arrange
        DistributedTransaction wrapped = mock(DistributedTransaction.class);
        doThrow(rollbackException).when(wrapped).rollback();
        StateManagedDistributedTransactionManager.StateManagedTransaction marked =
            new StateManagedDistributedTransactionManager.StateManagedTransaction(wrapped);

        // Act Assert
        assertThatCode(marked::markRollbackOnly).doesNotThrowAnyException();

        assertThatThrownBy(marked::commit)
            .isInstanceOf(IllegalStateException.class)
            .hasMessage(CoreError.TRANSACTION_MARKED_AS_ROLLBACK_ONLY.buildMessage());
        verify(wrapped, never()).commit();
      }
    }

    @Test
    public void markRollbackOnly_Twice_ShouldDoNothingTheSecondTime() throws Exception {
      transaction.markRollbackOnly();
      transaction.markRollbackOnly();

      verify(wrappedTransaction, times(1)).rollback();
    }

    @Test
    public void markRollbackOnly_AfterFailure_ShouldKeepFailureAsReason() throws Exception {
      // Arrange
      CrudException exception = new CrudException("error", "txId");
      doThrow(exception).when(wrappedTransaction).get(any());
      assertThatThrownBy(() -> transaction.get(mock(Get.class))).isSameAs(exception);

      // Act
      transaction.markRollbackOnly();

      // Assert
      verify(wrappedTransaction, times(1)).rollback();
      assertThatThrownBy(() -> transaction.commit())
          .isInstanceOf(IllegalStateException.class)
          .hasMessage(CoreError.TRANSACTION_ALREADY_FAILED.buildMessage(exception))
          .hasCauseReference(exception);
    }

    @Test
    public void markRollbackOnly_AfterTransactionEnded_ShouldThrowIllegalStateException()
        throws Exception {
      // Arrange
      DistributedTransaction failingToCommit = mock(DistributedTransaction.class);
      doThrow(new CommitException("commit failed", "txId")).when(failingToCommit).commit();

      StateManagedDistributedTransactionManager.StateManagedTransaction committed =
          new StateManagedDistributedTransactionManager.StateManagedTransaction(wrappedTransaction);
      committed.commit();
      StateManagedDistributedTransactionManager.StateManagedTransaction commitFailed =
          new StateManagedDistributedTransactionManager.StateManagedTransaction(failingToCommit);
      assertThatThrownBy(commitFailed::commit).isInstanceOf(CommitException.class);
      StateManagedDistributedTransactionManager.StateManagedTransaction rolledBack =
          new StateManagedDistributedTransactionManager.StateManagedTransaction(
              mock(DistributedTransaction.class));
      rolledBack.rollback();

      // Act Assert
      assertThatThrownBy(committed::markRollbackOnly)
          .isInstanceOf(IllegalStateException.class)
          .hasMessage(CoreError.TRANSACTION_NOT_ACTIVE.buildMessage("COMMITTED"));
      assertThatThrownBy(commitFailed::markRollbackOnly)
          .isInstanceOf(IllegalStateException.class)
          .hasMessage(CoreError.TRANSACTION_NOT_ACTIVE.buildMessage("COMMIT_FAILED"));
      assertThatThrownBy(rolledBack::markRollbackOnly)
          .isInstanceOf(IllegalStateException.class)
          .hasMessage(CoreError.TRANSACTION_NOT_ACTIVE.buildMessage("ROLLED_BACK"));
      verify(wrappedTransaction, never()).rollback();
      verify(failingToCommit, never()).rollback();
    }

    @Test
    public void scanner_AfterMarkRollbackOnly_ShouldRejectReadsAndIgnoreClose() throws Exception {
      // Arrange
      TransactionCrudOperable.Scanner scanner = transaction.getScanner(mock(Scan.class));
      transaction.markRollbackOnly();

      // Act Assert
      for (Map.Entry<String, ThrowableConsumer<TransactionCrudOperable.Scanner, CrudException>>
          entry : scannerReads().entrySet()) {
        assertThatThrownBy(() -> entry.getValue().accept(scanner))
            .as(entry.getKey())
            .isInstanceOf(IllegalStateException.class)
            .hasMessage(CoreError.TRANSACTION_MARKED_AS_ROLLBACK_ONLY.buildMessage());
      }
      assertThatCode(scanner::close).doesNotThrowAnyException();
      verify(wrappedScanner, never()).close();
    }

    private Map<String, ThrowableConsumer<DistributedTransaction, CrudException>> crudOperations() {
      Get get = mock(Get.class);
      Scan scan = mock(Scan.class);
      Put put = mock(Put.class);
      @SuppressWarnings("unchecked")
      List<Put> puts = (List<Put>) mock(List.class);
      Delete delete = mock(Delete.class);
      @SuppressWarnings("unchecked")
      List<Delete> deletes = (List<Delete>) mock(List.class);
      Insert insert = mock(Insert.class);
      Upsert upsert = mock(Upsert.class);
      Update update = mock(Update.class);
      @SuppressWarnings("unchecked")
      List<Mutation> mutations = (List<Mutation>) mock(List.class);
      @SuppressWarnings("unchecked")
      List<Operation> operations = (List<Operation>) mock(List.class);

      Map<String, ThrowableConsumer<DistributedTransaction, CrudException>> crudOperations =
          new LinkedHashMap<>();
      crudOperations.put("get", t -> t.get(get));
      crudOperations.put("scan", t -> t.scan(scan));
      crudOperations.put("getScanner", t -> t.getScanner(scan));
      crudOperations.put("put", t -> t.put(put));
      crudOperations.put("put(List)", t -> t.put(puts));
      crudOperations.put("delete", t -> t.delete(delete));
      crudOperations.put("delete(List)", t -> t.delete(deletes));
      crudOperations.put("insert", t -> t.insert(insert));
      crudOperations.put("upsert", t -> t.upsert(upsert));
      crudOperations.put("update", t -> t.update(update));
      crudOperations.put("mutate", t -> t.mutate(mutations));
      crudOperations.put("batch", t -> t.batch(operations));
      return crudOperations;
    }

    private Map<String, ThrowableConsumer<TransactionCrudOperable.Scanner, CrudException>>
        scannerReads() {
      Map<String, ThrowableConsumer<TransactionCrudOperable.Scanner, CrudException>> scannerReads =
          new LinkedHashMap<>();
      scannerReads.put("one", TransactionCrudOperable.Scanner::one);
      scannerReads.put("all", TransactionCrudOperable.Scanner::all);
      return scannerReads;
    }

    /** Returns a transaction whose CRUD operations all throw the given exception. */
    private DistributedTransaction transactionThrowingOnCrud(Exception exception) {
      List<String> crudMethodNames =
          Arrays.asList(
              "get",
              "scan",
              "getScanner",
              "put",
              "delete",
              "insert",
              "upsert",
              "update",
              "mutate",
              "batch");
      return mock(
          DistributedTransaction.class,
          invocation -> {
            if (crudMethodNames.contains(invocation.getMethod().getName())) {
              throw exception;
            }
            return Mockito.RETURNS_DEFAULTS.answer(invocation);
          });
    }
  }
}

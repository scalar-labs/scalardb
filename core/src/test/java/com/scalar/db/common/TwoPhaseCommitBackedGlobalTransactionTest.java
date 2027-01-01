package com.scalar.db.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.scalar.db.api.TwoPhaseCommitCoordinator;
import com.scalar.db.exception.transaction.CommitConflictException;
import com.scalar.db.exception.transaction.CommitException;
import com.scalar.db.exception.transaction.RollbackException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.exception.transaction.UnknownTransactionStatusException;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

class TwoPhaseCommitBackedGlobalTransactionTest {

  private static final String TX_ID = "tx-1";

  @Mock private TwoPhaseCommitCoordinator coordinator;

  @BeforeEach
  void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
  }

  private TwoPhaseCommitBackedGlobalTransaction transaction() {
    return new TwoPhaseCommitBackedGlobalTransaction(coordinator, TX_ID);
  }

  @Test
  void getId_ShouldReturnTransactionId() {
    assertThat(transaction().getId()).isEqualTo(TX_ID);
  }

  @Test
  void commit_ShouldDelegateToCoordinatorCommit() throws Exception {
    transaction().commit();

    verify(coordinator).commit(TX_ID);
  }

  @Test
  void commit_WhenCoordinatorThrowsTransactionNotFoundException_ShouldThrowCommitConflictException()
      throws Exception {
    TransactionNotFoundException cause = new TransactionNotFoundException("expired", TX_ID);
    doThrow(cause).when(coordinator).commit(TX_ID);

    assertThatThrownBy(() -> transaction().commit())
        .isInstanceOf(CommitConflictException.class)
        .hasCause(cause);
  }

  @Test
  void commit_AfterCommit_ShouldThrowIllegalStateException() throws Exception {
    // Arrange
    TwoPhaseCommitBackedGlobalTransaction transaction = transaction();
    transaction.commit();

    // Act Assert
    assertThatThrownBy(transaction::commit).isInstanceOf(IllegalStateException.class);
    verify(coordinator, times(1)).commit(TX_ID);
  }

  @ParameterizedTest
  @MethodSource("commitFailures")
  void commit_AfterCommitFailed_ShouldThrowIllegalStateException(
      Exception failure, Class<? extends Exception> thrownType) throws Exception {
    // Arrange
    doThrow(failure).when(coordinator).commit(TX_ID);
    TwoPhaseCommitBackedGlobalTransaction transaction = transaction();
    assertThatThrownBy(transaction::commit).isInstanceOf(thrownType);

    // Act Assert
    assertThatThrownBy(transaction::commit).isInstanceOf(IllegalStateException.class);
    verify(coordinator, times(1)).commit(TX_ID);
  }

  @Test
  void commit_AfterRollback_ShouldThrowIllegalStateException() throws Exception {
    // Arrange
    TwoPhaseCommitBackedGlobalTransaction transaction = transaction();
    transaction.rollback();

    // Act Assert
    assertThatThrownBy(transaction::commit).isInstanceOf(IllegalStateException.class);
    verify(coordinator, never()).commit(anyString());
  }

  @Test
  void rollback_ShouldDelegateToCoordinatorRollback() throws Exception {
    transaction().rollback();

    verify(coordinator).rollback(TX_ID);
  }

  @Test
  void rollback_AfterCommit_ShouldNotCallCoordinatorRollback() throws Exception {
    // Arrange
    TwoPhaseCommitBackedGlobalTransaction transaction = transaction();
    transaction.commit();

    // Act Assert
    assertThatCode(transaction::rollback).doesNotThrowAnyException();
    verify(coordinator, never()).rollback(anyString());
  }

  @ParameterizedTest
  @MethodSource("commitFailures")
  void rollback_AfterCommitFailed_ShouldNotCallCoordinatorRollback(
      Exception failure, Class<? extends Exception> thrownType) throws Exception {
    // Arrange
    doThrow(failure).when(coordinator).commit(TX_ID);
    TwoPhaseCommitBackedGlobalTransaction transaction = transaction();
    assertThatThrownBy(transaction::commit).isInstanceOf(thrownType);

    // Act Assert
    assertThatCode(transaction::rollback).doesNotThrowAnyException();
    verify(coordinator, never()).rollback(anyString());
  }

  @Test
  void rollback_Twice_ShouldCallCoordinatorRollbackOnlyOnce() throws Exception {
    // Arrange
    TwoPhaseCommitBackedGlobalTransaction transaction = transaction();
    transaction.rollback();

    // Act Assert
    assertThatCode(transaction::rollback).doesNotThrowAnyException();
    verify(coordinator, times(1)).rollback(TX_ID);
  }

  @Test
  void rollback_AfterCoordinatorRollbackFailed_ShouldNotCallCoordinatorRollbackAgain()
      throws Exception {
    // Arrange
    doThrow(new RollbackException("failed", TX_ID)).when(coordinator).rollback(TX_ID);
    TwoPhaseCommitBackedGlobalTransaction transaction = transaction();
    assertThatThrownBy(transaction::rollback).isInstanceOf(RollbackException.class);

    // Act Assert
    assertThatCode(transaction::rollback).doesNotThrowAnyException();
    verify(coordinator, times(1)).rollback(TX_ID);
  }

  @Test
  void abort_AfterCommit_ShouldNotCallCoordinatorRollback() throws Exception {
    // Arrange
    TwoPhaseCommitBackedGlobalTransaction transaction = transaction();
    transaction.commit();

    // Act Assert
    assertThatCode(transaction::abort).doesNotThrowAnyException();
    verify(coordinator, never()).rollback(anyString());
  }

  private static Stream<Arguments> commitFailures() {
    return Stream.of(
        Arguments.of(new CommitException("failed", TX_ID), CommitException.class),
        Arguments.of(new CommitConflictException("conflict", TX_ID), CommitConflictException.class),
        Arguments.of(
            new UnknownTransactionStatusException("unknown", TX_ID),
            UnknownTransactionStatusException.class),
        // Translated into CommitConflictException by commit()
        Arguments.of(
            new TransactionNotFoundException("expired", TX_ID), CommitConflictException.class),
        Arguments.of(new RuntimeException("failed"), RuntimeException.class));
  }
}

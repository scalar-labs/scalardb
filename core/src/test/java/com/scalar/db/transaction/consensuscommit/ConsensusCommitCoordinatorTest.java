package com.scalar.db.transaction.consensuscommit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.Uninterruptibles;
import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.TwoPhaseCommitParticipant;
import com.scalar.db.api.TwoPhaseCommitParticipant.PreparationResult;
import com.scalar.db.api.TwoPhaseCommitParticipant.WriteSetDetailLevel;
import com.scalar.db.api.TwoPhaseCommitParticipant.WriteSetEntry;
import com.scalar.db.exception.transaction.CommitConflictException;
import com.scalar.db.exception.transaction.CommitException;
import com.scalar.db.exception.transaction.PreparationConflictException;
import com.scalar.db.exception.transaction.PreparationException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.exception.transaction.UnknownTransactionStatusException;
import com.scalar.db.exception.transaction.ValidationConflictException;
import com.scalar.db.exception.transaction.ValidationException;
import com.scalar.db.io.Key;
import com.scalar.db.transaction.consensuscommit.proto.v1.EntryGroup;
import com.scalar.db.transaction.consensuscommit.proto.v1.WriteSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

class ConsensusCommitCoordinatorTest {
  private static final long ANY_COMMITTED_AT = 200L;

  @Mock private CoordinatorCommitHandler coordinatorCommitHandler;
  @Mock private ConsensusCommitConfig config;
  @Mock private DistributedStorage storage;

  private ConsensusCommitCoordinator consensusCommitCoordinator;
  // A Coordinator with thread pools, closed after each test
  @Nullable private ConsensusCommitCoordinator coordinatorWithPools;

  @BeforeEach
  void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
    when(config.isCoordinatorGroupCommitEnabled()).thenReturn(false);
    // Opt in to write-set logging by default so the write-set assertions below see the encoded
    // WriteSet; the opted-out (production default) path has its own tests.
    when(config.isCoordinatorWriteSetLoggingEnabled()).thenReturn(true);
    // The handler generates the committedAt and returns it (in production it stamps the COMMITTED
    // row with it); the orchestrator drives commitRecords with that returned value.
    when(coordinatorCommitHandler.commitState(anyString(), any())).thenReturn(ANY_COMMITTED_AT);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
  }

  @AfterEach
  void tearDown() {
    if (coordinatorWithPools != null) {
      coordinatorWithPools.close();
    }
  }

  @Test
  void constructor_GroupCommitEnabled_ShouldThrowIllegalArgumentException() {
    // Arrange
    when(config.isCoordinatorGroupCommitEnabled()).thenReturn(true);

    // Act Assert
    assertThatThrownBy(() -> new ConsensusCommitCoordinator(coordinatorCommitHandler, config))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void begin_NoTransactionIdGiven_ShouldGenerateAndReturnId() throws Exception {
    // Act
    String id = consensusCommitCoordinator.begin(null, false, Collections.emptyMap());

    // Assert
    assertThat(id).isNotNull().isNotEmpty();
  }

  @Test
  void begin_TransactionIdGiven_ShouldReturnSameId() throws Exception {
    // Act
    String id = consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());

    // Assert
    assertThat(id).isEqualTo("tx-1");
  }

  @Test
  void begin_SameTransactionIdTwice_ShouldThrowTransactionException() throws Exception {
    // Arrange
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());

    // Act Assert
    assertThatThrownBy(
            () -> consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap()))
        .isInstanceOf(TransactionException.class);
  }

  @Test
  void enlist_UnknownTransaction_ShouldThrowTransactionNotFoundException() {
    // Act Assert
    assertThatThrownBy(
            () ->
                consensusCommitCoordinator.enlist("unknown", mock(TwoPhaseCommitParticipant.class)))
        .isInstanceOf(TransactionNotFoundException.class);
  }

  @Test
  void enlist_ShouldInvokeJoinAndTrackParticipant() throws Exception {
    // Arrange
    consensusCommitCoordinator.begin("tx-1", true, Collections.emptyMap());
    TwoPhaseCommitParticipant participant = mock(TwoPhaseCommitParticipant.class);
    when(participant.getId()).thenReturn("participant-1");
    // A writer that also requires validation, so all of its record-level steps are driven.
    when(participant.prepareRecords(anyString(), anyLong(), any()))
        .thenReturn(preparation(writeSet(), true));

    // Act
    consensusCommitCoordinator.enlist("tx-1", participant);

    // Assert — join is invoked with the begin-time readOnly flag and attributes ...
    verify(participant).join("tx-1", true, Collections.emptyMap());
    // ... and the participant is tracked, so a subsequent commit drives its record-level steps.
    consensusCommitCoordinator.commit("tx-1");
    verify(participant).prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    verify(participant).validateRecords("tx-1");
    verify(participant).commitRecords(eq("tx-1"), anyLong());
  }

  @Test
  void enlist_WhenJoinThrows_ShouldNotTrackParticipant() throws Exception {
    // Arrange
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant = mock(TwoPhaseCommitParticipant.class);
    doThrow(new TransactionException("join failed", "tx-1"))
        .when(participant)
        .join("tx-1", false, Collections.emptyMap());

    // Act
    assertThatThrownBy(() -> consensusCommitCoordinator.enlist("tx-1", participant))
        .isInstanceOf(TransactionException.class);

    // Assert — a failed join leaves the participant untracked, so rollback never touches it.
    consensusCommitCoordinator.rollback("tx-1");
    verify(participant, never()).rollbackRecords(anyString());
  }

  @Test
  void enlist_AfterBegin_ShouldJoinOnParticipantAndTrackIt() throws Exception {
    // Arrange
    TwoPhaseCommitParticipant participant = mock(TwoPhaseCommitParticipant.class);
    when(participant.getId()).thenReturn("participant-1");
    when(participant.prepareRecords(anyString(), anyLong(), any())).thenReturn(emptyPreparation());

    // Act
    consensusCommitCoordinator.begin("tx-1", true, Collections.emptyMap());
    consensusCommitCoordinator.enlist("tx-1", participant);

    // Assert — join is invoked on the participant with the begin-time readOnly flag and attributes
    // ...
    verify(participant).join("tx-1", true, Collections.emptyMap());
    // ... and the participant is tracked, so a subsequent commit drives its record-level steps.
    consensusCommitCoordinator.commit("tx-1");
    verify(participant).prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
  }

  @Test
  void commit_ShouldDelegateCommitStateToCoordinatorHandler() throws Exception {
    // Arrange
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — the COMMITTED state write is delegated to the Coordinator-side handler with the
    // transaction id and the encoded write set (the handler generates the committedAt).
    verify(coordinatorCommitHandler).commitState(eq("tx-1"), any());
  }

  @Test
  void commit_WhenCommitStateConflicts_ShouldThrowCommitConflictException() throws Exception {
    // Arrange
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    doThrow(new CommitConflictException("conflict", "tx-1"))
        .when(coordinatorCommitHandler)
        .commitState(anyString(), any());

    // Act Assert
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class);
  }

  @Test
  void commit_WhenCommitStateConflicts_ShouldRollBackPreparedRecordsOnEachParticipant()
      throws Exception {
    // Arrange — prepare/validate succeed on both participants, but the COMMITTED-state write loses
    // a putState race that resolves to ABORTED (CommitConflictException).
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedWritingParticipant("tx-1", "participant-2");
    doThrow(new CommitConflictException("conflict", "tx-1"))
        .when(coordinatorCommitHandler)
        .commitState(anyString(), any());

    // Act Assert — the conflict propagates ...
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class);

    // ... and the PREPARED records are rolled back on every writing participant before it surfaces
    // ...
    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
    // ... while commitRecords is never reached.
    verify(p1, never()).commitRecords(anyString(), anyLong());
    verify(p2, never()).commitRecords(anyString(), anyLong());
  }

  @Test
  void commit_WhenCommitStateConflicts_ShouldRollBackOnlyWritingParticipants() throws Exception {
    // Arrange — commitState loses a putState race (CommitConflictException). The writer holds
    // PREPARED records and a live context; the write-less participant already self-released at
    // prepareRecords, so the Coordinator rolls back only toCommit (the writer), not every
    // participant.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant writer = enlistedWritingParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant writeLess = enlistedParticipant("tx-1", "participant-2");
    doThrow(new CommitConflictException("conflict", "tx-1"))
        .when(coordinatorCommitHandler)
        .commitState(anyString(), any());

    // Act Assert — the conflict propagates ...
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class);

    // ... only the writing participant is rolled back; the self-released one is left untouched.
    verify(writer).rollbackRecords("tx-1");
    verify(writeLess, never()).rollbackRecords(anyString());
  }

  @Test
  void commit_NoWrites_WithWriteOmission_ShouldSkipCommitStateValidateAndCommitRecords()
      throws Exception {
    // Arrange — coordinator-write omission on read-only is enabled (production default). The
    // participant has no writes and requires no validation (prepareRecords returns an empty write
    // set with isValidationRequired() == false).
    when(config.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(true);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant = enlistedParticipant("tx-1");

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — only prepareRecords is driven. The COMMITTED Coordinator state row is not written,
    // and validateRecords / commitRecords are skipped (the participant released its own context at
    // prepareRecords, its last driven step).
    verify(participant).prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    verify(coordinatorCommitHandler, never()).commitState(anyString(), any());
    verify(participant, never()).validateRecords(anyString());
    verify(participant, never()).commitRecords(anyString(), anyLong());
  }

  @Test
  void commit_NoWrites_WithWriteOmission_WhenValidateFails_ShouldRollBackWithoutWritingAborted()
      throws Exception {
    // Arrange — omission enabled, no writes, but the participant requires validation and validation
    // fails.
    when(config.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(true);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant =
        enlistedParticipant("tx-1", "participant-1", preparation(Collections.emptyList(), true));
    doThrow(new ValidationConflictException("validation conflict", "tx-1"))
        .when(participant)
        .validateRecords("tx-1");

    // Act Assert — the validate conflict surfaces as a retriable CommitConflictException. By the
    // validate phase every prepareRecords has returned, so hasWrites authoritatively proves the
    // transaction write-less: no PREPARED record exists anywhere, and the ABORTED state row is
    // omitted (it would never be consulted). Records are still rolled back to release the
    // participants' local resources.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(ValidationConflictException.class);
    verify(coordinatorCommitHandler, never()).abortState(anyString(), any());
    verify(participant).rollbackRecords("tx-1");
  }

  @Test
  void commit_WithWrites_WithWriteOmission_WhenValidateFails_ShouldWriteAbortedAndRollback()
      throws Exception {
    // Arrange — omission enabled, but the participant produced writes and validation fails.
    when(config.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(true);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant =
        enlistedParticipant("tx-1", "participant-1", preparation(writeSet(), true));
    doThrow(new ValidationConflictException("validation conflict", "tx-1"))
        .when(participant)
        .validateRecords("tx-1");

    // Act Assert — PREPARED records exist (hasWrites is true), so the ABORTED state row is written
    // for lazy recovery even though the omission is enabled, now carrying the keys-only write set
    // (validate-phase aborts have the complete aggregate), and the records are rolled back.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(ValidationConflictException.class);
    ArgumentCaptor<WriteSet> captor = ArgumentCaptor.forClass(WriteSet.class);
    verify(coordinatorCommitHandler).abortState(eq("tx-1"), captor.capture());
    WriteSet writeSet = captor.getValue();
    assertThat(writeSet.getEntryGroups().getEntryGroupsList()).hasSize(1);
    EntryGroup group = writeSet.getEntryGroups().getEntryGroups(0);
    assertThat(group.getEntriesList()).hasSize(1);
    assertThat(group.getEntries(0).getParticipantId()).isEqualTo("participant-1");
    verify(participant).rollbackRecords("tx-1");
  }

  @Test
  void
      commit_NoWrites_WithWriteOmission_WhenValidateThrowsTransactionNotFound_ShouldRollBackWithoutWritingAborted()
          throws Exception {
    // Arrange — omission enabled, no writes, validation required, but the participant no longer
    // knows the transaction at validate time (e.g. its context expired between prepare and
    // validate).
    when(config.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(true);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant =
        enlistedParticipant("tx-1", "participant-1", preparation(Collections.emptyList(), true));
    doThrow(new TransactionNotFoundException("transaction not found", "tx-1"))
        .when(participant)
        .validateRecords("tx-1");

    // Act Assert — the exception is rethrown as-is (the facade maps it to a retriable conflict),
    // NOT wrapped in a CommitException. Every prepareRecords has returned, so hasWrites
    // authoritatively proves the transaction write-less and the ABORTED state row is omitted;
    // records are still rolled back to release the participants' local resources.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(TransactionNotFoundException.class);
    verify(coordinatorCommitHandler, never()).abortState(anyString(), any());
    verify(participant).rollbackRecords("tx-1");
  }

  @Test
  void
      commit_WithWrites_WithWriteOmission_WhenValidateThrowsTransactionNotFound_ShouldWriteAbortedAndRollback()
          throws Exception {
    // Arrange — omission enabled, but the participant produced writes and no longer knows the
    // transaction at validate time.
    when(config.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(true);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant =
        enlistedParticipant("tx-1", "participant-1", preparation(writeSet(), true));
    doThrow(new TransactionNotFoundException("transaction not found", "tx-1"))
        .when(participant)
        .validateRecords("tx-1");

    // Act Assert — the exception is rethrown as-is, and PREPARED records exist (hasWrites is
    // true), so the ABORTED state row is written for lazy recovery even though the omission is
    // enabled, now carrying the keys-only write set (validate-phase aborts have the complete
    // aggregate); the records are rolled back.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(TransactionNotFoundException.class);
    ArgumentCaptor<WriteSet> captor = ArgumentCaptor.forClass(WriteSet.class);
    verify(coordinatorCommitHandler).abortState(eq("tx-1"), captor.capture());
    WriteSet writeSet = captor.getValue();
    assertThat(writeSet.getEntryGroups().getEntryGroupsList()).hasSize(1);
    EntryGroup group = writeSet.getEntryGroups().getEntryGroups(0);
    assertThat(group.getEntriesList()).hasSize(1);
    assertThat(group.getEntries(0).getParticipantId()).isEqualTo("participant-1");
    verify(participant).rollbackRecords("tx-1");
  }

  @Test
  void commit_NotReadOnly_WithWriteOmission_WhenPrepareFails_ShouldWriteAbortedAndRollback()
      throws Exception {
    // Arrange — omission enabled and no writes were observed, but the failure happens during the
    // prepare phase of a non-read-only transaction.
    when(config.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(true);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant = enlistedParticipant("tx-1");
    doThrow(new PreparationConflictException("conflict", "tx-1"))
        .when(participant)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));

    // Act Assert — mid-prepare, hasWrites is not trustworthy (the throwing participant never
    // returned its write set and may have left records PREPARED), so the ABORTED state row is
    // still written despite the omission being enabled and no writes having been observed.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(PreparationConflictException.class);
    verify(coordinatorCommitHandler).abortState("tx-1", null);
    verify(participant).rollbackRecords("tx-1");
  }

  @Test
  void commit_ReadOnly_WithWriteOmission_WhenPrepareFails_ShouldRollBackWithoutWritingAborted()
      throws Exception {
    // Arrange — omission enabled and the transaction is read-only, so even a part-way prepare
    // failure cannot have left PREPARED records anywhere (participants reject mutations on a
    // read-only transaction).
    when(config.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(true);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", true, Collections.emptyMap());
    TwoPhaseCommitParticipant participant = enlistedParticipant("tx-1");
    doThrow(new PreparationConflictException("conflict", "tx-1"))
        .when(participant)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));

    // Act Assert — the prepare conflict still surfaces as a retriable CommitConflictException, but
    // no ABORTED state row is written (the static readOnly flag proves the transaction
    // write-less); the participants are still rolled back to release their local resources.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(PreparationConflictException.class);
    verify(coordinatorCommitHandler, never()).abortState(anyString(), any());
    verify(participant).rollbackRecords("tx-1");
  }

  @Test
  void
      commit_ReadOnly_WithWriteOmission_WhenPrepareThrowsTransactionNotFound_ShouldRollBackWithoutWritingAborted()
          throws Exception {
    // Arrange — omission enabled and the transaction is read-only, but the participant no longer
    // knows the transaction while preparing (e.g. its context expired).
    when(config.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(true);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", true, Collections.emptyMap());
    TwoPhaseCommitParticipant participant = enlistedParticipant("tx-1");
    doThrow(new TransactionNotFoundException("transaction not found", "tx-1"))
        .when(participant)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));

    // Act Assert — the exception is rethrown as-is (the facade maps it to a retriable conflict),
    // NOT wrapped in a CommitException. The static readOnly flag proves the transaction
    // write-less, so no ABORTED state row is written; the participants are still rolled back to
    // release their local resources.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(TransactionNotFoundException.class);
    verify(coordinatorCommitHandler, never()).abortState(anyString(), any());
    verify(participant).rollbackRecords("tx-1");
  }

  @Test
  void commit_ReadOnly_WithoutWriteOmission_WhenPrepareFails_ShouldStillWriteAborted()
      throws Exception {
    // Arrange — read-only, but omission disabled (the setUp default): the legacy behavior where
    // every terminated transaction leaves a Coordinator state row is preserved, mirroring the
    // commit-success path's gate.
    consensusCommitCoordinator.begin("tx-1", true, Collections.emptyMap());
    TwoPhaseCommitParticipant participant = enlistedParticipant("tx-1");
    doThrow(new PreparationConflictException("conflict", "tx-1"))
        .when(participant)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));

    // Act Assert
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(PreparationConflictException.class);
    verify(coordinatorCommitHandler).abortState("tx-1", null);
    verify(participant).rollbackRecords("tx-1");
  }

  @Test
  void commit_UnknownTransaction_ShouldThrowTransactionNotFoundException() throws Exception {
    // Act Assert — committing a transaction never begun on this Coordinator is a caller error; no
    // COMMITTED state is written.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("unknown"))
        .isInstanceOf(TransactionNotFoundException.class);
    verify(coordinatorCommitHandler, never()).commitState(anyString(), any());
  }

  @Test
  void rollback_ShouldDriveRollbackRecordsAndReleaseWithoutWritingAbortedState() throws Exception {
    // Arrange
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant = enlistedParticipant("tx-1");

    // Act
    consensusCommitCoordinator.rollback("tx-1");

    // Assert — rollbackRecords is driven on the participant to undo its work and release its local
    // context; no ABORTED state row is written (records are only PREPARED inside commit()).
    verify(participant).rollbackRecords("tx-1");
    verify(coordinatorCommitHandler, never()).abortState(anyString(), any());
  }

  @Test
  void rollback_UnknownTransaction_ShouldBeNoOp() throws Exception {
    // Act — rolling back a transaction never begun (or already finished) is a lenient no-op.
    consensusCommitCoordinator.rollback("unknown");

    // Assert — no ABORTED state is written.
    verify(coordinatorCommitHandler, never()).abortState(anyString(), any());
  }

  @Test
  void releaseTransactionContext_ShouldReleaseContextWithoutDrivingParticipantsOrWritingState()
      throws Exception {
    // Arrange
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant = enlistedWritingParticipant("tx-1", "participant-1");

    // Act
    consensusCommitCoordinator.releaseTransactionContext("tx-1");

    // Assert — reap-only terminal: the participant is NOT contacted (role-local), no Coordinator
    // state row is written, and the context is released so a subsequent commit no longer knows the
    // transaction.
    verify(participant, never()).rollbackRecords(anyString());
    verify(participant, never()).commitRecords(anyString(), anyLong());
    verify(coordinatorCommitHandler, never()).abortState(anyString(), any());
    verify(coordinatorCommitHandler, never()).commitState(anyString(), any());
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(TransactionNotFoundException.class);
  }

  @Test
  void releaseTransactionContext_UnknownTransaction_ShouldBeNoOp() throws Exception {
    // Releasing a transaction never begun (or already finished) is a lenient no-op.
    consensusCommitCoordinator.releaseTransactionContext("unknown");
    verify(coordinatorCommitHandler, never()).abortState(anyString(), any());
    verify(coordinatorCommitHandler, never()).commitState(anyString(), any());
  }

  @Test
  void commit_AfterCommit_ShouldThrowTransactionNotFoundException() throws Exception {
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    consensusCommitCoordinator.commit("tx-1");

    // The context was released by the first commit; a second commit no longer knows the
    // transaction.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(TransactionNotFoundException.class);
  }

  @Test
  void enlist_AfterCommit_ShouldThrowTransactionNotFoundException() throws Exception {
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    consensusCommitCoordinator.commit("tx-1");

    assertThatThrownBy(
            () -> consensusCommitCoordinator.enlist("tx-1", mock(TwoPhaseCommitParticipant.class)))
        .isInstanceOf(TransactionNotFoundException.class);
  }

  @Test
  void rollback_AfterCommit_ShouldBeNoOp() throws Exception {
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    consensusCommitCoordinator.commit("tx-1");

    // Rolling back an already-committed (released) transaction is a lenient no-op, not an error.
    consensusCommitCoordinator.rollback("tx-1");
    verify(coordinatorCommitHandler, never()).abortState(anyString(), any());
  }

  @Test
  void releaseTransactionContext_AfterCommit_ShouldBeNoOp() throws Exception {
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    consensusCommitCoordinator.commit("tx-1");

    // Releasing the context of an already-committed (released) transaction is a lenient no-op: the
    // context was already discarded by commit, so there is nothing to release and no abort is
    // written.
    consensusCommitCoordinator.releaseTransactionContext("tx-1");
    verify(coordinatorCommitHandler, never()).abortState(anyString(), any());
  }

  @Test
  void commit_TwoParticipants_ShouldDriveFullTwoPhaseCommitInEnlistOrder() throws Exception {
    // Arrange — both participants write and require validation, so every record-level step is
    // driven.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 =
        enlistedParticipant(
            "tx-1", "participant-1", preparation(writeSet(), /* validationRequired= */ true));
    TwoPhaseCommitParticipant p2 =
        enlistedParticipant(
            "tx-1", "participant-2", preparation(writeSet(), /* validationRequired= */ true));

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — prepare and validate on each, COMMITTED state written, then commitRecords on each.
    verify(p1).prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    verify(p2).prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    verify(p1).validateRecords("tx-1");
    verify(p2).validateRecords("tx-1");
    // The committedAt the handler returns from commitState is the one passed to every participant's
    // commitRecords, so the COMMITTED state row and the records share one timestamp.
    verify(coordinatorCommitHandler).commitState(eq("tx-1"), any());
    verify(p1).commitRecords("tx-1", ANY_COMMITTED_AT);
    verify(p2).commitRecords("tx-1", ANY_COMMITTED_AT);
  }

  @Test
  void commit_WriteOnlyParticipant_ShouldSkipValidateRecords() throws Exception {
    // Arrange — the participant writes but does not require validation.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant =
        enlistedParticipant("tx-1", "participant-1", preparation(writeSet(), false));

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — validateRecords is skipped; the COMMITTED state row is written and commitRecords
    // runs.
    verify(participant).prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    verify(participant, never()).validateRecords(anyString());
    verify(coordinatorCommitHandler).commitState(eq("tx-1"), any());
    verify(participant).commitRecords(eq("tx-1"), anyLong());
  }

  @Test
  void commit_WriteLessValidatingParticipant_ShouldSkipCommitRecords() throws Exception {
    // Arrange — the participant has no writes but requires validation.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant =
        enlistedParticipant("tx-1", "participant-1", preparation(Collections.emptyList(), true));

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — validateRecords runs, but commitRecords is skipped (no writes to commit).
    verify(participant).prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    verify(participant).validateRecords("tx-1");
    verify(participant, never()).commitRecords(anyString(), anyLong());
  }

  @Test
  void commit_MixedParticipants_ShouldDriveOnlyEachParticipantsRequiredSteps() throws Exception {
    // Arrange — all three participant categories in one transaction, exercising both the
    // toValidate and toCommit list construction at once:
    //   writer:         writes, no validation        -> prepare + commitRecords, no validate
    //   writeLessVal:   no writes, requires validation -> prepare + validate, no commitRecords
    //   writeLessNoVal: no writes, no validation      -> prepare only
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant writer =
        enlistedParticipant("tx-1", "participant-1", preparation(writeSet(), false));
    TwoPhaseCommitParticipant writeLessVal =
        enlistedParticipant("tx-1", "participant-2", preparation(Collections.emptyList(), true));
    TwoPhaseCommitParticipant writeLessNoVal =
        enlistedParticipant("tx-1", "participant-3", preparation(Collections.emptyList(), false));

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — each participant gets exactly the steps it still needs.
    verify(writer).prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    verify(writer, never()).validateRecords(anyString());
    verify(writer).commitRecords(eq("tx-1"), anyLong());

    verify(writeLessVal).prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    verify(writeLessVal).validateRecords("tx-1");
    verify(writeLessVal, never()).commitRecords(anyString(), anyLong());

    verify(writeLessNoVal).prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    verify(writeLessNoVal, never()).validateRecords(anyString());
    verify(writeLessNoVal, never()).commitRecords(anyString(), anyLong());

    // A writer exists, so the COMMITTED Coordinator state row is written.
    verify(coordinatorCommitHandler).commitState(eq("tx-1"), any());
  }

  @Test
  void commit_WhenPrepareFailsOnSecondParticipant_ShouldWriteAbortedAndDriveRollback()
      throws Exception {
    // Arrange
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedParticipant("tx-1", "participant-2");
    doThrow(new PreparationConflictException("conflict on p2", "tx-1"))
        .when(p2)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));

    // Act Assert — the prepare conflict surfaces as a retriable CommitConflictException ...
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(PreparationConflictException.class);

    // ... ABORTED state is written and rollbackRecords is driven on both participants ...
    verify(coordinatorCommitHandler).abortState("tx-1", null);
    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
    // ... and commitState / commitRecords are never reached.
    verify(coordinatorCommitHandler, never()).commitState(anyString(), any());
    verify(p1, never()).commitRecords(anyString(), anyLong());
  }

  @Test
  void
      commit_WhenPrepareThrowsTransactionNotFoundOnSecondParticipant_ShouldAbortRollBackAndRethrow()
          throws Exception {
    // Arrange — the second participant no longer knows the transaction (its local context is gone).
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedParticipant("tx-1", "participant-2");
    doThrow(new TransactionNotFoundException("gone on p2", "tx-1"))
        .when(p2)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));

    // Act Assert — the TransactionNotFoundException surfaces as-is (not wrapped), since a missing
    // participant context means the transaction is gone; the facade maps it to a retriable
    // conflict.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(TransactionNotFoundException.class);

    // ... but the eager cleanup still runs: ABORTED state is written and rollbackRecords is driven
    // on every participant ...
    verify(coordinatorCommitHandler).abortState("tx-1", null);
    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
    // ... and commitState / commitRecords are never reached.
    verify(coordinatorCommitHandler, never()).commitState(anyString(), any());
    verify(p1, never()).commitRecords(anyString(), anyLong());
  }

  @Test
  void
      commit_WhenPrepareThrowsIllegalStateExceptionOnSecondParticipant_ShouldAbortRollBackAndRethrowIt()
          throws Exception {
    // Arrange — the second participant rejects the preparation, e.g. because an earlier operation
    // of the transaction failed on it, after the first one has prepared its records.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedParticipant("tx-1", "participant-2");
    IllegalStateException failure = new IllegalStateException("failed earlier");
    doThrow(failure)
        .when(p2)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));

    // Act Assert — the exception surfaces as-is ...
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1")).isSameAs(failure);

    // ... after the transaction is aborted: ABORTED state is written and rollbackRecords is driven
    // on every participant, so the records PREPARED on the first one do not remain ...
    verify(coordinatorCommitHandler).abortState("tx-1", null);
    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
    // ... and commitState / commitRecords are never reached.
    verify(coordinatorCommitHandler, never()).commitState(anyString(), any());
    verify(p1, never()).commitRecords(anyString(), anyLong());
  }

  @Test
  void commit_WhenValidateFails_ShouldWriteAbortedAndDriveRollback() throws Exception {
    // Arrange — the participant requires validation, and validation fails.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 =
        enlistedParticipant("tx-1", "participant-1", preparation(Collections.emptyList(), true));
    doThrow(new ValidationConflictException("validation conflict", "tx-1"))
        .when(p1)
        .validateRecords("tx-1");

    // Act Assert — the validate conflict surfaces as a retriable CommitConflictException. The
    // ABORTED row is written (omission disabled) and now carries the keys-only write set (empty
    // here, since the transaction is write-less), mirroring the commit path.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(ValidationConflictException.class);
    ArgumentCaptor<WriteSet> captor = ArgumentCaptor.forClass(WriteSet.class);
    verify(coordinatorCommitHandler).abortState(eq("tx-1"), captor.capture());
    // A non-null but empty write set (no entry groups), not null — the write-less validate-phase
    // abort proves the transaction touched no records, mirroring the write-less commit path.
    assertThat(captor.getValue().getEntryGroups().getEntryGroupsList()).isEmpty();
    verify(p1).rollbackRecords("tx-1");
  }

  @Test
  void commit_WhenPrepareFailsWithNonConflict_ShouldWrapAsCommitExceptionAndDriveRollback()
      throws Exception {
    // Arrange — a plain (non-conflict) PreparationException, e.g. an I/O failure during prepare
    // rather than a write conflict.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedParticipant("tx-1");
    doThrow(new PreparationException("prepare failed", "tx-1"))
        .when(p1)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));

    // Act Assert — a non-conflict prepare failure surfaces as a non-retriable CommitException (NOT
    // a retriable CommitConflictException), and the abort path still runs.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitException.class)
        .isNotInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(PreparationException.class);
    verify(coordinatorCommitHandler).abortState("tx-1", null);
    verify(p1).rollbackRecords("tx-1");
  }

  @Test
  void commit_WhenValidateFailsWithNonConflict_ShouldWrapAsCommitExceptionAndDriveRollback()
      throws Exception {
    // Arrange — a plain (non-conflict) ValidationException. The participant must require validation
    // (no writes, validation required) so the Coordinator actually drives validateRecords on it.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 =
        enlistedParticipant(
            "tx-1",
            "participant-1",
            preparation(Collections.emptyList(), /* validationRequired= */ true));
    doThrow(new ValidationException("validation failed", "tx-1")).when(p1).validateRecords("tx-1");

    // Act Assert — a non-conflict validate failure surfaces as a non-retriable CommitException, and
    // the abort path still runs, writing the ABORTED row with the keys-only write set (empty here,
    // since the transaction is write-less).
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitException.class)
        .isNotInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(ValidationException.class);
    ArgumentCaptor<WriteSet> captor = ArgumentCaptor.forClass(WriteSet.class);
    verify(coordinatorCommitHandler).abortState(eq("tx-1"), captor.capture());
    // A non-null but empty write set (no entry groups), not null — the write-less validate-phase
    // abort proves the transaction touched no records, mirroring the write-less commit path.
    assertThat(captor.getValue().getEntryGroups().getEntryGroupsList()).isEmpty();
    verify(p1).rollbackRecords("tx-1");
  }

  @Test
  void commit_WhenCommitRecordsThrows_ShouldSwallowAndComplete() throws Exception {
    // Arrange — a writing participant, so the Coordinator drives commitRecords on it (a write-less
    // participant would be skipped and the doThrow stub below would never fire).
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    doThrow(new RuntimeException("network blip")).when(p1).commitRecords(eq("tx-1"), anyLong());

    // Act Assert — commitRecords is best-effort: the failure is swallowed and commit completes.
    consensusCommitCoordinator.commit("tx-1");
    verify(coordinatorCommitHandler).commitState(eq("tx-1"), any());
  }

  @Test
  void commit_WhenRollbackRecordsThrows_ShouldSwallowAndPropagateOriginal() throws Exception {
    // Arrange
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedParticipant("tx-1");
    doThrow(new PreparationConflictException("conflict", "tx-1"))
        .when(p1)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    doThrow(new RuntimeException("network blip")).when(p1).rollbackRecords("tx-1");

    // Act Assert — rollbackRecords failure is swallowed; the prepare conflict still surfaces (as a
    // CommitConflictException).
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(PreparationConflictException.class);
  }

  @Test
  void commit_TwoParticipants_WhenCommitRecordsThrowsOnFirst_ShouldStillCommitSecond()
      throws Exception {
    // Arrange — both participants write (so commitRecords is driven on each) and commit
    // successfully through prepare/commitState; the first participant's best-effort commitRecords
    // then fails.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedWritingParticipant("tx-1", "participant-2");
    doThrow(new RuntimeException("network blip")).when(p1).commitRecords(eq("tx-1"), anyLong());

    // Act — commitRecords is best-effort, so the first participant's failure is swallowed.
    consensusCommitCoordinator.commit("tx-1");

    // Assert — the second participant's commitRecords is still driven despite the first failing.
    verify(p1).commitRecords(eq("tx-1"), anyLong());
    verify(p2).commitRecords(eq("tx-1"), anyLong());
  }

  @Test
  void commit_TwoParticipants_WhenRollbackRecordsThrowsOnFirst_ShouldStillRollBackSecond()
      throws Exception {
    // Arrange — drive the abort path via a validate conflict on the second participant (which
    // therefore must require validation), then make the first participant's best-effort
    // rollbackRecords fail.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 =
        enlistedParticipant("tx-1", "participant-2", preparation(Collections.emptyList(), true));
    doThrow(new ValidationConflictException("conflict", "tx-1")).when(p2).validateRecords("tx-1");
    doThrow(new RuntimeException("network blip")).when(p1).rollbackRecords("tx-1");

    // Act Assert — the validate conflict still surfaces as a retriable CommitConflictException ...
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class);

    // ... and the second participant's rollbackRecords is still driven despite the first failing.
    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
  }

  @Test
  void rollback_WhenParticipantReportsNotFound_ShouldTreatAsBenignNoOpAndRollBackOthers()
      throws Exception {
    // Arrange — the first participant reports the unknown transaction on its conventional
    // not-found channel (typical for a remote participant that already self-released or was
    // idle-reaped), which the contract defines as an alternative carrier of the no-op outcome.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedParticipant("tx-1", "participant-2");
    doThrow(new TransactionNotFoundException("gone", "tx-1")).when(p1).rollbackRecords("tx-1");

    // Act — the rollback completes normally; the not-found is treated exactly like a no-op return.
    consensusCommitCoordinator.rollback("tx-1");

    // Assert — every participant is still driven.
    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
  }

  @Test
  void commit_WhenAbortStateWriteFailsUnknown_ShouldPropagateUnknownStatusAndNotRollBack()
      throws Exception {
    // Arrange — prepare fails, and writing the ABORTED state genuinely fails with unknown status
    // (a real coordinator failure, not a mere putState conflict, which the handler would resolve to
    // ABORTED).
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedParticipant("tx-1");
    doThrow(new PreparationConflictException("conflict", "tx-1"))
        .when(p1)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    doThrow(new UnknownTransactionStatusException("unknown", "tx-1"))
        .when(coordinatorCommitHandler)
        .abortState(anyString(), any());

    // Act Assert — the ABORTED write's unknown status surfaces (not the retryable prepare
    // conflict), and records are NOT rolled back: the Coordinator state is the source of truth, so
    // lazy recovery reconciles later. Mirrors CommitHandler#abortStateAndRollbackRecordsIfNeeded.
    // The participant's in-memory context, however, is released: commit is terminal on every
    // outcome, so nothing can ever drive the participant again.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(UnknownTransactionStatusException.class);
    verify(p1, never()).rollbackRecords(anyString());
    verify(p1).releaseTransactionContext("tx-1");
  }

  @Test
  void commit_TwoParticipants_WhenAbortStateWriteFailsUnknown_ShouldReleaseBothContexts()
      throws Exception {
    // Arrange — the first participant's prepare fails, driving the internal abort path, and the
    // ABORTED-state write fails with unknown status. Both participants joined, so the
    // abort path holds a context for each.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedParticipant("tx-1", "participant-2");
    doThrow(new PreparationConflictException("conflict", "tx-1"))
        .when(p1)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    doThrow(new UnknownTransactionStatusException("unknown", "tx-1"))
        .when(coordinatorCommitHandler)
        .abortState(anyString(), any());

    // Act Assert — the unknown status surfaces, records are not rolled back on either participant,
    // and the abort path releases every enlisted participant's context (unlike the commit-state
    // path's toCommit scoping, a participant that never prepared still holds an ACTIVE context
    // here).
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(UnknownTransactionStatusException.class);
    verify(p1, never()).rollbackRecords(anyString());
    verify(p2, never()).rollbackRecords(anyString());
    verify(p1).releaseTransactionContext("tx-1");
    verify(p2).releaseTransactionContext("tx-1");
  }

  @Test
  void
      commit_TwoParticipants_WhenAbortStateWriteFailsUnknownAndFirstReleaseFails_ShouldStillReleaseSecond()
          throws Exception {
    // Arrange — the internal abort path with an unknown-status ABORTED write, and the first
    // participant's release itself fails.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedParticipant("tx-1", "participant-2");
    doThrow(new PreparationConflictException("conflict", "tx-1"))
        .when(p1)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    doThrow(new UnknownTransactionStatusException("unknown", "tx-1"))
        .when(coordinatorCommitHandler)
        .abortState(anyString(), any());
    doThrow(new TransactionException("unreachable", "tx-1"))
        .when(p1)
        .releaseTransactionContext("tx-1");

    // Act Assert — the release is best-effort per participant on this path too: the first failure
    // neither masks the unknown status nor stops the second participant's release, and the records
    // are still not rolled back on either participant.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(UnknownTransactionStatusException.class);
    verify(p2).releaseTransactionContext("tx-1");
    verify(p1, never()).rollbackRecords(anyString());
    verify(p2, never()).rollbackRecords(anyString());
  }

  @Test
  void commit_WhenCommitStateWriteFailsUnknown_ShouldPropagateUnknownStatusAndReleaseContexts()
      throws Exception {
    // Arrange — a writing participant, and the COMMITTED state write fails with unknown status.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    doThrow(new UnknownTransactionStatusException("unknown", "tx-1"))
        .when(coordinatorCommitHandler)
        .commitState(anyString(), any());

    // Act Assert — the unknown status surfaces, and the records are neither committed nor rolled
    // back: they stay PREPARED for lazy recovery to resolve against the Coordinator state row
    // (COMMITTED row -> roll-forward; no row -> abort after the transaction lifetime). The
    // participant's in-memory context is released promptly: commit is terminal on every outcome,
    // so nothing can ever drive the participant again, and releaseTransactionContext touches no
    // storage.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(UnknownTransactionStatusException.class);
    verify(p1, never()).commitRecords(anyString(), anyLong());
    verify(p1, never()).rollbackRecords(anyString());
    verify(p1).releaseTransactionContext("tx-1");

    // The Coordinator context is released too (commit is terminal): a retried commit is rejected
    // as unknown.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(TransactionNotFoundException.class);
  }

  @Test
  void
      commit_WhenCommitStateWriteFailsUnknownAndReleaseTransactionContextFails_ShouldStillPropagateUnknown()
          throws Exception {
    // Arrange — the participant's releaseTransactionContext itself fails (e.g. an unreachable
    // remote participant, which is likely correlated with the coordinator-table trouble that
    // caused the unknown status in the first place).
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    doThrow(new UnknownTransactionStatusException("unknown", "tx-1"))
        .when(coordinatorCommitHandler)
        .commitState(anyString(), any());
    doThrow(new TransactionException("unreachable", "tx-1"))
        .when(p1)
        .releaseTransactionContext("tx-1");

    // Act Assert — the release is best-effort: its failure must not mask the unknown status (the
    // participant's context is then reclaimed by its own idle reaping).
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(UnknownTransactionStatusException.class);
  }

  @Test
  void commit_WhenCommitStateWriteFailsUnknown_ShouldReleaseOnlyWritingParticipants()
      throws Exception {
    // Arrange — a writer and a write-less participant; the COMMITTED-state write fails with
    // unknown status. The write-less participant already self-released at prepareRecords, so only
    // toCommit (the writer) still holds a context.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant writer = enlistedWritingParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant writeLess = enlistedParticipant("tx-1", "participant-2");
    doThrow(new UnknownTransactionStatusException("unknown", "tx-1"))
        .when(coordinatorCommitHandler)
        .commitState(anyString(), any());

    // Act Assert — the unknown status surfaces, and only the writing participant is released; the
    // self-released one is left untouched (mirroring the CommitConflictException path's rollback
    // scoping).
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(UnknownTransactionStatusException.class);
    verify(writer).releaseTransactionContext("tx-1");
    verify(writeLess, never()).releaseTransactionContext(anyString());
  }

  @Test
  void
      commit_TwoParticipants_WhenCommitStateWriteFailsUnknownAndFirstReleaseFails_ShouldStillReleaseSecond()
          throws Exception {
    // Arrange — two writing participants; the COMMITTED-state write fails with unknown status and
    // the first participant's release itself fails.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedWritingParticipant("tx-1", "participant-2");
    doThrow(new UnknownTransactionStatusException("unknown", "tx-1"))
        .when(coordinatorCommitHandler)
        .commitState(anyString(), any());
    doThrow(new TransactionException("unreachable", "tx-1"))
        .when(p1)
        .releaseTransactionContext("tx-1");

    // Act Assert — the release is best-effort per participant: the first failure neither masks the
    // unknown status nor stops the second participant's release.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(UnknownTransactionStatusException.class);
    verify(p2).releaseTransactionContext("tx-1");
    verify(p1, never()).commitRecords(anyString(), anyLong());
    verify(p2, never()).commitRecords(anyString(), anyLong());
  }

  @Test
  void enlist_WhenDuplicateParticipantId_ShouldBeNoOp() throws Exception {
    // Arrange — one participant with a given ID is already enlisted.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant original = enlistedParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant duplicate = mock(TwoPhaseCommitParticipant.class);
    when(duplicate.getId()).thenReturn("participant-1");

    // Act — enlisting a second participant that returns the same getId() is a no-op.
    consensusCommitCoordinator.enlist("tx-1", duplicate);

    // Assert — the duplicate is never joined, and only the original participant is tracked (a
    // subsequent commit drives the original, not the duplicate).
    verify(duplicate, never()).join(anyString(), anyBoolean(), anyMap());
    consensusCommitCoordinator.commit("tx-1");
    verify(original).prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));
    verify(duplicate, never()).prepareRecords(anyString(), anyLong(), any());
  }

  @Test
  void
      commit_TwoParticipantsWithWrites_WithWriteOmission_ShouldEncodeWriteSetGroupedByParticipantId()
          throws Exception {
    // Arrange — coordinator-write omission on read-only is enabled, but both participants return a
    // non-empty write set (hasWrites=true), so the COMMITTED state IS written and the write sets
    // are aggregated per participant and stamped with the owning participant id.
    when(config.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(true);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    enlistedParticipantWithWrites(
        "tx-1",
        "participant-1",
        writeSetEntry(WriteSetEntry.Type.WRITE, Key.ofInt("pk", 1), Optional.empty()),
        writeSetEntry(WriteSetEntry.Type.DELETE, Key.ofInt("pk", 2), Optional.empty()));
    enlistedParticipantWithWrites(
        "tx-1",
        "participant-2",
        writeSetEntry(WriteSetEntry.Type.WRITE, Key.ofInt("pk", 3), Optional.empty()));

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — the COMMITTED state is written (hasWrites=true overrides write omission) with a
    // WriteSet that has one EntryGroup per participant, in enlist order, each entry stamped with
    // the owning participant id. Each entry's partition key is asserted too: the participant id
    // alone would not distinguish the two entries of participant-1 from each other, so the
    // assertions would hold even if the encoder emitted one of them twice or swapped them.
    ArgumentCaptor<WriteSet> captor = ArgumentCaptor.forClass(WriteSet.class);
    verify(coordinatorCommitHandler).commitState(eq("tx-1"), captor.capture());
    WriteSet writeSet = captor.getValue();
    assertThat(writeSet.getEntryGroups().getEntryGroupsList()).hasSize(2);

    EntryGroup group1 = writeSet.getEntryGroups().getEntryGroups(0);
    assertThat(group1.getEntriesList()).hasSize(2);
    assertThat(group1.getEntries(0).getParticipantId()).isEqualTo("participant-1");
    assertThat(group1.getEntries(0).getPartitionKey().getColumns(0).getIntValue().getValue())
        .isEqualTo(1);
    assertThat(group1.getEntries(1).getParticipantId()).isEqualTo("participant-1");
    assertThat(group1.getEntries(1).getPartitionKey().getColumns(0).getIntValue().getValue())
        .isEqualTo(2);

    EntryGroup group2 = writeSet.getEntryGroups().getEntryGroups(1);
    assertThat(group2.getEntriesList()).hasSize(1);
    assertThat(group2.getEntries(0).getParticipantId()).isEqualTo("participant-2");
    assertThat(group2.getEntries(0).getPartitionKey().getColumns(0).getIntValue().getValue())
        .isEqualTo(3);
  }

  @Test
  void commit_TwoParticipantsWithWrites_WhenValidateFails_ShouldWriteAbortedWithAggregatedWriteSet()
      throws Exception {
    // Arrange — two writing participants that both require validation; the second fails validation,
    // driving the validate-phase abort. By then every prepareRecords has returned, so the
    // aggregated write set is complete — the same map the commit path would persist.
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 =
        enlistedParticipant(
            "tx-1",
            "participant-1",
            preparation(
                Arrays.asList(
                    writeSetEntry(WriteSetEntry.Type.WRITE, Key.ofInt("pk", 1), Optional.empty()),
                    writeSetEntry(WriteSetEntry.Type.DELETE, Key.ofInt("pk", 2), Optional.empty())),
                /* validationRequired= */ true));
    TwoPhaseCommitParticipant p2 =
        enlistedParticipant(
            "tx-1",
            "participant-2",
            preparation(
                Arrays.asList(
                    writeSetEntry(WriteSetEntry.Type.WRITE, Key.ofInt("pk", 3), Optional.empty())),
                /* validationRequired= */ true));
    doThrow(new ValidationConflictException("validation conflict", "tx-1"))
        .when(p2)
        .validateRecords("tx-1");

    // Act Assert — the ABORTED row carries the same participant-grouped, keys-only write set the
    // commit path encodes (one EntryGroup per participant in enlist order), so active
    // recovery can find the touched records.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(ValidationConflictException.class);
    ArgumentCaptor<WriteSet> captor = ArgumentCaptor.forClass(WriteSet.class);
    verify(coordinatorCommitHandler).abortState(eq("tx-1"), captor.capture());
    WriteSet writeSet = captor.getValue();
    assertThat(writeSet.getEntryGroups().getEntryGroupsList()).hasSize(2);

    EntryGroup group1 = writeSet.getEntryGroups().getEntryGroups(0);
    assertThat(group1.getEntriesList()).hasSize(2);
    assertThat(group1.getEntries(0).getParticipantId()).isEqualTo("participant-1");
    assertThat(group1.getEntries(1).getParticipantId()).isEqualTo("participant-1");

    EntryGroup group2 = writeSet.getEntryGroups().getEntryGroups(1);
    assertThat(group2.getEntriesList()).hasSize(1);
    assertThat(group2.getEntries(0).getParticipantId()).isEqualTo("participant-2");

    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
  }

  @Test
  void commit_WithWrites_WithWriteOmission_WhenPrepareFails_ShouldWriteAbortedState()
      throws Exception {
    // Arrange — write omission enabled, the first participant prepares a non-empty write set and
    // the second participant then fails to prepare, leaving p1's records PREPARED.
    when(config.isCoordinatorWriteOmissionOnReadOnlyEnabled()).thenReturn(true);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 =
        enlistedParticipantWithWrites(
            "tx-1",
            "participant-1",
            writeSetEntry(WriteSetEntry.Type.WRITE, Key.ofInt("pk", 1), Optional.empty()));
    TwoPhaseCommitParticipant p2 = enlistedParticipant("tx-1", "participant-2");
    doThrow(new PreparationConflictException("conflict on p2", "tx-1"))
        .when(p2)
        .prepareRecords(eq("tx-1"), anyLong(), eq(WriteSetDetailLevel.KEYS_ONLY));

    // Act Assert — the prepare conflict surfaces as a retriable CommitConflictException ...
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(PreparationConflictException.class);

    // ... and the ABORTED state row IS written: on a prepare-phase failure hasWrites is not
    // trustworthy, so only the static readOnly flag can justify the omission, and this
    // transaction is not read-only — unlike
    // commit_ReadOnly_WithWriteOmission_WhenPrepareFails_ShouldRollBackWithoutWritingAborted,
    // where the row is omitted. Both participants are rolled back, undoing p1's PREPARED records.
    verify(coordinatorCommitHandler).abortState("tx-1", null);
    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
  }

  @Test
  void commit_WhenWriteSetLoggingDisabled_ShouldSkipEncodingAndPassNullWriteSet() throws Exception {
    // Arrange — write-set logging is opted out (the production default), so the tx_write_set
    // Coordinator column is not part of the schema and no WriteSet may be persisted.
    when(config.isCoordinatorWriteSetLoggingEnabled()).thenReturn(false);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant =
        enlistedParticipantWithWrites(
            "tx-1",
            "participant-1",
            writeSetEntry(WriteSetEntry.Type.WRITE, Key.ofInt("pk", 1), Optional.empty()));

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — the COMMITTED state row is still written (the transaction has writes) but carries no
    // write set, and the records are committed as usual.
    verify(coordinatorCommitHandler).commitState("tx-1", null);
    verify(participant).commitRecords(eq("tx-1"), anyLong());
  }

  @Test
  void commit_WhenValidateFailsAndWriteSetLoggingDisabled_ShouldSkipEncodingAndPassNullWriteSet()
      throws Exception {
    // Arrange — write-set logging is opted out; the participant produced writes and requires
    // validation, and validation fails, driving the validate-phase abort.
    when(config.isCoordinatorWriteSetLoggingEnabled()).thenReturn(false);
    consensusCommitCoordinator = new ConsensusCommitCoordinator(coordinatorCommitHandler, config);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant =
        enlistedParticipant("tx-1", "participant-1", preparation(writeSet(), true));
    doThrow(new ValidationConflictException("validation conflict", "tx-1"))
        .when(participant)
        .validateRecords("tx-1");

    // Act Assert — the ABORTED row is still written for lazy recovery (PREPARED records exist) but
    // carries no write set, unlike the same abort with logging opted in.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(ValidationConflictException.class);
    verify(coordinatorCommitHandler).abortState("tx-1", null);
    verify(participant).rollbackRecords("tx-1");
  }

  @Test
  void commit_ParallelEnabled_ShouldPrepareParticipantsConcurrently() throws Exception {
    // Arrange
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    CountDownLatch allStarted = new CountDownLatch(3);
    AtomicBoolean concurrent = new AtomicBoolean(true);
    for (int i = 1; i <= 3; i++) {
      TwoPhaseCommitParticipant participant = participant("participant-" + i);
      doAnswer(
              invocation -> {
                allStarted.countDown();
                if (!Uninterruptibles.awaitUninterruptibly(allStarted, 10, TimeUnit.SECONDS)) {
                  concurrent.set(false);
                }
                return writePreparation();
              })
          .when(participant)
          .prepareRecords(anyString(), anyLong(), any());
      consensusCommitCoordinator.enlist("tx-1", participant);
    }

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert
    assertThat(concurrent).isTrue();
  }

  @Test
  void commit_ParallelEnabled_WhenLaterParticipantFinishesPreparingFirst_ShouldKeepEnlistOrder()
      throws Exception {
    // Arrange — participant-1 finishes preparing after participant-2.
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = participant("participant-1");
    doAnswer(
            invocation -> {
              Uninterruptibles.sleepUninterruptibly(300, TimeUnit.MILLISECONDS);
              return writePreparation();
            })
        .when(p1)
        .prepareRecords(anyString(), anyLong(), any());
    consensusCommitCoordinator.enlist("tx-1", p1);
    enlistedWritingParticipant("tx-1", "participant-2");

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — the write set lists the participants in enlist order, not in completion order.
    ArgumentCaptor<WriteSet> captor = ArgumentCaptor.forClass(WriteSet.class);
    verify(coordinatorCommitHandler).commitState(eq("tx-1"), captor.capture());
    List<EntryGroup> groups = captor.getValue().getEntryGroups().getEntryGroupsList();
    assertThat(groups).hasSize(2);
    assertThat(groups.get(0).getEntries(0).getParticipantId()).isEqualTo("participant-1");
    assertThat(groups.get(1).getEntries(0).getParticipantId()).isEqualTo("participant-2");
  }

  @Test
  void commit_ParallelEnabled_WhenPrepareConflictsOnOne_ShouldAbortOnlyAfterAllPreparesFinish()
      throws Exception {
    // Arrange — participant-2 fails right away, while the others take a while to prepare.
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    AtomicInteger finishedPrepares = new AtomicInteger();
    TwoPhaseCommitParticipant p1 = slowlyPreparingParticipant("participant-1", finishedPrepares);
    TwoPhaseCommitParticipant p2 = participant("participant-2");
    when(p2.prepareRecords(anyString(), anyLong(), any()))
        .thenThrow(new PreparationConflictException("conflict", "tx-1"));
    consensusCommitCoordinator.enlist("tx-1", p2);
    TwoPhaseCommitParticipant p3 = slowlyPreparingParticipant("participant-3", finishedPrepares);
    AtomicInteger finishedPreparesAtAbort = new AtomicInteger(-1);
    doAnswer(
            invocation -> {
              finishedPreparesAtAbort.set(finishedPrepares.get());
              return null;
            })
        .when(coordinatorCommitHandler)
        .abortState(anyString(), any());

    // Act Assert
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(PreparationConflictException.class);
    assertThat(finishedPreparesAtAbort).hasValue(2);
    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
    verify(p3).rollbackRecords("tx-1");
    verify(coordinatorCommitHandler, never()).commitState(anyString(), any());
  }

  @Test
  void
      commit_ParallelEnabled_WhenConflictFinishesBeforeOtherPrepareFailure_ShouldThrowCommitConflictException()
          throws Exception {
    // Arrange
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    PreparationConflictException first = new PreparationConflictException("first", "tx-1");
    PreparationException second = new PreparationException("second", "tx-1");
    failingPreparingParticipant("participant-1", first, 0);
    failingPreparingParticipant("participant-2", second, 300);

    // Act
    Throwable thrown = catchThrowable(() -> consensusCommitCoordinator.commit("tx-1"));

    // Assert — the failure that finished first decides the category; the other is suppressed.
    assertThat(thrown).isExactlyInstanceOf(CommitConflictException.class).hasCause(first);
    assertThat(first.getSuppressed()).containsExactly(second);
  }

  @Test
  void
      commit_ParallelEnabled_WhenOtherPrepareFailureFinishesBeforeConflict_ShouldThrowCommitException()
          throws Exception {
    // Arrange
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    PreparationException first = new PreparationException("first", "tx-1");
    PreparationConflictException second = new PreparationConflictException("second", "tx-1");
    failingPreparingParticipant("participant-1", first, 0);
    failingPreparingParticipant("participant-2", second, 300);

    // Act
    Throwable thrown = catchThrowable(() -> consensusCommitCoordinator.commit("tx-1"));

    // Assert
    assertThat(thrown).isExactlyInstanceOf(CommitException.class).hasCause(first);
    assertThat(first.getSuppressed()).containsExactly(second);
  }

  @Test
  void
      commit_ParallelEnabled_WhenPrepareThrowsIllegalStateException_ShouldAbortOnlyAfterAllPreparesFinishAndRethrowIt()
          throws Exception {
    // Arrange — participant-2 rejects the preparation right away, while the others take a while to
    // prepare.
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    AtomicInteger finishedPrepares = new AtomicInteger();
    TwoPhaseCommitParticipant p1 = slowlyPreparingParticipant("participant-1", finishedPrepares);
    TwoPhaseCommitParticipant p2 = participant("participant-2");
    IllegalStateException failure = new IllegalStateException("failed earlier");
    when(p2.prepareRecords(anyString(), anyLong(), any())).thenThrow(failure);
    consensusCommitCoordinator.enlist("tx-1", p2);
    TwoPhaseCommitParticipant p3 = slowlyPreparingParticipant("participant-3", finishedPrepares);
    AtomicInteger finishedPreparesAtAbort = new AtomicInteger(-1);
    doAnswer(
            invocation -> {
              finishedPreparesAtAbort.set(finishedPrepares.get());
              return null;
            })
        .when(coordinatorCommitHandler)
        .abortState(anyString(), any());

    // Act Assert
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1")).isSameAs(failure);
    assertThat(finishedPreparesAtAbort).hasValue(2);
    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
    verify(p3).rollbackRecords("tx-1");
    verify(coordinatorCommitHandler, never()).commitState(anyString(), any());
  }

  @Test
  void commit_ParallelEnabled_WhenValidateConflicts_ShouldAbortWithoutWaitingForOtherValidates()
      throws Exception {
    // Arrange — participant-1 fails validation, while participant-2's validation is blocked.
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 =
        enlistedParticipant("tx-1", "participant-1", preparation(writeSet(), true));
    doThrow(new ValidationConflictException("conflict", "tx-1")).when(p1).validateRecords("tx-1");
    TwoPhaseCommitParticipant p2 =
        enlistedParticipant("tx-1", "participant-2", preparation(writeSet(), true));
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch blockedValidateFinished = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              try {
                if (!Uninterruptibles.awaitUninterruptibly(release, 10, TimeUnit.SECONDS)) {
                  throw new AssertionError("The call was not released");
                }
              } finally {
                blockedValidateFinished.countDown();
              }
              return null;
            })
        .when(p2)
        .validateRecords("tx-1");

    // Act
    Throwable thrown = catchThrowable(() -> consensusCommitCoordinator.commit("tx-1"));

    // Assert — the commit is aborted while participant-2 is still validating.
    assertThat(thrown)
        .isInstanceOf(CommitConflictException.class)
        .hasCauseInstanceOf(ValidationConflictException.class);
    assertThat(blockedValidateFinished.getCount()).isEqualTo(1);
    verify(coordinatorCommitHandler).abortState(eq("tx-1"), any());
    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
    release.countDown();
    assertThat(blockedValidateFinished.await(10, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void commit_ParallelEnabled_WhenValidateThrowsTransactionNotFound_ShouldAbortAndThrowIt()
      throws Exception {
    // Arrange
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 =
        enlistedParticipant("tx-1", "participant-1", preparation(writeSet(), true));
    TwoPhaseCommitParticipant p2 =
        enlistedParticipant("tx-1", "participant-2", preparation(writeSet(), true));
    TransactionNotFoundException failure = new TransactionNotFoundException("not found", "tx-1");
    doThrow(failure).when(p2).validateRecords("tx-1");

    // Act Assert
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1")).isSameAs(failure);
    verify(coordinatorCommitHandler).abortState(eq("tx-1"), any());
    verify(p1).rollbackRecords("tx-1");
    verify(p2).rollbackRecords("tx-1");
  }

  @Test
  void commit_ParallelEnabled_ShouldCommitRecordsConcurrentlyEvenIfOneFails() throws Exception {
    // Arrange
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    CountDownLatch allStarted = new CountDownLatch(3);
    AtomicBoolean concurrent = new AtomicBoolean(true);
    List<TwoPhaseCommitParticipant> participants = new ArrayList<>();
    for (int i = 1; i <= 3; i++) {
      TwoPhaseCommitParticipant participant =
          enlistedWritingParticipant("tx-1", "participant-" + i);
      boolean fails = i == 2;
      doAnswer(
              invocation -> {
                allStarted.countDown();
                if (!Uninterruptibles.awaitUninterruptibly(allStarted, 10, TimeUnit.SECONDS)) {
                  concurrent.set(false);
                }
                if (fails) {
                  throw new CommitException("failed", "tx-1");
                }
                return null;
              })
          .when(participant)
          .commitRecords(anyString(), anyLong());
      participants.add(participant);
    }

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — the failure of one is best-effort and does not affect the others.
    assertThat(concurrent).isTrue();
    for (TwoPhaseCommitParticipant participant : participants) {
      verify(participant).commitRecords("tx-1", ANY_COMMITTED_AT);
    }
  }

  @Test
  void commit_ParallelEnabled_WhenCommitStateConflicts_ShouldRollBackWritersConcurrently()
      throws Exception {
    // Arrange
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    CountDownLatch allStarted = new CountDownLatch(2);
    AtomicBoolean concurrent = new AtomicBoolean(true);
    for (int i = 1; i <= 2; i++) {
      TwoPhaseCommitParticipant participant =
          enlistedWritingParticipant("tx-1", "participant-" + i);
      doAnswer(
              invocation -> {
                allStarted.countDown();
                if (!Uninterruptibles.awaitUninterruptibly(allStarted, 10, TimeUnit.SECONDS)) {
                  concurrent.set(false);
                }
                return null;
              })
          .when(participant)
          .rollbackRecords(anyString());
    }
    doThrow(new CommitConflictException("conflict", "tx-1"))
        .when(coordinatorCommitHandler)
        .commitState(anyString(), any());

    // Act Assert
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class);
    assertThat(concurrent).isTrue();
  }

  @Test
  void
      commit_ParallelEnabled_WhenCommitStateWriteFailsUnknown_ShouldReleaseContextsOnCallingThread()
          throws Exception {
    // Arrange
    useParallelCoordinator(true);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    Thread caller = Thread.currentThread();
    AtomicInteger releasesOnCaller = new AtomicInteger();
    List<TwoPhaseCommitParticipant> participants = new ArrayList<>();
    for (int i = 1; i <= 2; i++) {
      TwoPhaseCommitParticipant participant =
          enlistedWritingParticipant("tx-1", "participant-" + i);
      doAnswer(
              invocation -> {
                if (Thread.currentThread() == caller) {
                  releasesOnCaller.incrementAndGet();
                }
                return null;
              })
          .when(participant)
          .releaseTransactionContext(anyString());
      participants.add(participant);
    }
    doThrow(new UnknownTransactionStatusException("unknown", "tx-1"))
        .when(coordinatorCommitHandler)
        .commitState(anyString(), any());

    // Act Assert — the release stays serial and synchronous, even with asynchronous commit.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(UnknownTransactionStatusException.class);
    assertThat(releasesOnCaller).hasValue(2);
    for (TwoPhaseCommitParticipant participant : participants) {
      verify(participant, never()).commitRecords(anyString(), anyLong());
      verify(participant, never()).rollbackRecords(anyString());
    }
  }

  @Test
  void rollback_ParallelEnabled_ShouldRollBackParticipantsConcurrently() throws Exception {
    // Arrange
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    CountDownLatch allStarted = new CountDownLatch(3);
    AtomicBoolean concurrent = new AtomicBoolean(true);
    for (int i = 1; i <= 3; i++) {
      TwoPhaseCommitParticipant participant = enlistedParticipant("tx-1", "participant-" + i);
      doAnswer(
              invocation -> {
                allStarted.countDown();
                if (!Uninterruptibles.awaitUninterruptibly(allStarted, 10, TimeUnit.SECONDS)) {
                  concurrent.set(false);
                }
                return null;
              })
          .when(participant)
          .rollbackRecords(anyString());
    }

    // Act
    consensusCommitCoordinator.rollback("tx-1");

    // Assert
    assertThat(concurrent).isTrue();
  }

  @Test
  void commit_ParallelEnabled_SingleParticipant_ShouldDriveItOnCallingThread() throws Exception {
    // Arrange
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    Thread caller = Thread.currentThread();
    List<Thread> threads = Collections.synchronizedList(new ArrayList<>());
    TwoPhaseCommitParticipant participant = participant("participant-1");
    doAnswer(
            invocation -> {
              threads.add(Thread.currentThread());
              return preparation(writeSet(), true);
            })
        .when(participant)
        .prepareRecords(anyString(), anyLong(), any());
    doAnswer(
            invocation -> {
              threads.add(Thread.currentThread());
              return null;
            })
        .when(participant)
        .validateRecords(anyString());
    doAnswer(
            invocation -> {
              threads.add(Thread.currentThread());
              return null;
            })
        .when(participant)
        .commitRecords(anyString(), anyLong());
    consensusCommitCoordinator.enlist("tx-1", participant);

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert
    assertThat(threads).containsExactly(caller, caller, caller);
  }

  @Test
  void commit_NoWritingParticipant_ShouldNotHandCommitStepToAsyncExecutor() throws Exception {
    // Arrange
    when(config.isAsyncCommitEnabled()).thenReturn(true);
    when(config.getParallelExecutorCount()).thenReturn(16);
    AsyncExecutor asyncExecutor = spy(new AsyncExecutor(config));
    consensusCommitCoordinator =
        new ConsensusCommitCoordinator(
            storage, coordinatorCommitHandler, config, new ParallelExecutor(config), asyncExecutor);
    coordinatorWithPools = consensusCommitCoordinator;
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    enlistedParticipant("tx-1", "participant-1");
    enlistedParticipant("tx-1", "participant-2");

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert
    verify(asyncExecutor, never()).commitRecords(any(), anyString());
  }

  @Test
  void commit_AsyncCommitEnabled_ShouldReturnBeforeCommitRecordsCompletes() throws Exception {
    // Arrange
    useParallelCoordinator(true);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedWritingParticipant("tx-1", "participant-2");
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch commitRecordsFinished = new CountDownLatch(2);
    for (TwoPhaseCommitParticipant participant : Arrays.asList(p1, p2)) {
      doAnswer(
              invocation -> {
                try {
                  if (!Uninterruptibles.awaitUninterruptibly(release, 10, TimeUnit.SECONDS)) {
                    throw new AssertionError("The call was not released");
                  }
                } finally {
                  commitRecordsFinished.countDown();
                }
                return null;
              })
          .when(participant)
          .commitRecords(anyString(), anyLong());
    }

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — commit() returned while the records are still being committed in the background.
    assertThat(commitRecordsFinished.getCount()).isEqualTo(2);
    release.countDown();
    assertThat(commitRecordsFinished.await(10, TimeUnit.SECONDS)).isTrue();
    verify(p1).commitRecords("tx-1", ANY_COMMITTED_AT);
    verify(p2).commitRecords("tx-1", ANY_COMMITTED_AT);
  }

  @Test
  void commit_AsyncCommitDisabled_ShouldWaitForCommitRecords() throws Exception {
    // Arrange
    useParallelCoordinator(false);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    AtomicInteger committed = new AtomicInteger();
    for (int i = 1; i <= 2; i++) {
      TwoPhaseCommitParticipant participant =
          enlistedWritingParticipant("tx-1", "participant-" + i);
      doAnswer(
              invocation -> {
                Uninterruptibles.sleepUninterruptibly(200, TimeUnit.MILLISECONDS);
                committed.incrementAndGet();
                return null;
              })
          .when(participant)
          .commitRecords(anyString(), anyLong());
    }

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert
    assertThat(committed).hasValue(2);
  }

  @Test
  void commit_AsyncRollbackEnabled_WhenPrepareFails_ShouldThrowBeforeRollbackRecordsCompletes()
      throws Exception {
    // Arrange
    useParallelCoordinator(true);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = participant("participant-2");
    when(p2.prepareRecords(anyString(), anyLong(), any()))
        .thenThrow(new PreparationConflictException("conflict", "tx-1"));
    consensusCommitCoordinator.enlist("tx-1", p2);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch rollbackFinished = blockRollbackRecords(release, p1, p2);

    // Act Assert — the ABORTED state is written synchronously, and the exception is thrown while
    // the records are still being rolled back in the background.
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class);
    verify(coordinatorCommitHandler).abortState(eq("tx-1"), any());
    assertThat(rollbackFinished.getCount()).isEqualTo(2);
    release.countDown();
    assertThat(rollbackFinished.await(10, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void
      commit_AsyncRollbackEnabled_WhenCommitStateConflicts_ShouldThrowBeforeRollbackRecordsCompletes()
          throws Exception {
    // Arrange
    useParallelCoordinator(true);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedWritingParticipant("tx-1", "participant-2");
    doThrow(new CommitConflictException("conflict", "tx-1"))
        .when(coordinatorCommitHandler)
        .commitState(anyString(), any());
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch rollbackFinished = blockRollbackRecords(release, p1, p2);

    // Act Assert
    assertThatThrownBy(() -> consensusCommitCoordinator.commit("tx-1"))
        .isInstanceOf(CommitConflictException.class);
    assertThat(rollbackFinished.getCount()).isEqualTo(2);
    release.countDown();
    assertThat(rollbackFinished.await(10, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void rollback_AsyncRollbackEnabled_ShouldReturnBeforeRollbackRecordsCompletes() throws Exception {
    // Arrange
    useParallelCoordinator(true);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedParticipant("tx-1", "participant-2");
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch rollbackFinished = blockRollbackRecords(release, p1, p2);

    // Act
    consensusCommitCoordinator.rollback("tx-1");

    // Assert
    assertThat(rollbackFinished.getCount()).isEqualTo(2);
    release.countDown();
    assertThat(rollbackFinished.await(10, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void commit_AsyncCommitEnabled_WhenCommitRecordsFails_ShouldNotThrow() throws Exception {
    // Arrange
    useParallelCoordinator(true);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedWritingParticipant("tx-1", "participant-2");
    doThrow(new CommitException("failed", "tx-1")).when(p1).commitRecords(anyString(), anyLong());

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert
    verify(p1, timeout(10_000)).commitRecords("tx-1", ANY_COMMITTED_AT);
    verify(p2, timeout(10_000)).commitRecords("tx-1", ANY_COMMITTED_AT);
  }

  @Test
  void close_ShouldWaitForAsyncCommitRecordsAndThenCloseStorage() throws Exception {
    // Arrange
    useParallelCoordinator(true);
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant p1 = enlistedWritingParticipant("tx-1", "participant-1");
    TwoPhaseCommitParticipant p2 = enlistedWritingParticipant("tx-1", "participant-2");
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger committed = new AtomicInteger();
    for (TwoPhaseCommitParticipant participant : Arrays.asList(p1, p2)) {
      doAnswer(
              invocation -> {
                if (!Uninterruptibles.awaitUninterruptibly(release, 10, TimeUnit.SECONDS)) {
                  throw new AssertionError("The call was not released");
                }
                committed.incrementAndGet();
                return null;
              })
          .when(participant)
          .commitRecords(anyString(), anyLong());
    }
    AtomicInteger committedAtStorageClose = new AtomicInteger(-1);
    doAnswer(
            invocation -> {
              committedAtStorageClose.set(committed.get());
              return null;
            })
        .when(storage)
        .close();
    consensusCommitCoordinator.commit("tx-1");

    // Act
    CompletableFuture<Void> closing = CompletableFuture.runAsync(consensusCommitCoordinator::close);

    // Assert — close() waits for the records to be committed before it closes the storage.
    Uninterruptibles.sleepUninterruptibly(300, TimeUnit.MILLISECONDS);
    assertThat(closing).isNotDone();
    release.countDown();
    closing.get(10, TimeUnit.SECONDS);
    assertThat(committedAtStorageClose).hasValue(2);
  }

  @Test
  void close_ShouldCloseAsyncExecutorThenParallelExecutorThenStorage() {
    // Arrange
    ParallelExecutor parallelExecutor = mock(ParallelExecutor.class);
    AsyncExecutor asyncExecutor = mock(AsyncExecutor.class);
    ConsensusCommitCoordinator coordinator =
        new ConsensusCommitCoordinator(
            storage, coordinatorCommitHandler, config, parallelExecutor, asyncExecutor);

    // Act
    coordinator.close();

    // Assert
    InOrder inOrder = inOrder(asyncExecutor, parallelExecutor, storage);
    inOrder.verify(asyncExecutor).close();
    inOrder.verify(parallelExecutor).close();
    inOrder.verify(storage).close();
  }

  @Test
  void commit_AfterClose_WithSingleParticipant_ShouldStillCommitRecords() throws Exception {
    // Arrange
    useParallelCoordinator(true);
    consensusCommitCoordinator.close();
    consensusCommitCoordinator.begin("tx-1", false, Collections.emptyMap());
    TwoPhaseCommitParticipant participant = enlistedWritingParticipant("tx-1", "participant-1");

    // Act
    consensusCommitCoordinator.commit("tx-1");

    // Assert — the closed executors run the step on the calling thread instead of dropping it.
    verify(participant).commitRecords("tx-1", ANY_COMMITTED_AT);
  }

  // Replaces consensusCommitCoordinator with one that calls the participants of every step in
  // parallel on a real thread pool, and that commits and rolls back the records asynchronously
  // when async is true.
  private void useParallelCoordinator(boolean async) {
    when(config.isParallelPreparationEnabled()).thenReturn(true);
    when(config.isParallelValidationEnabled()).thenReturn(true);
    when(config.isParallelCommitEnabled()).thenReturn(true);
    when(config.isParallelRollbackEnabled()).thenReturn(true);
    when(config.isAsyncCommitEnabled()).thenReturn(async);
    when(config.isAsyncRollbackEnabled()).thenReturn(async);
    when(config.getParallelExecutorCount()).thenReturn(16);
    consensusCommitCoordinator =
        new ConsensusCommitCoordinator(
            storage,
            coordinatorCommitHandler,
            config,
            new ParallelExecutor(config),
            new AsyncExecutor(config));
    coordinatorWithPools = consensusCommitCoordinator;
  }

  // A participant that is not enlisted yet, so that its steps can be stubbed before enlisting it.
  private static TwoPhaseCommitParticipant participant(String participantId) {
    TwoPhaseCommitParticipant participant = mock(TwoPhaseCommitParticipant.class);
    when(participant.getId()).thenReturn(participantId);
    return participant;
  }

  // An enlisted writing participant that takes a while to prepare, and counts when it finishes.
  private TwoPhaseCommitParticipant slowlyPreparingParticipant(
      String participantId, AtomicInteger finishedPrepares) throws Exception {
    TwoPhaseCommitParticipant participant = participant(participantId);
    doAnswer(
            invocation -> {
              Uninterruptibles.sleepUninterruptibly(300, TimeUnit.MILLISECONDS);
              finishedPrepares.incrementAndGet();
              return writePreparation();
            })
        .when(participant)
        .prepareRecords(anyString(), anyLong(), any());
    consensusCommitCoordinator.enlist("tx-1", participant);
    return participant;
  }

  // An enlisted participant whose prepareRecords throws the failure after the delay.
  private void failingPreparingParticipant(
      String participantId, PreparationException failure, long delayMillis) throws Exception {
    TwoPhaseCommitParticipant participant = participant(participantId);
    doAnswer(
            invocation -> {
              Uninterruptibles.sleepUninterruptibly(delayMillis, TimeUnit.MILLISECONDS);
              throw failure;
            })
        .when(participant)
        .prepareRecords(anyString(), anyLong(), any());
    consensusCommitCoordinator.enlist("tx-1", participant);
  }

  // Makes rollbackRecords of the participants block until the latch is released, and returns a
  // latch that counts down as each of them finishes.
  private static CountDownLatch blockRollbackRecords(
      CountDownLatch release, TwoPhaseCommitParticipant... participants) throws Exception {
    CountDownLatch finished = new CountDownLatch(participants.length);
    for (TwoPhaseCommitParticipant participant : participants) {
      doAnswer(
              invocation -> {
                try {
                  if (!Uninterruptibles.awaitUninterruptibly(release, 10, TimeUnit.SECONDS)) {
                    throw new AssertionError("The call was not released");
                  }
                } finally {
                  finished.countDown();
                }
                return null;
              })
          .when(participant)
          .rollbackRecords(anyString());
    }
    return finished;
  }

  private TwoPhaseCommitParticipant enlistedParticipant(String transactionId) throws Exception {
    return enlistedParticipant(transactionId, "participant-1");
  }

  private TwoPhaseCommitParticipant enlistedParticipant(String transactionId, String participantId)
      throws Exception {
    return enlistedParticipant(transactionId, participantId, emptyPreparation());
  }

  private TwoPhaseCommitParticipant enlistedParticipant(
      String transactionId, String participantId, PreparationResult preparationResult)
      throws Exception {
    TwoPhaseCommitParticipant participant = mock(TwoPhaseCommitParticipant.class);
    when(participant.getId()).thenReturn(participantId);
    when(participant.prepareRecords(anyString(), anyLong(), any())).thenReturn(preparationResult);
    consensusCommitCoordinator.enlist(transactionId, participant);
    return participant;
  }

  // An enlisted participant that produces a write (so the Coordinator drives commitRecords on it).
  private TwoPhaseCommitParticipant enlistedWritingParticipant(
      String transactionId, String participantId) throws Exception {
    return enlistedParticipant(transactionId, participantId, writePreparation());
  }

  private static PreparationResult preparation(
      List<WriteSetEntry> writeSet, boolean validationRequired) {
    return new PreparationResult() {
      @Override
      public List<WriteSetEntry> getWriteSet() {
        return writeSet;
      }

      @Override
      public boolean isValidationRequired() {
        return validationRequired;
      }

      @Override
      public boolean isCommitRequired() {
        // Mirrors ConsensusCommitParticipant: committing is required iff there are PREPARED
        // records.
        return !writeSet.isEmpty();
      }
    };
  }

  // A PreparationResult carrying no writes and not requiring validation.
  private static PreparationResult emptyPreparation() {
    return preparation(Collections.emptyList(), false);
  }

  // A PreparationResult carrying a single write and not requiring validation.
  private static PreparationResult writePreparation() {
    return preparation(writeSet(), false);
  }

  // A non-empty write set (one entry) with valid fields so the Coordinator can encode it for the
  // COMMITTED state row. Enough to make the participant count as a writer.
  private static List<WriteSetEntry> writeSet() {
    return Collections.singletonList(
        new WriteSetEntry() {
          @Override
          public Type getType() {
            return Type.WRITE;
          }

          @Override
          public String getNamespaceName() {
            return "ns";
          }

          @Override
          public String getTableName() {
            return "tbl";
          }

          @Override
          public Key getPartitionKey() {
            return Key.ofInt("pk", 1);
          }

          @Override
          public Optional<Key> getClusteringKey() {
            return Optional.empty();
          }
        });
  }

  // Enlists a participant whose prepareRecords returns the given (non-empty) write set, so
  // commit() exercises the hasWrites=true aggregation/encoding path.
  private TwoPhaseCommitParticipant enlistedParticipantWithWrites(
      String transactionId, String participantId, WriteSetEntry... entries) throws Exception {
    TwoPhaseCommitParticipant participant = mock(TwoPhaseCommitParticipant.class);
    when(participant.getId()).thenReturn(participantId);
    List<WriteSetEntry> writeSet = Arrays.asList(entries);
    // Non-empty write set, so isCommitRequired() is true (the Coordinator drives commitRecords and
    // aggregates the write set); validation is not required for these encoding-focused tests.
    when(participant.prepareRecords(anyString(), anyLong(), any()))
        .thenReturn(preparation(writeSet, /* validationRequired= */ false));
    consensusCommitCoordinator.enlist(transactionId, participant);
    return participant;
  }

  // A minimal WriteSetEntry stub sufficient for encoding, which records record identities only.
  // The namespace/table are stubbed non-null because the encoder sets them on the proto.
  private static WriteSetEntry writeSetEntry(
      WriteSetEntry.Type type, Key partitionKey, Optional<Key> clusteringKey) {
    WriteSetEntry entry = mock(WriteSetEntry.class);
    when(entry.getType()).thenReturn(type);
    when(entry.getNamespaceName()).thenReturn("ns");
    when(entry.getTableName()).thenReturn("tbl");
    when(entry.getPartitionKey()).thenReturn(partitionKey);
    when(entry.getClusteringKey()).thenReturn(clusteringKey);
    return entry;
  }
}

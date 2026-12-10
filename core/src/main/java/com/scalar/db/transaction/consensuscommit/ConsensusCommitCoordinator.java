package com.scalar.db.transaction.consensuscommit;

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.annotations.VisibleForTesting;
import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.TwoPhaseCommitCoordinator;
import com.scalar.db.api.TwoPhaseCommitParticipant;
import com.scalar.db.api.TwoPhaseCommitParticipant.PreparationResult;
import com.scalar.db.api.TwoPhaseCommitParticipant.WriteSetDetailLevel;
import com.scalar.db.api.TwoPhaseCommitParticipant.WriteSetEntry;
import com.scalar.db.common.CoreError;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.exception.transaction.CommitConflictException;
import com.scalar.db.exception.transaction.CommitException;
import com.scalar.db.exception.transaction.PreparationConflictException;
import com.scalar.db.exception.transaction.PreparationException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.exception.transaction.UnknownTransactionStatusException;
import com.scalar.db.exception.transaction.ValidationConflictException;
import com.scalar.db.exception.transaction.ValidationException;
import com.scalar.db.service.StorageFactory;
import com.scalar.db.transaction.consensuscommit.proto.v1.WriteSet;
import com.scalar.db.util.ThrowableFunction;
import com.scalar.db.util.ThrowableSupplier;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Consensus-commit-backed {@link TwoPhaseCommitCoordinator} implementation.
 *
 * <p>Drives the two-phase commit protocol across the participants enlisted in a transaction
 * (prepare -&gt; validate -&gt; write COMMITTED state -&gt; commit records, with the abort/rollback
 * path on failure) and holds the per-transaction state in an in-memory map keyed by canonical
 * transaction ID. Each entry records the enlisted participants and the read-only flag and
 * attributes passed at {@code begin}. The map is cleaned up after every {@code commit} or {@code
 * rollback}.
 *
 * <p>As {@link CommitHandler} does for a single transaction, it calls the participants of each step
 * in parallel, and runs the commit and the rollback of the records asynchronously, with its own
 * {@link ParallelExecutor} and {@link AsyncExecutor}, as configured with the same properties
 * ({@code parallel_preparation}, {@code parallel_validation}, {@code parallel_commit}, {@code
 * parallel_rollback}, {@code async_commit}, and {@code async_rollback}). The asynchronous steps
 * drive the participants after {@code commit} or {@code rollback} returns, so {@link #close()}
 * waits for them, and the Coordinator must be closed before the participants it drives.
 *
 * <p>TODO: support group commit on the new Coordinator. The {@code WriteSet} persistence proto's
 * {@code child_id} (group-commit dimension) and {@code participant_id} (two-phase-commit dimension)
 * are orthogonal and already compose, and {@link CoordinatorStateAccessor#getState(String)} already
 * resolves full (parent + child) transaction IDs. The remaining work is reserving a group-commit
 * slot in {@code begin} (so the transaction ID becomes a full key) and routing the COMMITTED-state
 * write through the group-commit variant of the Coordinator-side handler.
 */
@ThreadSafe
public class ConsensusCommitCoordinator implements TwoPhaseCommitCoordinator {
  private static final Logger logger = LoggerFactory.getLogger(ConsensusCommitCoordinator.class);

  private final DistributedStorage storage;
  private final CoordinatorCommitHandler coordinatorCommitHandler;
  private final ParallelExecutor parallelExecutor;
  private final AsyncExecutor asyncExecutor;
  private final boolean coordinatorWriteOmissionOnReadOnlyEnabled;
  private final boolean coordinatorWriteSetLoggingEnabled;

  private final ConcurrentMap<String, CoordinatorContext> contexts = new ConcurrentHashMap<>();

  public ConsensusCommitCoordinator(DatabaseConfig databaseConfig) {
    ConsensusCommitConfig config = new ConsensusCommitConfig(databaseConfig);
    throwIfGroupCommitIsEnabled(config);
    StorageFactory storageFactory = StorageFactory.create(databaseConfig.getProperties());
    this.storage = storageFactory.getStorage();
    this.coordinatorCommitHandler =
        new CoordinatorCommitHandler(new CoordinatorStateAccessor(storage, config));
    this.parallelExecutor = new ParallelExecutor(config);
    this.asyncExecutor = new AsyncExecutor(config);
    this.coordinatorWriteOmissionOnReadOnlyEnabled =
        config.isCoordinatorWriteOmissionOnReadOnlyEnabled();
    this.coordinatorWriteSetLoggingEnabled = config.isCoordinatorWriteSetLoggingEnabled();
  }

  @VisibleForTesting
  ConsensusCommitCoordinator(
      CoordinatorCommitHandler coordinatorCommitHandler, ConsensusCommitConfig config) {
    this(
        null,
        coordinatorCommitHandler,
        config,
        new ParallelExecutor(config),
        new AsyncExecutor(config));
  }

  @VisibleForTesting
  @SuppressFBWarnings("EI_EXPOSE_REP2")
  ConsensusCommitCoordinator(
      DistributedStorage storage,
      CoordinatorCommitHandler coordinatorCommitHandler,
      ConsensusCommitConfig config,
      ParallelExecutor parallelExecutor,
      AsyncExecutor asyncExecutor) {
    throwIfGroupCommitIsEnabled(config);
    this.storage = storage;
    this.coordinatorCommitHandler = checkNotNull(coordinatorCommitHandler);
    this.parallelExecutor = checkNotNull(parallelExecutor);
    this.asyncExecutor = checkNotNull(asyncExecutor);
    this.coordinatorWriteOmissionOnReadOnlyEnabled =
        config.isCoordinatorWriteOmissionOnReadOnlyEnabled();
    this.coordinatorWriteSetLoggingEnabled = config.isCoordinatorWriteSetLoggingEnabled();
  }

  // TODO: Remove this guard once group commit is supported on the new Coordinator (see the class
  // Javadoc).
  private static void throwIfGroupCommitIsEnabled(ConsensusCommitConfig config) {
    if (CoordinatorGroupCommitter.isEnabled(config)) {
      throw new IllegalArgumentException(
          "Group commit is not yet supported on the new Coordinator implementation");
    }
  }

  @Override
  public String begin(
      @Nullable String transactionId, boolean readOnly, Map<String, String> attributes)
      throws TransactionException {
    // Use the caller-supplied ID when present; otherwise generate one.
    String canonical = transactionId != null ? transactionId : UUID.randomUUID().toString();
    CoordinatorContext existing =
        contexts.putIfAbsent(canonical, new CoordinatorContext(canonical, readOnly, attributes));
    if (existing != null) {
      throw new TransactionException(
          CoreError.TRANSACTION_ALREADY_EXISTS.buildMessage(), canonical);
    }
    return canonical;
  }

  @Override
  public void enlist(String transactionId, TwoPhaseCommitParticipant participant)
      throws TransactionException {
    CoordinatorContext context = getContext(transactionId);
    synchronized (context) {
      context.checkActive();
      // Enlisting is idempotent per participant ID: if a participant with the same getId() is
      // already enlisted, this is a no-op (the participant is not enlisted again). commit() keys
      // each participant's write set by getId(), so enlisting the same ID twice would otherwise
      // merge into one EntryGroup and misattribute the persisted records.
      for (TwoPhaseCommitParticipant enlisted : context.participants) {
        if (enlisted.getId().equals(participant.getId())) {
          return;
        }
      }
      // Invoke TwoPhaseCommitParticipant.join first; only on success do we add the participant to
      // the list so subsequent commit/rollback drives only successfully-enlisted participants.
      participant.join(transactionId, context.readOnly, context.attributes);
      context.participants.add(participant);
    }
  }

  @Override
  public void commit(String transactionId)
      throws CommitException, UnknownTransactionStatusException, TransactionNotFoundException {
    CoordinatorContext context = getContext(transactionId);
    synchronized (context) {
      context.checkActive();
      try {
        List<TwoPhaseCommitParticipant> participants = context.participants;

        // Key each participant's write set by its stable ID so the persisted commit-state proto is
        // stamped with the owning participant.
        Map<String, List<WriteSetEntry>> writeSetsByParticipant = new LinkedHashMap<>();

        // A write-less transaction (every participant returns an empty write set) writes no
        // COMMITTED Coordinator state row when coordinator-write omission on read-only is enabled.
        // The abort path applies the same omission when the transaction is known write-less (see
        // the knownWriteLess arguments below and abortAndRollbackRecords).
        boolean hasWrites = false;

        // Drive only the steps each participant still needs (mirroring CommitHandler, minus the
        // one-phase fast path): validateRecords only where the prepare result reports it required,
        // and commitRecords only where the prepare result reports it required. A participant whose
        // later steps are all skipped releases its own context at its last driven step, so the
        // Coordinator must not drive it again.
        List<TwoPhaseCommitParticipant> toValidate = new ArrayList<>(participants.size());
        List<TwoPhaseCommitParticipant> toCommit = new ArrayList<>(participants.size());

        long preparedAt = System.currentTimeMillis();
        List<PreparationResult> results;
        try {
          results =
              parallelExecutor.prepareParticipants(
                  tasks(
                      participants,
                      participant ->
                          participant.prepareRecords(
                              transactionId, preparedAt, WriteSetDetailLevel.KEYS_ONLY)),
                  transactionId);
        } catch (PreparationException e) {
          // Prepare failed. Abort the transaction and roll back every participant: writers undo
          // their PREPARED records; others (not yet prepared, or already self-released) just
          // release, and rollbackRecords is a no-op for an already-released participant. When the
          // participants are prepared in parallel, this runs only after every prepareRecords has
          // finished, so the rollback never runs ahead of a preparation. hasWrites is not computed
          // yet here — the write sets are collected only once every prepareRecords has returned,
          // and a participant that threw part-way through never returned its write set — so only
          // the static readOnly flag can prove the transaction write-less. The prepare phase is
          // internal to commit(), so the failure is reported as a commit-level exception: a
          // conflict as CommitConflictException so the caller's retry logic still sees it as
          // retriable, anything else as CommitException.
          abortAndRollbackRecords(transactionId, context.readOnly, participants);
          if (e instanceof PreparationConflictException) {
            throw new CommitConflictException(e.getMessage(), e, e.getTransactionId().orElse(null));
          }
          throw new CommitException(e.getMessage(), e, e.getTransactionId().orElse(null));
        } catch (TransactionNotFoundException e) {
          // A participant no longer knows this transaction while preparing (its local context is
          // gone, e.g. it expired). The transaction cannot commit: abort it and roll back the
          // records already PREPARED on the other participants, then surface the
          // TransactionNotFoundException as-is (the facade maps it to a retriable conflict). As
          // above, hasWrites is not computed yet, so only readOnly counts.
          abortAndRollbackRecords(transactionId, context.readOnly, participants);
          throw e;
        } catch (IllegalStateException e) {
          // A participant rejected the preparation, e.g. because an earlier operation of the
          // transaction failed on it, so the transaction can only be rolled back. The other
          // participants may already hold PREPARED records, and commit() ends the transaction
          // whatever its outcome, so nothing else would roll them back: abort the transaction and
          // roll back every participant as above, then surface the exception as-is. As above, only
          // readOnly counts. A participant reports a failure of its storage or communication as a
          // PreparationException, so any other unchecked exception is unexpected: it propagates
          // without the rollback, and the records are left to lazy recovery, as in CommitHandler.
          abortAndRollbackRecords(transactionId, context.readOnly, participants);
          throw e;
        }

        // The results are in the order of the participants, so the write set keeps the order in
        // which the participants were enlisted, whichever finished preparing first
        for (int i = 0; i < participants.size(); i++) {
          TwoPhaseCommitParticipant participant = participants.get(i);
          PreparationResult result = results.get(i);
          List<WriteSetEntry> entries = result.getWriteSet();
          // hasWrites tracks whether any participant produced PREPARED records; it gates writing
          // the COMMITTED Coordinator state row.
          if (!entries.isEmpty()) {
            hasWrites = true;
          }
          // Drive validateRecords only on participants that still require it; a participant that
          // does not has already self-released its context if validateRecords was its last step.
          if (result.isValidationRequired()) {
            toValidate.add(participant);
          }
          // Drive commitRecords only on participants that still require it. A write-less
          // participant requires no commit and has already self-released its context
          // (commitRecords would be a no-op); isCommitRequired is kept in agreement with that
          // self-release. See ConsensusCommitParticipant#prepareRecords / #validateRecords.
          if (result.isCommitRequired()) {
            toCommit.add(participant);
          }
          writeSetsByParticipant
              .computeIfAbsent(participant.getId(), k -> new ArrayList<>())
              .addAll(entries);
        }

        try {
          parallelExecutor.validateParticipants(
              tasks(
                  toValidate,
                  participant -> {
                    participant.validateRecords(transactionId);
                    return null;
                  }),
              transactionId);
        } catch (ValidationException e) {
          // Validate failed. Unlike the prepare-phase failures above, every prepareRecords has
          // returned by now, so hasWrites authoritatively reflects every participant's write set
          // and can prove the transaction write-less (matching CommitHandler, which gates its
          // abort on the snapshot it owns). The failure is reported as a commit-level exception,
          // mirroring the prepare phase: a conflict as CommitConflictException, anything else as
          // CommitException.
          abortAndRollbackRecords(transactionId, !hasWrites, writeSetsByParticipant, participants);
          if (e instanceof ValidationConflictException) {
            throw new CommitConflictException(e.getMessage(), e, e.getTransactionId().orElse(null));
          }
          throw new CommitException(e.getMessage(), e, e.getTransactionId().orElse(null));
        } catch (TransactionNotFoundException e) {
          // A participant no longer knows this transaction while validating. As above, hasWrites
          // is authoritative at this point.
          abortAndRollbackRecords(transactionId, !hasWrites, writeSetsByParticipant, participants);
          throw e;
        }

        long committedAt;
        if (isCoordinatorStateWriteRequired(hasWrites)) {
          try {
            committedAt = commitState(transactionId, writeSetsByParticipant);
          } catch (CommitConflictException e) {
            // The COMMITTED-state write lost a putState race that resolved to ABORTED: the
            // transaction is aborted. Only participants with writes still hold PREPARED records
            // (and a live context); roll those back before surfacing it.
            rollbackRecords(transactionId, toCommit);
            throw e;
          } catch (UnknownTransactionStatusException e) {
            // The COMMITTED-state write's outcome is unknown: the records must stay PREPARED for
            // lazy recovery to resolve against the Coordinator state row, so neither commitRecords
            // nor rollbackRecords may run. The participants' in-memory contexts are useless either
            // way — commit is terminal on every outcome (the finally below releases this
            // Coordinator's context), so nothing can ever drive them again. Release them promptly
            // instead of leaving them to each participant's own idle reaping
            // (releaseTransactionContext touches no storage).
            for (TwoPhaseCommitParticipant participant : toCommit) {
              bestEffortReleaseTransactionContext(participant, transactionId);
            }
            throw e;
          }
        } else {
          // Write-less transaction with the Coordinator write omitted: no participant has writes,
          // so toCommit is empty and committedAt is an unused placeholder.
          committedAt = preparedAt;
        }
        commitRecords(transactionId, toCommit, committedAt);
      } finally {
        context.markReleased();
        releaseResources(transactionId);
      }
    }
  }

  @Override
  public void rollback(String transactionId) {
    CoordinatorContext context = contexts.get(transactionId);
    if (context == null) {
      // Unknown or already-finished transaction: nothing to roll back. Lenient no-op (unlike
      // commit, which treats an unknown transaction as a caller error).
      return;
    }
    synchronized (context) {
      if (context.isReleased()) {
        // Already terminated by a concurrent commit/rollback; nothing to roll back.
        return;
      }
      try {
        // This is an application rollback. Records are only ever PREPARED inside commit() (which
        // handles its own abort and releases the context), so nothing is PREPARED here: no storage
        // rollback and no ABORTED state write happen (an absent Coordinator state row is treated as
        // ABORTED by lazy recovery). rollbackRecords is driven on each participant only to release
        // its resources — close scanners and discard its in-memory snapshot/context.
        rollbackRecords(transactionId, context.participants);
      } finally {
        context.markReleased();
        releaseResources(transactionId);
      }
    }
  }

  @Override
  public void releaseTransactionContext(String transactionId) {
    CoordinatorContext context = contexts.get(transactionId);
    if (context == null) {
      // Unknown or already-released transaction: nothing to release.
      return;
    }
    synchronized (context) {
      if (context.isReleased()) {
        // Already terminated by a concurrent commit/rollback/release; nothing to do.
        return;
      }
      // Reap-only terminal: discard this Coordinator's in-memory state only. Unlike rollback(), the
      // participants are NOT contacted (each role reaps its own context independently), and no
      // Coordinator state row is written and no record is mutated — the durable outcome is left to
      // lazy recovery, which uses the Coordinator state row if one was already written (its absence
      // is resolved as an abort).
      context.markReleased();
      releaseResources(transactionId);
    }
  }

  @Override
  public void close() {
    // The asynchronous steps run their tasks on the parallel executor, so wait for them first
    asyncExecutor.close();
    parallelExecutor.close();
    storage.close();
  }

  // Aborts the transaction and rolls back the PREPARED records on every participant.
  //
  // knownWriteLess reports whether the transaction provably has no writes anywhere — the static
  // readOnly flag on a prepare-phase failure, or the observed !hasWrites once every prepareRecords
  // has returned (see the call sites in commit()). When it is true and coordinator-write omission
  // on read-only is enabled, the ABORTED Coordinator state row is skipped, mirroring the
  // commit-success path's COMMITTED-row gate (and CommitHandler's abort path, which gates on the
  // snapshot it owns): no PREPARED record exists for lazy recovery to consult the row for, and
  // skipping the write also avoids surfacing a spurious UnknownTransactionStatusException from a
  // failed abortState whose outcome is in fact fully known. When the omission is disabled, the row
  // is written regardless.
  //
  // For a transaction NOT known write-less, the ABORTED row is written unconditionally: records
  // may be left PREPARED, and writing ABORTED lets lazy recovery abort them on the next read
  // instead of leaving them locked until the transaction lifetime expires.
  //
  // writeSetsByParticipant is the aggregated per-participant write set (keys only) to persist on
  // the ABORTED row, or null to persist none. The validate-phase abort paths call this form with
  // the complete aggregate — by then every prepareRecords has returned, so it is the same map the
  // commit path persists — mirroring CommitHandler, which persists the keys-only write set on its
  // own abort path. The prepare-phase paths use the overload below, which persists none.
  private void abortAndRollbackRecords(
      String transactionId,
      boolean knownWriteLess,
      @Nullable Map<String, List<WriteSetEntry>> writeSetsByParticipant,
      List<TwoPhaseCommitParticipant> participants)
      throws UnknownTransactionStatusException {
    if (isCoordinatorStateWriteRequired(!knownWriteLess)) {
      try {
        abortState(transactionId, writeSetsByParticipant);
      } catch (UnknownTransactionStatusException e) {
        // The ABORTED-state write's outcome is unknown: the records stay PREPARED for lazy
        // recovery (mirroring CommitHandler, records are not rolled back on an unknown abort). The
        // participants' in-memory contexts are just as unreachable as on the commit-state path —
        // commit is terminal on every outcome — so release them promptly without touching storage.
        for (TwoPhaseCommitParticipant participant : participants) {
          bestEffortReleaseTransactionContext(participant, transactionId);
        }
        throw e;
      }
    }
    rollbackRecords(transactionId, participants);
  }

  // Prepare-phase form: persists no write set on the ABORTED row. A participant may have thrown
  // before returning its entries from prepareRecords, leaving the aggregate incomplete, and a
  // partial write set would be worse than none.
  private void abortAndRollbackRecords(
      String transactionId, boolean knownWriteLess, List<TwoPhaseCommitParticipant> participants)
      throws UnknownTransactionStatusException {
    abortAndRollbackRecords(
        transactionId, knownWriteLess, /* writeSetsByParticipant= */ null, participants);
  }

  // The single policy behind both Coordinator state gates: the row (COMMITTED on the
  // commit-success path, ABORTED on the abort path) is written unless the transaction is provably
  // write-less and coordinator-write omission on read-only is enabled. Mirrors CommitHandler's
  // gate of the same name.
  private boolean isCoordinatorStateWriteRequired(boolean mayHaveWrites) {
    return mayHaveWrites || !coordinatorWriteOmissionOnReadOnlyEnabled;
  }

  // Commits the records on the participants, in parallel and asynchronously as configured. Each
  // call is best-effort, so nothing is thrown either way.
  private void commitRecords(
      String transactionId, List<TwoPhaseCommitParticipant> participants, long committedAt) {
    if (participants.isEmpty()) {
      return;
    }
    List<ThrowableSupplier<Void, TransactionException>> tasks =
        tasks(
            participants,
            participant -> {
              bestEffortCommitRecords(participant, transactionId, committedAt);
              return null;
            });
    asyncExecutor.commitRecords(
        () -> parallelExecutor.commitParticipants(tasks, transactionId), transactionId);
  }

  // Rolls back the records on the participants, in parallel and asynchronously as configured. Each
  // call is best-effort, so nothing is thrown either way.
  private void rollbackRecords(String transactionId, List<TwoPhaseCommitParticipant> participants) {
    if (participants.isEmpty()) {
      return;
    }
    List<ThrowableSupplier<Void, TransactionException>> tasks =
        tasks(
            participants,
            participant -> {
              bestEffortRollbackRecords(participant, transactionId);
              return null;
            });
    asyncExecutor.rollbackRecords(
        () -> parallelExecutor.rollbackParticipants(tasks, transactionId), transactionId);
  }

  // Builds one task per participant, in the order of the participants. The tasks hold the
  // participants themselves, so they do not depend on the list after this returns.
  private static <R> List<ThrowableSupplier<R, TransactionException>> tasks(
      List<TwoPhaseCommitParticipant> participants,
      ThrowableFunction<TwoPhaseCommitParticipant, R, TransactionException> call) {
    List<ThrowableSupplier<R, TransactionException>> tasks = new ArrayList<>(participants.size());
    for (TwoPhaseCommitParticipant participant : participants) {
      tasks.add(() -> call.apply(participant));
    }
    return tasks;
  }

  private void bestEffortCommitRecords(
      TwoPhaseCommitParticipant participant, String txId, long committedAt) {
    try {
      participant.commitRecords(txId, committedAt);
    } catch (Exception e) {
      // Best-effort step: the records are left PREPARED and lazy recovery commits them on a
      // subsequent read of the record (no background sweep). Logged at WARN since the records hold
      // locks until then.
      logger.warn(
          "commitRecords failed; the records are left PREPARED and will be committed by lazy "
              + "recovery on a subsequent read. Transaction ID: {}",
          txId,
          e);
    }
  }

  private void bestEffortRollbackRecords(TwoPhaseCommitParticipant participant, String txId) {
    try {
      participant.rollbackRecords(txId);
    } catch (TransactionNotFoundException e) {
      // The participant no longer knows the transaction (it self-released early, or already
      // rolled back) — the documented no-op outcome arriving on its conventional not-found
      // carrier. Any records it might still leave PREPARED are lazy recovery's to reconcile,
      // exactly as on a silent no-op return; nothing to report.
    } catch (Exception e) {
      // Best-effort step: the records are left PREPARED and lazy recovery rolls them back on a
      // subsequent read of the record (no background sweep). Logged at WARN since the records hold
      // locks until then.
      logger.warn(
          "rollbackRecords failed; the records are left PREPARED and will be rolled back by lazy "
              + "recovery on a subsequent read. Transaction ID: {}",
          txId,
          e);
    }
  }

  private void bestEffortReleaseTransactionContext(
      TwoPhaseCommitParticipant participant, String txId) {
    try {
      participant.releaseTransactionContext(txId);
    } catch (TransactionNotFoundException e) {
      // The context is already gone (self-released, or reaped by the participant's own idle
      // reaping) — the outcome this release wanted; not-found is its alternative carrier.
    } catch (Exception e) {
      // Best-effort step. Unlike the record-level best-effort steps, this failure leaves nothing
      // locked — only an in-memory context that the participant reclaims by other means (e.g. a
      // later reap or close) — so it logs at DEBUG.
      logger.debug(
          "releaseTransactionContext failed; the participant's context is left to be reclaimed "
              + "by other means (e.g. a later reap or close). Transaction ID: {}",
          txId,
          e);
    }
  }

  // Resolves the in-memory context for a known transaction, or throws if none is registered (never
  // begun on this Coordinator, or already finished by a prior commit/rollback).
  private CoordinatorContext getContext(String transactionId) throws TransactionNotFoundException {
    CoordinatorContext context = contexts.get(transactionId);
    if (context == null) {
      throw new TransactionNotFoundException(
          CoreError.TRANSACTION_NOT_FOUND.buildMessage(), transactionId);
    }
    return context;
  }

  // Writes the COMMITTED state row via the Coordinator-side handler, persisting the write set
  // encoded from writeSetsByParticipant (keys only), or none when null — the same null tolerance
  // as abortState, matching the handler's @Nullable contract. The handler generates the
  // committedAt and returns it so the records are committed with the same timestamp.
  private long commitState(
      String transactionId, @Nullable Map<String, List<WriteSetEntry>> writeSetsByParticipant)
      throws CommitConflictException, UnknownTransactionStatusException {
    WriteSet writeSet =
        writeSetsByParticipant == null
            ? null
            : encodeWriteSetIfLoggingEnabled(writeSetsByParticipant);
    return coordinatorCommitHandler.commitState(transactionId, writeSet);
  }

  // Writes the ABORTED state row via the Coordinator-side handler, persisting the write set encoded
  // from writeSetsByParticipant (keys only), or none when null. See abortAndRollbackRecords for
  // when a write set is supplied.
  private void abortState(
      String transactionId, @Nullable Map<String, List<WriteSetEntry>> writeSetsByParticipant)
      throws UnknownTransactionStatusException {
    WriteSet writeSet =
        writeSetsByParticipant == null
            ? null
            : encodeWriteSetIfLoggingEnabled(writeSetsByParticipant);
    coordinatorCommitHandler.abortState(transactionId, writeSet);
  }

  // Matches the KEYS_ONLY detail requested at prepareRecords: the Coordinator persists which
  // records the transaction touched, not their column values.
  //
  // The tx_write_set column is part of the Coordinator schema only when the opt-in
  // `coordinator.write_set_logging.enabled` config is on. When it is off, skip encoding entirely so
  // no WriteSet is persisted (the column is not part of the schema in that case). Mirrors
  // CommitHandler's gate of the same name.
  //
  // This gate is branch-3-only: master has no coordinator.write_set_logging.enabled config and
  // always creates the tx_write_set column, so master encodes unconditionally. Keep the gate when
  // porting master changes to this file.
  @Nullable
  private WriteSet encodeWriteSetIfLoggingEnabled(
      Map<String, List<WriteSetEntry>> writeSetsByParticipant) {
    return coordinatorWriteSetLoggingEnabled
        ? WriteSetEncoder.encodeFromWriteSetEntries(writeSetsByParticipant)
        : null;
  }

  private void releaseResources(String transactionId) {
    contexts.remove(transactionId);
  }

  /**
   * Per-transaction state owned by the Coordinator, plus a lifecycle status.
   *
   * <p>The status rejects operations on a terminated transaction. The entry is removed from {@link
   * #contexts} at {@code commit} / {@code rollback} (no terminal retention); {@link
   * Status#RELEASED} only lets a concurrent in-flight operation that obtained its reference before
   * the removal observe the termination under the lock. All {@code status} reads and transitions
   * must be performed while synchronized on the instance.
   */
  private static final class CoordinatorContext {

    private enum Status {
      ACTIVE,
      RELEASED
    }

    final String transactionId;
    final boolean readOnly;
    final Map<String, String> attributes;
    final List<TwoPhaseCommitParticipant> participants = new ArrayList<>();
    private Status status = Status.ACTIVE;

    CoordinatorContext(String transactionId, boolean readOnly, Map<String, String> attributes) {
      this.transactionId = transactionId;
      this.readOnly = readOnly;
      // Defensive copy of attributes since the map is held for the lifetime of the transaction.
      this.attributes =
          attributes.isEmpty()
              ? Collections.emptyMap()
              : Collections.unmodifiableMap(new HashMap<>(attributes));
    }

    /** Throws if the transaction has already been terminated (committed or rolled back). */
    void checkActive() throws TransactionNotFoundException {
      if (status == Status.RELEASED) {
        throw new TransactionNotFoundException(
            CoreError.TRANSACTION_NOT_FOUND.buildMessage(), transactionId);
      }
    }

    boolean isReleased() {
      return status == Status.RELEASED;
    }

    void markReleased() {
      status = Status.RELEASED;
    }
  }
}

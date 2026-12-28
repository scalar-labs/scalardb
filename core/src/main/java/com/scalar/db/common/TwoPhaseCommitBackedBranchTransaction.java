package com.scalar.db.common;

import com.scalar.db.api.BranchTransaction;
import com.scalar.db.api.CrudOperable;
import com.scalar.db.api.Delete;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.TransactionCrudOperable;
import com.scalar.db.api.TwoPhaseCommitParticipant;
import com.scalar.db.api.Update;
import com.scalar.db.api.Upsert;
import com.scalar.db.exception.transaction.CrudConflictException;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.util.ScalarDbUtils;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.List;
import java.util.Optional;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

/**
 * Adapts a {@link TwoPhaseCommitParticipant} to the {@link BranchTransaction} API.
 *
 * <p>This is a per-participant branch of a distributed transaction. CRUD is delegated to the
 * participant (keyed by the global transaction's ID); the record-level two-phase commit steps
 * (prepare/validate/commit/rollback) are not exposed here — they are driven by the coordinator
 * behind {@link com.scalar.db.api.GlobalTransaction#commit()}. Ending the branch with {@link
 * BranchTransaction.Status#FAILURE} marks the transaction as rollback-only on the participant, and
 * ending it with {@link BranchTransaction.Status#SUCCESS} triggers no backing action, because
 * nothing is buffered to flush. The participant's local context is released by the
 * coordinator-driven commit/rollback (or reclaimed by idle expiry), not by {@link
 * #end(BranchTransaction.Status)}. The state of the branch itself is managed by {@link
 * StateManagedBranchTransaction}.
 *
 * <p>An operation that doesn't specify its namespace uses the default namespace given to this
 * branch. An operation without a table, or without a namespace when there is no default one, is
 * rejected with {@link IllegalArgumentException} and doesn't reach the participant. See {@link
 * TwoPhaseCommitBackedGlobalTransactionManager} for how the participant is wired and the branch is
 * begun.
 */
@NotThreadSafe
public class TwoPhaseCommitBackedBranchTransaction implements BranchTransaction {

  private final TwoPhaseCommitParticipant participant;
  private final String transactionId;
  @Nullable private final String defaultNamespaceName;

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public TwoPhaseCommitBackedBranchTransaction(
      TwoPhaseCommitParticipant participant,
      String transactionId,
      @Nullable String defaultNamespaceName) {
    this.participant = participant;
    this.transactionId = transactionId;
    this.defaultNamespaceName = defaultNamespaceName;
  }

  @Override
  public String getId() {
    // Nothing identifies a branch on its own, so this returns the ID of the global transaction,
    // the same as getGlobalTransactionId().
    return transactionId;
  }

  @Override
  public String getGlobalTransactionId() {
    return transactionId;
  }

  @Override
  public Optional<Result> get(Get get) throws CrudException {
    return crud(() -> participant.get(transactionId, copyAndSetTargetToIfNot(get)));
  }

  @Override
  public List<Result> scan(Scan scan) throws CrudException {
    return crud(() -> participant.scan(transactionId, copyAndSetTargetToIfNot(scan)));
  }

  @Override
  public TransactionCrudOperable.Scanner getScanner(Scan scan) throws CrudException {
    return crud(() -> participant.getScanner(transactionId, copyAndSetTargetToIfNot(scan)));
  }

  /** @deprecated As of release 3.13.0. Will be removed in release 4.0.0 */
  @Deprecated
  @Override
  public void put(Put put) throws CrudException {
    crud(() -> participant.put(transactionId, copyAndSetTargetToIfNot(put)));
  }

  /** @deprecated As of release 3.13.0. Will be removed in release 4.0.0 */
  @Deprecated
  @Override
  public void put(List<Put> puts) throws CrudException {
    crud(() -> participant.mutate(transactionId, copyAndSetTargetToIfNot(puts)));
  }

  @Override
  public void insert(Insert insert) throws CrudException {
    crud(() -> participant.insert(transactionId, copyAndSetTargetToIfNot(insert)));
  }

  @Override
  public void upsert(Upsert upsert) throws CrudException {
    crud(() -> participant.upsert(transactionId, copyAndSetTargetToIfNot(upsert)));
  }

  @Override
  public void update(Update update) throws CrudException {
    crud(() -> participant.update(transactionId, copyAndSetTargetToIfNot(update)));
  }

  @Override
  public void delete(Delete delete) throws CrudException {
    crud(() -> participant.delete(transactionId, copyAndSetTargetToIfNot(delete)));
  }

  /** @deprecated As of release 3.13.0. Will be removed in release 4.0.0 */
  @Deprecated
  @Override
  public void delete(List<Delete> deletes) throws CrudException {
    crud(() -> participant.mutate(transactionId, copyAndSetTargetToIfNot(deletes)));
  }

  @Override
  public void mutate(List<? extends Mutation> mutations) throws CrudException {
    crud(() -> participant.mutate(transactionId, copyAndSetTargetToIfNot(mutations)));
  }

  @Override
  public List<CrudOperable.BatchResult> batch(List<? extends Operation> operations)
      throws CrudException {
    return crud(() -> participant.batch(transactionId, copyAndSetTargetToIfNot(operations)));
  }

  @Override
  public void end(Status status) throws CrudException {
    if (status != Status.FAILURE) {
      // Nothing to do: every operation has already been executed on the participant
      return;
    }

    try {
      participant.markRollbackOnly(transactionId);
    } catch (Exception e) {
      // The transaction may not have been marked, so the caller must not take the commit as
      // rejected
      throw new CrudException(
          CoreError.MARKING_TRANSACTION_AS_ROLLBACK_ONLY_FAILED.buildMessage(e.getMessage()),
          e,
          transactionId);
    }
  }

  @SuppressWarnings("unchecked")
  private <T extends Operation> T copyAndSetTargetToIfNot(T operation) {
    return (T)
        ScalarDbUtils.copyAndSetTargetToIfNot(
            operation, Optional.ofNullable(defaultNamespaceName), Optional.empty());
  }

  private <T extends Operation> List<T> copyAndSetTargetToIfNot(List<T> operations) {
    return ScalarDbUtils.copyAndSetTargetToIfNot(
        operations, Optional.ofNullable(defaultNamespaceName), Optional.empty());
  }

  @FunctionalInterface
  private interface CrudSupplier<T> {
    T get() throws CrudException, TransactionNotFoundException;
  }

  @FunctionalInterface
  private interface CrudRunnable {
    void run() throws CrudException, TransactionNotFoundException;
  }

  private <T> T crud(CrudSupplier<T> supplier) throws CrudException {
    try {
      return supplier.get();
    } catch (TransactionNotFoundException e) {
      // The participant no longer knows this transaction (e.g., it expired). Surface it as a
      // retriable CRUD conflict so the caller can restart the transaction from the beginning.
      throw new CrudConflictException(e.getMessage(), e, transactionId);
    }
  }

  private void crud(CrudRunnable runnable) throws CrudException {
    crud(
        () -> {
          runnable.run();
          return null;
        });
  }
}

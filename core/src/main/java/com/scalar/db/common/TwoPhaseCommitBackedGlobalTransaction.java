package com.scalar.db.common;

import com.scalar.db.api.GlobalTransaction;
import com.scalar.db.api.TwoPhaseCommitCoordinator;
import com.scalar.db.exception.transaction.CommitConflictException;
import com.scalar.db.exception.transaction.CommitException;
import com.scalar.db.exception.transaction.RollbackException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.exception.transaction.UnknownTransactionStatusException;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import javax.annotation.concurrent.NotThreadSafe;

/**
 * Adapts a {@link TwoPhaseCommitCoordinator} to the {@link GlobalTransaction} API.
 *
 * <p>{@link #commit()} drives the full two-phase commit across the enlisted participants through
 * the coordinator (which generates the prepared/committed timestamps internally); {@link
 * #rollback()} drives the coordinator's rollback. The handle holds no data-store resources itself.
 *
 * <p>The handle tracks its own state instead of relying on the coordinator to recognize a
 * transaction that has ended. A rollback after the transaction has ended, by a commit whether or
 * not it succeeded, or by a rollback, does nothing and does not call the coordinator. A commit
 * after the transaction has ended is rejected.
 *
 * <p>See {@link TwoPhaseCommitBackedGlobalTransactionManager} for how the coordinator is wired and
 * the global transaction and its branches are begun.
 */
@NotThreadSafe
public class TwoPhaseCommitBackedGlobalTransaction implements GlobalTransaction {

  private enum Status {
    ACTIVE,
    COMMITTED,
    COMMIT_FAILED,
    ROLLED_BACK
  }

  private final TwoPhaseCommitCoordinator coordinator;
  private final String transactionId;

  private Status status = Status.ACTIVE;

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public TwoPhaseCommitBackedGlobalTransaction(
      TwoPhaseCommitCoordinator coordinator, String transactionId) {
    this.coordinator = coordinator;
    this.transactionId = transactionId;
  }

  @Override
  public String getId() {
    return transactionId;
  }

  @Override
  public void commit() throws CommitException, UnknownTransactionStatusException {
    if (status != Status.ACTIVE) {
      throw new IllegalStateException(CoreError.TRANSACTION_NOT_ACTIVE.buildMessage(status));
    }
    // Drive the full 2PC; the coordinator generates the prepared/committed timestamps internally.
    // The coordinator already reports prepare/validate failures as CommitConflictException /
    // CommitException, so those propagate as-is; only an unknown transaction needs translating.
    // A commit ends the transaction whatever its outcome, so a failure ends it too.
    try {
      coordinator.commit(transactionId);
      status = Status.COMMITTED;
    } catch (TransactionNotFoundException e) {
      status = Status.COMMIT_FAILED;
      // The coordinator or a participant no longer knows this transaction (e.g., it expired).
      // Surface it as a retriable commit conflict so the caller can restart the transaction from
      // the beginning.
      throw new CommitConflictException(e.getMessage(), e, transactionId);
    } catch (Exception e) {
      status = Status.COMMIT_FAILED;
      throw e;
    }
  }

  @Override
  public void rollback() throws RollbackException {
    // A commit ends the transaction whatever its outcome, so only an active transaction has
    // anything to roll back
    if (status != Status.ACTIVE) {
      return;
    }
    try {
      coordinator.rollback(transactionId);
    } finally {
      status = Status.ROLLED_BACK;
    }
  }
}

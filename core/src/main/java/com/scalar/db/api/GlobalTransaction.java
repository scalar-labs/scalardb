package com.scalar.db.api;

import com.scalar.db.exception.transaction.AbortException;
import com.scalar.db.exception.transaction.CommitConflictException;
import com.scalar.db.exception.transaction.CommitException;
import com.scalar.db.exception.transaction.RollbackException;
import com.scalar.db.exception.transaction.UnknownTransactionStatusException;

/**
 * The overall handle of a global transaction begun via {@link GlobalTransactionManager#begin()}.
 *
 * <p>It drives the transaction's outcome across all its branches — {@link #commit()} or {@link
 * #rollback()} — but does not itself perform CRUD. CRUD is issued on the {@link BranchTransaction}
 * handles begun for this transaction with its {@link #getId() ID}.
 */
public interface GlobalTransaction {

  /**
   * Returns the ID of this global transaction. Branches of this transaction are begun by passing it
   * to {@link GlobalTransactionManager#beginBranch(String)}.
   *
   * @return the global transaction ID
   */
  String getId();

  /**
   * Commits this global transaction, making the writes of all its branches durable as a whole.
   *
   * <p>This is the outcome-driver's side of the branch lifecycle: call this only after every branch
   * has finished its CRUD and been ended with {@link BranchTransaction.Status#SUCCESS}. A branch
   * ended with {@link BranchTransaction.Status#FAILURE} obliges you to {@link #rollback()} instead.
   * <b>Nothing enforces this.</b> No check detects a commit that follows a branch ended with {@code
   * FAILURE}, and committing while a branch is still working may commit that branch's partial work.
   *
   * <p>A commit is rejected when an operation of one of the branches has thrown an exception that
   * leaves the transaction only able to be rolled back, as described in {@link BranchTransaction}.
   * It is rejected with an {@link IllegalStateException}, unless a failure of another branch, such
   * as a conflict, is found first and reported instead.
   *
   * <p>A commit ends the global transaction whatever its outcome, including when it throws an
   * exception. You do not need to roll it back after a failed commit, and a {@link #rollback()} or
   * {@link #abort()} after a commit does nothing.
   *
   * @throws CommitConflictException if the commit fails due to transient faults (e.g., a conflict).
   *     You can retry the transaction from the beginning
   * @throws CommitException if the commit fails due to transient or nontransient faults
   * @throws UnknownTransactionStatusException if the commit status cannot be determined. The
   *     outcome is indeterminate — the transaction may or may not have been committed. Do not
   *     blindly retry; determine the outcome before deciding how to proceed
   */
  void commit() throws CommitConflictException, CommitException, UnknownTransactionStatusException;

  /**
   * Rolls back this global transaction, discarding the writes of all its branches. Rolling back a
   * global transaction that has already ended, by a commit whether or not it succeeded, or by a
   * rollback, does nothing.
   *
   * <p>This does not end the branches. Each branch is still ended by the process running it, with
   * {@link BranchTransaction.Status#FAILURE}, including a branch begun by the process that rolls
   * back. See {@link BranchTransaction} for the branch lifecycle.
   *
   * @throws RollbackException if the rollback fails due to transient or nontransient faults
   */
  void rollback() throws RollbackException;

  /**
   * Aborts a transaction. This method is an alias of {@link #rollback()}.
   *
   * @throws AbortException if the transaction fails to abort due to transient or nontransient
   *     faults
   */
  default void abort() throws AbortException {
    try {
      rollback();
    } catch (RollbackException e) {
      throw new AbortException(e.getMessage(), e, e.getTransactionId().orElse(null));
    }
  }
}

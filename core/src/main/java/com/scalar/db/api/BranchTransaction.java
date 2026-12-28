package com.scalar.db.api;

import com.scalar.db.exception.transaction.CrudConflictException;
import com.scalar.db.exception.transaction.CrudException;

/**
 * The handle for one branch of a global transaction, obtained via {@link
 * GlobalTransactionManager#beginBranch(String)}.
 *
 * <p>A branch performs CRUD (inherited from {@link TransactionCrudOperable}) against its own
 * portion of the data. The transaction's overall outcome — commit or rollback — is driven by the
 * owning {@link GlobalTransaction}, not by the branch.
 *
 * <p>The branch lifecycle places one obligation on each side:
 *
 * <ul>
 *   <li><b>On the process running the branch</b> — ensure it is ended on every path with {@link
 *       #end(Status)}, declaring the outcome of its work, whichever way the transaction goes. A
 *       process that also drives the outcome is not exempt: committing or rolling back does not end
 *       the branches, so it still ends the branches it began.
 *   <li><b>On whoever drives the outcome</b> — do not {@linkplain GlobalTransaction#commit()
 *       commit} until every branch has been ended with {@link Status#SUCCESS}; a branch ended with
 *       {@link Status#FAILURE} obliges you to {@linkplain GlobalTransaction#rollback() roll back}
 *       instead. Once every branch has been ended, a commit is rejected if any of them was ended
 *       with {@code FAILURE}, unless the failure may not have been recorded (see {@link
 *       #end(Status)}). <b>Nothing detects a branch that has not been ended</b>, however:
 *       committing while a branch is still working may commit that branch's partial work.
 * </ul>
 *
 * <p>The two often fall to different processes. One that runs a branch but holds no {@link
 * GlobalTransaction} carries the first and cannot carry the second; one that holds both carries
 * each in turn, for the branches it began.
 *
 * <p>Close the scanners a branch handed out <em>before</em> ending it with {@link Status#SUCCESS}:
 * while any of them is open, {@code SUCCESS} is rejected and ends the branch with {@link
 * Status#FAILURE} instead. {@code FAILURE} doesn't require it: the scanners left open are closed or
 * discarded along with the transaction. Closing one afterwards is harmless, because the transaction
 * can only be rolled back by then.
 *
 * <p>When an operation of a branch throws an exception that leaves the transaction only able to be
 * rolled back, as described in {@link TransactionCrudOperable}, the branch has failed. It rejects
 * any further CRUD with an {@link IllegalStateException}. End it with {@link Status#FAILURE}, as
 * the idioms below do, and roll back the global transaction; {@link Status#SUCCESS} is rejected
 * with an {@link IllegalStateException} and ends the branch with {@code FAILURE} all the same.
 * {@link GlobalTransaction#commit()} is rejected after that, as described there. Whether the other
 * branches of the global transaction still accept CRUD after a branch has failed or been ended with
 * {@code FAILURE} depends on the implementation.
 *
 * <p>Ending a branch grants it no lifetime guarantee. Ending does not keep the transaction alive;
 * the state of a branch that ends early while waiting for slower branches may still be lost before
 * the owner commits. "Every branch has ended" is necessary for a safe commit, not sufficient.
 *
 * <p>A branch handle is not thread-safe, and {@link #end(Status)} is no exception. Ending a branch
 * from a timeout or cancellation handler on another thread while CRUD is in flight is a data race
 * that the implementation does not guard against; the caller must coordinate.
 *
 * <p>Putting that together, a joining process:
 *
 * <pre>{@code
 * // In a method that declares throws TransactionException (or wider).
 * BranchTransaction branch = manager.beginBranch(transactionId);
 * try {
 *   branch.insert(insert);
 *   branch.end(BranchTransaction.Status.SUCCESS);
 * } catch (Exception e) {
 *   try {
 *     branch.end(BranchTransaction.Status.FAILURE);
 *   } catch (RuntimeException | CrudException suppressed) {
 *     e.addSuppressed(suppressed);
 *   }
 *   throw e;
 * }
 * }</pre>
 *
 * <p>The cleanup call is guarded so that a failure while ending cannot displace the failure that
 * caused it. Where the enclosing method cannot declare a checked exception, convert instead:
 *
 * <pre>{@code
 * } catch (Exception e) {
 *   try {
 *     branch.end(BranchTransaction.Status.FAILURE);
 *   } catch (RuntimeException | CrudException suppressed) {
 *     e.addSuppressed(suppressed);
 *   }
 *   throw e instanceof RuntimeException ? (RuntimeException) e : new IllegalStateException(e);
 * }
 * }</pre>
 *
 * <p>A process that also drives the outcome ends its own branch the same way, then drives the
 * transaction. Declaring {@code FAILURE} after {@code SUCCESS} is a no-op, as is a rollback after a
 * commit, whether or not either succeeded (see {@link #end(Status)} and {@link
 * GlobalTransaction#commit()}), so both cleanup calls can run whatever failed:
 *
 * <pre>{@code
 * // In a method that declares throws TransactionException.
 * GlobalTransaction global = manager.begin();
 * BranchTransaction branch = null;
 * try {
 *   branch = manager.beginBranch(global.getId());
 *   branch.insert(insert);
 *   branch.end(BranchTransaction.Status.SUCCESS);
 *   global.commit();
 * } catch (Exception e) {
 *   if (branch != null) {
 *     try {
 *       branch.end(BranchTransaction.Status.FAILURE);
 *     } catch (RuntimeException | CrudException suppressed) {
 *       e.addSuppressed(suppressed);
 *     }
 *   }
 *   try {
 *     global.rollback();
 *   } catch (RollbackException suppressed) {
 *     e.addSuppressed(suppressed);
 *   }
 *   throw e;
 * }
 * }</pre>
 *
 * <p>Both cleanup calls are guarded, for the same reason: neither ending the branch nor rolling
 * back may displace the failure that caused them.
 */
public interface BranchTransaction extends TransactionCrudOperable {

  /**
   * Returns the ID of this branch. To get the ID of the global transaction this branch belongs to,
   * use {@link #getGlobalTransactionId()}.
   *
   * <p>Implementations may return the same ID as {@link #getGlobalTransactionId()}, so do not rely
   * on it to tell the branches of a global transaction apart.
   *
   * @return the ID of this branch
   */
  String getId();

  /**
   * Returns the ID of the global transaction this branch belongs to, which is the ID this branch
   * was begun with by {@link GlobalTransactionManager#beginBranch(String)}.
   *
   * @return the global transaction ID
   */
  String getGlobalTransactionId();

  /**
   * Ends the branch, declaring the outcome of its work. This does not commit the transaction; the
   * outcome of the transaction as a whole is still driven by the owning global transaction.
   *
   * <p>Ending is final whatever the outcome, as a commit is. Unless {@code status} is null, the
   * branch has been ended when this method returns, including when it throws an exception, so it
   * never needs to be ended again: {@link Status#FAILURE} then does nothing, and {@link
   * Status#SUCCESS} is rejected.
   *
   * <p>Issuing CRUD on a branch that has been ended is not allowed and is rejected with {@link
   * IllegalStateException}, whichever outcome was declared.
   *
   * <p>{@link Status#SUCCESS} rejects a branch that has already been ended. It also rejects a
   * branch that has failed, as described in the class-level documentation, and requires that every
   * scanner obtained from this branch has been closed. When it rejects the branch for either of
   * these reasons, or ending the branch fails, the branch is ended with {@link Status#FAILURE}
   * instead, as described below, and the exception is thrown. If ending it with {@code FAILURE}
   * fails as well, that failure is added to the exception as a suppressed exception.
   *
   * <p>{@link Status#FAILURE} leaves the transaction only able to be rolled back, so that {@link
   * GlobalTransaction#commit()} is rejected. It is lenient so that it can be called from a failure
   * path: an already-ended branch is a no-op, and a failed branch and an open scanner are accepted
   * rather than refused. It throws a {@link CrudException}, however, when the failure may not have
   * been recorded, for example because the transaction has already been committed or rolled back. A
   * commit may not be rejected in that case, so roll back the global transaction all the same.
   *
   * @param status the outcome of this branch's work
   * @throws NullPointerException if {@code status} is null. The branch is left un-ended
   * @throws IllegalStateException if {@code status} is {@link Status#SUCCESS} and the branch has
   *     failed or has already been ended, or a scanner obtained from this branch has not been
   *     closed
   * @throws CrudConflictException if ending the branch fails due to transient faults (e.g., a
   *     conflict). You can retry the transaction from the beginning
   * @throws CrudException if ending the branch fails due to transient or nontransient faults,
   *     including when {@link Status#FAILURE} may not have been recorded
   */
  void end(Status status) throws CrudConflictException, CrudException;

  /** The outcome a branch declares when it is ended. */
  enum Status {

    /** The branch's work succeeded. */
    SUCCESS,

    /** The branch's work failed. */
    FAILURE
  }
}

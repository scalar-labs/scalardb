package com.scalar.db.common;

import com.scalar.db.api.BranchTransaction;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.Update;
import com.scalar.db.api.Upsert;
import com.scalar.db.exception.transaction.CrudException;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.List;
import java.util.Optional;
import javax.annotation.concurrent.NotThreadSafe;

/**
 * Adapts a {@link DistributedTransaction} to the {@link BranchTransaction} API.
 *
 * <p>This is a branch of a single-phase-backed distributed transaction. CRUD is delegated directly
 * to the underlying {@link DistributedTransaction}, which every branch of the global transaction
 * shares (see {@link DistributedTransactionBackedGlobalTransactionManager} for the concurrency
 * implications); the commit/rollback outcome is driven by the owning {@link
 * com.scalar.db.api.GlobalTransaction}. Ending the branch with {@link
 * BranchTransaction.Status#FAILURE} marks the shared transaction as rollback-only, and ending it
 * with {@link BranchTransaction.Status#SUCCESS} triggers no backing action. The state of the branch
 * itself is managed by {@link StateManagedBranchTransaction}.
 *
 * <p>This handle sets no default target of its own: an operation that doesn't specify its namespace
 * uses the default namespace of the underlying transaction, if any. See {@link
 * DistributedTransactionBackedGlobalTransactionManager} for how the transaction is wired and the
 * branch is begun.
 */
@NotThreadSafe
public class DistributedTransactionBackedBranchTransaction implements BranchTransaction {

  private final RollbackOnlyMarkableDistributedTransaction transaction;

  /**
   * Creates a branch of the specified transaction, which every branch of the global transaction
   * shares.
   *
   * @param transaction the shared transaction. It must implement {@link
   *     RollbackOnlyMarkableDistributedTransaction}, so that ending the branch with {@link
   *     BranchTransaction.Status#FAILURE} can make the commit of the transaction be rejected
   * @throws IllegalArgumentException if the transaction cannot be marked as rollback-only
   */
  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public DistributedTransactionBackedBranchTransaction(DistributedTransaction transaction) {
    if (!(transaction instanceof RollbackOnlyMarkableDistributedTransaction)) {
      throw new IllegalArgumentException(
          "The transaction cannot be marked as rollback-only: " + transaction.getClass());
    }
    this.transaction = (RollbackOnlyMarkableDistributedTransaction) transaction;
  }

  @Override
  public String getId() {
    // Nothing identifies a branch on its own, so this returns the ID of the global transaction,
    // the same as getGlobalTransactionId().
    return transaction.getId();
  }

  @Override
  public String getGlobalTransactionId() {
    return transaction.getId();
  }

  @Override
  public Optional<Result> get(Get get) throws CrudException {
    return transaction.get(get);
  }

  @Override
  public List<Result> scan(Scan scan) throws CrudException {
    return transaction.scan(scan);
  }

  @Override
  public Scanner getScanner(Scan scan) throws CrudException {
    return transaction.getScanner(scan);
  }

  /** @deprecated As of release 3.13.0. Will be removed in release 4.0.0. */
  @Deprecated
  @Override
  public void put(Put put) throws CrudException {
    transaction.put(put);
  }

  /**
   * @deprecated As of release 3.13.0. Will be removed in release 4.0.0. Use {@link #mutate(List)}.
   */
  @Deprecated
  @Override
  public void put(List<Put> puts) throws CrudException {
    transaction.put(puts);
  }

  @Override
  public void insert(Insert insert) throws CrudException {
    transaction.insert(insert);
  }

  @Override
  public void upsert(Upsert upsert) throws CrudException {
    transaction.upsert(upsert);
  }

  @Override
  public void update(Update update) throws CrudException {
    transaction.update(update);
  }

  @Override
  public void delete(Delete delete) throws CrudException {
    transaction.delete(delete);
  }

  /**
   * @deprecated As of release 3.13.0. Will be removed in release 4.0.0. Use {@link #mutate(List)}.
   */
  @Deprecated
  @Override
  public void delete(List<Delete> deletes) throws CrudException {
    transaction.delete(deletes);
  }

  @Override
  public void mutate(List<? extends Mutation> mutations) throws CrudException {
    transaction.mutate(mutations);
  }

  @Override
  public List<BatchResult> batch(List<? extends Operation> operations) throws CrudException {
    return transaction.batch(operations);
  }

  @Override
  public void end(Status status) throws CrudException {
    if (status != Status.FAILURE) {
      // Nothing to do: every operation has already been executed in the underlying transaction
      return;
    }

    try {
      transaction.markRollbackOnly();
    } catch (Exception e) {
      // The transaction may not have been marked, so the caller must not take the commit as
      // rejected
      throw new CrudException(
          CoreError.MARKING_TRANSACTION_AS_ROLLBACK_ONLY_FAILED.buildMessage(e.getMessage()),
          e,
          transaction.getId());
    }
  }
}

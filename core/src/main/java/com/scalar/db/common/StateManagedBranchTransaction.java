package com.scalar.db.common;

import com.scalar.db.api.BranchTransaction;
import com.scalar.db.api.Delete;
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
import com.scalar.db.exception.transaction.UnsatisfiedConditionException;
import com.scalar.db.util.ThrowableRunnable;
import com.scalar.db.util.ThrowableSupplier;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

/**
 * A {@link DecoratedBranchTransaction} that holds the state of a branch: whether an operation of
 * the branch has failed, whether the branch has been ended, and which of its scanners are open. It
 * enforces what {@link BranchTransaction} specifies for each of them, so that the wrapped branch
 * transaction doesn't need to.
 *
 * <p>The state belongs to this handle. Another handle begun for the same global transaction has a
 * state of its own.
 *
 * <p>Wrap this outside every other decorator of the branch. An exception thrown by a decorator
 * outside this one would not make the branch fail, and the branch could then be ended with {@link
 * BranchTransaction.Status#SUCCESS} although one of its operations did not take effect.
 */
@NotThreadSafe
public class StateManagedBranchTransaction extends DecoratedBranchTransaction {

  // The exception that made the branch fail
  @Nullable private Exception failure;

  private boolean ended;

  // Scanners handed out and not yet closed; end(SUCCESS) refuses to run while any remain, so a
  // scanner can never legitimately outlive a successfully ended branch (mirroring the
  // scanner-not-closed guard consensus commit applies at commit)
  private final Set<Scanner> openScanners = new HashSet<>();

  public StateManagedBranchTransaction(BranchTransaction branchTransaction) {
    super(branchTransaction);
  }

  @Override
  public Optional<Result> get(Get get) throws CrudException {
    return execute(() -> super.get(get));
  }

  @Override
  public List<Result> scan(Scan scan) throws CrudException {
    return execute(() -> super.scan(scan));
  }

  @Override
  public Scanner getScanner(Scan scan) throws CrudException {
    Scanner scanner = new StateManagedScanner(execute(() -> super.getScanner(scan)));
    openScanners.add(scanner);
    return scanner;
  }

  /** @deprecated As of release 3.13.0. Will be removed in release 4.0.0. */
  @Deprecated
  @Override
  public void put(Put put) throws CrudException {
    execute(() -> super.put(put));
  }

  /**
   * @deprecated As of release 3.13.0. Will be removed in release 4.0.0. Use {@link #mutate(List)}.
   */
  @Deprecated
  @Override
  public void put(List<Put> puts) throws CrudException {
    execute(() -> super.put(puts));
  }

  @Override
  public void insert(Insert insert) throws CrudException {
    execute(() -> super.insert(insert));
  }

  @Override
  public void upsert(Upsert upsert) throws CrudException {
    execute(() -> super.upsert(upsert));
  }

  @Override
  public void update(Update update) throws CrudException {
    execute(() -> super.update(update));
  }

  @Override
  public void delete(Delete delete) throws CrudException {
    execute(() -> super.delete(delete));
  }

  /**
   * @deprecated As of release 3.13.0. Will be removed in release 4.0.0. Use {@link #mutate(List)}.
   */
  @Deprecated
  @Override
  public void delete(List<Delete> deletes) throws CrudException {
    execute(() -> super.delete(deletes));
  }

  @Override
  public void mutate(List<? extends Mutation> mutations) throws CrudException {
    execute(() -> super.mutate(mutations));
  }

  @Override
  public List<BatchResult> batch(List<? extends Operation> operations) throws CrudException {
    return execute(() -> super.batch(operations));
  }

  @Override
  public void end(Status status) throws CrudException {
    Objects.requireNonNull(status);
    if (ended && status == Status.FAILURE) {
      // Lenient by design, since this runs on a failure path
      return;
    }
    checkNotEnded();

    // Ending is final whatever its outcome, as a commit is, so that the caller never has to end the
    // branch again after this throws
    ended = true;
    if (status == Status.FAILURE) {
      // Neither a failure nor an open scanner is a reason to refuse
      super.end(Status.FAILURE);
      return;
    }

    try {
      checkNotFailed();
      if (!openScanners.isEmpty()) {
        throw new IllegalStateException(
            CoreError.BRANCH_TRANSACTION_SCANNER_NOT_CLOSED.buildMessage(getGlobalTransactionId()));
      }
      super.end(Status.SUCCESS);
    } catch (Exception e) {
      // The branch is ended with FAILURE instead, so that the commit is rejected. Unlike a CRUD
      // operation, no exception is exempt: whichever it is, the work of the branch did not succeed
      try {
        super.end(Status.FAILURE);
      } catch (Exception failureOfEndingWithFailure) {
        e.addSuppressed(failureOfEndingWithFailure);
      }
      throw e;
    }
  }

  private <T> T execute(ThrowableSupplier<T, CrudException> operation) throws CrudException {
    checkNotEnded();
    checkNotFailed();
    return failOnException(operation);
  }

  private void execute(ThrowableRunnable<CrudException> operation) throws CrudException {
    execute(
        () -> {
          operation.run();
          return null;
        });
  }

  private <T> T failOnException(ThrowableSupplier<T, CrudException> operation)
      throws CrudException {
    try {
      return operation.get();
    } catch (UnsatisfiedConditionException e) {
      // An unsatisfied condition is an outcome that applications handle and continue from, so it
      // doesn't make the branch fail
      throw e;
    } catch (Exception e) {
      failure = e;
      throw e;
    }
  }

  private void checkNotEnded() {
    if (ended) {
      throw new IllegalStateException(
          CoreError.BRANCH_TRANSACTION_ALREADY_ENDED.buildMessage(getGlobalTransactionId()));
    }
  }

  private void checkNotFailed() {
    if (failure != null) {
      throw new IllegalStateException(
          CoreError.TRANSACTION_ALREADY_FAILED.buildMessage(failure), failure);
    }
  }

  private class StateManagedScanner extends AbstractTransactionCrudOperableScanner {

    private final Scanner scanner;

    private StateManagedScanner(Scanner scanner) {
      this.scanner = scanner;
    }

    @Override
    public Optional<Result> one() throws CrudException {
      return execute(scanner::one);
    }

    @Override
    public List<Result> all() throws CrudException {
      return execute(scanner::all);
    }

    @Override
    public void close() throws CrudException {
      if (failure != null) {
        // The transaction can only be rolled back, and ending the branch with FAILURE or rolling
        // back the transaction releases the resources of the scanner
        return;
      }
      failOnException(
          () -> {
            scanner.close();
            return null;
          });
      openScanners.remove(this);
    }
  }
}

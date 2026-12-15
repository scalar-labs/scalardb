package com.scalar.db.common;

import com.google.common.annotations.VisibleForTesting;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.DistributedTransactionManager;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.Update;
import com.scalar.db.api.Upsert;
import com.scalar.db.exception.transaction.AbortException;
import com.scalar.db.exception.transaction.CommitException;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.RollbackException;
import com.scalar.db.exception.transaction.UnknownTransactionStatusException;
import com.scalar.db.exception.transaction.UnsatisfiedConditionException;
import com.scalar.db.util.ThrowableRunnable;
import com.scalar.db.util.ThrowableSupplier;
import java.util.List;
import java.util.Optional;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@ThreadSafe
public class StateManagedDistributedTransactionManager
    extends DecoratedDistributedTransactionManager {

  private static final Logger logger =
      LoggerFactory.getLogger(StateManagedDistributedTransactionManager.class);

  public StateManagedDistributedTransactionManager(
      DistributedTransactionManager transactionManager) {
    super(transactionManager);
  }

  @Override
  protected DistributedTransaction decorateTransactionOnBeginOrStart(
      DistributedTransaction transaction) {
    return new StateManagedTransaction(transaction);
  }

  /**
   * This class is to unify the call sequence of the transaction object. It doesn't care about the
   * potential inconsistency between the status field on JVM memory and the underlying persistent
   * layer.
   *
   * <p>When an operation of the transaction throws an exception other than {@link
   * UnsatisfiedConditionException}, the transaction fails. The wrapped transaction is rolled back
   * at that point, and the failed transaction rejects operations and a commit. It only accepts a
   * rollback. Marking the transaction as rollback-only makes it fail in the same way.
   */
  @VisibleForTesting
  static class StateManagedTransaction extends DecoratedDistributedTransaction {

    private enum Status {
      ACTIVE,
      FAILED,
      COMMITTED,
      COMMIT_FAILED,
      ROLLED_BACK
    }

    private Status status;

    // The exception that made the transaction fail. It is null if the transaction failed by being
    // marked as rollback-only
    @Nullable private Exception failure;

    @VisibleForTesting
    StateManagedTransaction(DistributedTransaction transaction) {
      super(transaction);
      status = Status.ACTIVE;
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
      return new StateManagedScanner(execute(() -> super.getScanner(scan)));
    }

    /** @deprecated As of release 3.13.0. Will be removed in release 4.0.0. */
    @Deprecated
    @Override
    public void put(Put put) throws CrudException {
      execute(() -> super.put(put));
    }

    /** @deprecated As of release 3.13.0. Will be removed in release 4.0.0. */
    @Deprecated
    @Override
    public void put(List<Put> puts) throws CrudException {
      execute(() -> super.put(puts));
    }

    @Override
    public void delete(Delete delete) throws CrudException {
      execute(() -> super.delete(delete));
    }

    /** @deprecated As of release 3.13.0. Will be removed in release 4.0.0. */
    @Deprecated
    @Override
    public void delete(List<Delete> deletes) throws CrudException {
      execute(() -> super.delete(deletes));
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
    public void mutate(List<? extends Mutation> mutations) throws CrudException {
      execute(() -> super.mutate(mutations));
    }

    @Override
    public List<BatchResult> batch(List<? extends Operation> operations) throws CrudException {
      return execute(() -> super.batch(operations));
    }

    @Override
    public void commit() throws CommitException, UnknownTransactionStatusException {
      checkIfActive();
      try {
        super.commit();
        status = Status.COMMITTED;
      } catch (Exception e) {
        status = Status.COMMIT_FAILED;
        throw e;
      }
    }

    @Override
    public void rollback() throws RollbackException {
      if (status == Status.FAILED) {
        // The wrapped transaction was rolled back when the transaction failed
        status = Status.ROLLED_BACK;
        return;
      }
      // A commit ends the transaction whatever its outcome, so only an active transaction has
      // anything to roll back
      if (status != Status.ACTIVE) {
        return;
      }
      try {
        super.rollback();
      } finally {
        status = Status.ROLLED_BACK;
      }
    }

    @Override
    public void abort() throws AbortException {
      if (status == Status.FAILED) {
        // The wrapped transaction was rolled back when the transaction failed
        status = Status.ROLLED_BACK;
        return;
      }
      // A commit ends the transaction whatever its outcome, so only an active transaction has
      // anything to abort
      if (status != Status.ACTIVE) {
        return;
      }
      try {
        super.abort();
      } finally {
        status = Status.ROLLED_BACK;
      }
    }

    @Override
    public void markRollbackOnly() {
      if (status == Status.FAILED) {
        // The transaction can already only be rolled back. The first reason is kept
        return;
      }
      checkIfActive();
      fail(null);
    }

    private <T> T execute(ThrowableSupplier<T, CrudException> operation) throws CrudException {
      checkIfActive();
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
        // doesn't make the transaction fail
        throw e;
      } catch (Exception e) {
        fail(e);
        throw e;
      }
    }

    private void fail(@Nullable Exception e) {
      status = Status.FAILED;
      failure = e;

      // Roll back the wrapped transaction here so that it doesn't keep holding resources even if
      // this transaction is left without being rolled back
      try {
        super.rollback();
      } catch (Exception rollbackException) {
        logger.warn(
            "Rolling back the transaction failed. Transaction ID: {}", getId(), rollbackException);
      }
    }

    private void checkIfActive() {
      if (status == Status.FAILED) {
        if (failure == null) {
          throw new IllegalStateException(
              CoreError.TRANSACTION_MARKED_AS_ROLLBACK_ONLY.buildMessage());
        }
        throw new IllegalStateException(
            CoreError.TRANSACTION_ALREADY_FAILED.buildMessage(failure), failure);
      }
      if (status != Status.ACTIVE) {
        throw new IllegalStateException(CoreError.TRANSACTION_NOT_ACTIVE.buildMessage(status));
      }
    }

    private class StateManagedScanner extends AbstractTransactionCrudOperableScanner {

      private final Scanner scanner;

      private StateManagedScanner(Scanner scanner) {
        this.scanner = scanner;
      }

      @Override
      public Optional<Result> one() throws CrudException {
        return read(scanner::one);
      }

      @Override
      public List<Result> all() throws CrudException {
        return read(scanner::all);
      }

      @Override
      public void close() throws CrudException {
        if (status == Status.FAILED) {
          // The wrapped transaction was rolled back when the transaction failed, and the rollback
          // released the resources of the scanner
          return;
        }
        if (status != Status.ACTIVE) {
          // What a scanner does after the transaction ends is up to the wrapped scanner
          scanner.close();
          return;
        }
        failOnException(
            () -> {
              scanner.close();
              return null;
            });
      }

      private <T> T read(ThrowableSupplier<T, CrudException> operation) throws CrudException {
        if (status != Status.ACTIVE && status != Status.FAILED) {
          // What a scanner does after the transaction ends is up to the wrapped scanner
          return operation.get();
        }
        return execute(operation);
      }
    }
  }
}

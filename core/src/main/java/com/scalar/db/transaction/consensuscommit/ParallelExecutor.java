package com.scalar.db.transaction.consensuscommit;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.google.common.util.concurrent.Uninterruptibles;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.PreparationException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.exception.transaction.ValidationConflictException;
import com.scalar.db.exception.transaction.ValidationException;
import com.scalar.db.util.ScalarDbUtils;
import com.scalar.db.util.ThrowableSupplier;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@ThreadSafe
public class ParallelExecutor {
  private static final Logger logger = LoggerFactory.getLogger(ParallelExecutor.class);

  @FunctionalInterface
  public interface ParallelExecutorTask {
    void run() throws ExecutionException, ValidationConflictException, CrudException;
  }

  private final ConsensusCommitConfig config;
  @Nullable private final ExecutorService parallelExecutorService;

  public ParallelExecutor(ConsensusCommitConfig config) {
    this.config = config;
    if (config.isParallelPreparationEnabled()
        || config.isParallelValidationEnabled()
        || config.isParallelCommitEnabled()
        || config.isParallelRollbackEnabled()
        || config.isParallelImplicitPreReadEnabled()
        || config.isParallelBatchGetEnabled()) {
      parallelExecutorService =
          Executors.newFixedThreadPool(
              config.getParallelExecutorCount(),
              // Make this thread factory create daemon threads not to block JVM termination. JVM
              // shutdown hook is executed before terminating daemon threads. So, daemon threads
              // created by this thread factory will be properly terminated after pre-termination
              // operations are done if the operations are set in JVM shutdown hook.
              new ThreadFactoryBuilder()
                  .setNameFormat("parallel-executor-%d")
                  .setDaemon(true)
                  .build());
    } else {
      parallelExecutorService = null;
    }
  }

  @VisibleForTesting
  ParallelExecutor(
      ConsensusCommitConfig config, @Nullable ExecutorService parallelExecutorService) {
    this.config = config;
    this.parallelExecutorService = parallelExecutorService;
  }

  public void prepareRecords(List<ParallelExecutorTask> tasks, String transactionId)
      throws ExecutionException {
    try {
      // When parallel preparation is disabled, we stop running the tasks when one of them fails
      // (stopOnError=true). When not, however, we need to wait for all the tasks to finish even if
      // some of them fail (stopOnError=false). This is because enabling stopOnError in parallel
      // preparation would cause the corresponding rollback to be executed earlier than the
      // preparation of records, which could result in left-unrecovered records even in a normal
      // case. Thus, we disable stopOnError when parallel preparation is enabled.
      boolean stopOnError = !config.isParallelPreparationEnabled();

      executeTasks(
          tasks,
          config.isParallelPreparationEnabled(),
          stopOnError,
          "prepareRecords",
          transactionId);
    } catch (ValidationConflictException | CrudException e) {
      throw new AssertionError(
          "Tasks for preparing a transaction should not throw ValidationConflictException and CrudException",
          e);
    }
  }

  public void validateRecords(List<ParallelExecutorTask> tasks, String transactionId)
      throws ExecutionException, ValidationConflictException {
    try {
      executeTasks(
          tasks, config.isParallelValidationEnabled(), true, "validateRecords", transactionId);
    } catch (CrudException e) {
      throw new AssertionError(
          "Tasks for validating a transaction should not throw CrudException", e);
    }
  }

  public void commitRecords(List<ParallelExecutorTask> tasks, String transactionId)
      throws ExecutionException {
    try {
      executeTasks(tasks, config.isParallelCommitEnabled(), false, "commitRecords", transactionId);
    } catch (ValidationConflictException | CrudException e) {
      throw new AssertionError(
          "Tasks for committing a transaction should not throw ValidationConflictException and CrudException",
          e);
    }
  }

  public void rollbackRecords(List<ParallelExecutorTask> tasks, String transactionId)
      throws ExecutionException {
    try {
      executeTasks(
          tasks, config.isParallelRollbackEnabled(), false, "rollbackRecords", transactionId);
    } catch (ValidationConflictException | CrudException e) {
      throw new AssertionError(
          "Tasks for rolling back a transaction should not throw ValidationConflictException and CrudException",
          e);
    }
  }

  public void readRecordsForRollback(List<ParallelExecutorTask> tasks, String transactionId)
      throws ExecutionException {
    try {
      executeTasks(
          tasks,
          config.isParallelRollbackEnabled(),
          // A failed read abandons the rollback anyway, so this stops at the first one
          true,
          "readRecordsForRollback",
          transactionId);
    } catch (ValidationConflictException | CrudException e) {
      throw new AssertionError(
          "Tasks for reading records for a rollback should not throw ValidationConflictException and CrudException",
          e);
    }
  }

  public void executeImplicitPreRead(List<ParallelExecutorTask> tasks, String transactionId)
      throws CrudException {
    try {
      executeTasks(
          tasks,
          config.isParallelImplicitPreReadEnabled(),
          true,
          "executeImplicitPreRead",
          transactionId);
    } catch (ExecutionException | ValidationConflictException e) {
      throw new AssertionError(
          "Tasks for implicit pre-read should not throw ExecutionException and ValidationConflictException",
          e);
    }
  }

  /**
   * Runs the tasks of a batch Get on at most {@link
   * ConsensusCommitConfig#getParallelBatchGetMaxConcurrencyPerBatch()} threads, the calling thread
   * and threads of the parallel executor, each of which runs the next task not started yet until
   * none is left. This waits for the workers that have started even if some of the tasks fail, so
   * that none of them is left running on the transaction after this returns, but not for the
   * workers still queued in the parallel executor, which return without running any task.
   *
   * <p>When parallel batch Gets are disabled, or there is only one task, this runs the tasks one by
   * one on the calling thread, in order.
   */
  public void executeBatchGets(List<ParallelExecutorTask> tasks, String transactionId) {
    try {
      if (tasks.size() == 1 || !config.isParallelBatchGetEnabled()) {
        executeTasks(tasks, false, false, "executeBatchGets", transactionId);
        return;
      }

      int workerCount =
          Math.min(tasks.size(), Math.max(1, config.getParallelBatchGetMaxConcurrencyPerBatch()));
      AtomicInteger next = new AtomicInteger();
      ParallelExecutorTask worker =
          () -> {
            for (int j = next.getAndIncrement(); j < tasks.size(); j = next.getAndIncrement()) {
              tasks.get(j).run();
            }
          };

      // The calling thread runs one of the workers, so that a batch hands one worker fewer to the
      // pool. Each submitted worker runs only if it claims itself before the calling thread does,
      // so that the calling thread doesn't have to wait for workers still queued in the pool
      assert parallelExecutorService != null;
      List<AtomicBoolean> claims = new ArrayList<>(workerCount - 1);
      List<Future<Void>> futures = new ArrayList<>(workerCount - 1);
      Throwable throwable = null;
      try {
        for (int i = 1; i < workerCount; i++) {
          AtomicBoolean claim = new AtomicBoolean();
          futures.add(
              parallelExecutorService.submit(
                  () -> {
                    if (claim.compareAndSet(false, true)) {
                      worker.run();
                    }
                    return null;
                  }));
          claims.add(claim);
        }

        worker.run();
      } catch (Throwable t) {
        // When a submission fails, e.g., because the parallel executor is shut down, the calling
        // thread doesn't run its worker, but still takes care of the workers already submitted
        throwable = t;
      }

      // Wait for the other workers that have started even on failure, since they use the
      // transaction context too. A worker that hasn't started returns without running any task
      for (int i = 0; i < futures.size(); i++) {
        if (claims.get(i).compareAndSet(false, true)) {
          // Cancel it so that the parallel executor doesn't keep the tasks and the transaction
          // context while it is queued
          futures.get(i).cancel(false);
          continue;
        }
        try {
          Uninterruptibles.getUninterruptibly(futures.get(i));
        } catch (java.util.concurrent.ExecutionException e) {
          if (throwable == null) {
            throwable = e.getCause();
          } else {
            throwable.addSuppressed(e.getCause());
          }
        }
      }

      if (throwable != null) {
        logger.warn(
            "Failed to run executeBatchGets tasks. Transaction ID: {}", transactionId, throwable);
        rethrow(throwable);
      }
    } catch (ExecutionException | ValidationConflictException | CrudException e) {
      throw new AssertionError(
          "Tasks for batch gets should not throw ExecutionException, ValidationConflictException, and CrudException",
          e);
    }
  }

  /**
   * Runs the calls of {@link ConsensusCommitCoordinator} to its participants for preparing a
   * transaction, as {@link #prepareRecords(List, String)} runs its tasks, and returns their results
   * in the order of the tasks.
   */
  <R> List<R> prepareParticipants(
      List<ThrowableSupplier<R, TransactionException>> tasks, String transactionId)
      throws PreparationException, TransactionNotFoundException {
    // For the same reason as in prepareRecords, this waits for all the tasks to finish even if
    // some of them fail when they run in parallel, so that the rollback that follows a failure
    // doesn't run before the preparation on another participant
    boolean stopOnError = !config.isParallelPreparationEnabled();
    try {
      return executeCallables(
          toCallables(tasks),
          config.isParallelPreparationEnabled(),
          stopOnError,
          "prepareParticipants",
          transactionId);
    } catch (PreparationException | TransactionNotFoundException | RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new AssertionError(
          "Tasks for preparing participants should throw only PreparationException and TransactionNotFoundException",
          e);
    }
  }

  /**
   * Runs the calls of {@link ConsensusCommitCoordinator} to its participants for validating a
   * transaction, as {@link #validateRecords(List, String)} runs its tasks.
   */
  void validateParticipants(
      List<ThrowableSupplier<Void, TransactionException>> tasks, String transactionId)
      throws ValidationException, TransactionNotFoundException {
    try {
      executeCallables(
          toCallables(tasks),
          config.isParallelValidationEnabled(),
          true,
          "validateParticipants",
          transactionId);
    } catch (ValidationException | TransactionNotFoundException | RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new AssertionError(
          "Tasks for validating participants should throw only ValidationException and TransactionNotFoundException",
          e);
    }
  }

  /**
   * Runs the calls of {@link ConsensusCommitCoordinator} to its participants for committing
   * records, as {@link #commitRecords(List, String)} runs its tasks.
   */
  void commitParticipants(
      List<ThrowableSupplier<Void, TransactionException>> tasks, String transactionId) {
    try {
      executeCallables(
          toCallables(tasks),
          config.isParallelCommitEnabled(),
          false,
          "commitParticipants",
          transactionId);
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new AssertionError(
          "Tasks for committing participants should not throw any checked exception", e);
    }
  }

  /**
   * Runs the calls of {@link ConsensusCommitCoordinator} to its participants for rolling back
   * records, as {@link #rollbackRecords(List, String)} runs its tasks.
   */
  void rollbackParticipants(
      List<ThrowableSupplier<Void, TransactionException>> tasks, String transactionId) {
    try {
      executeCallables(
          toCallables(tasks),
          config.isParallelRollbackEnabled(),
          false,
          "rollbackParticipants",
          transactionId);
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new AssertionError(
          "Tasks for rolling back participants should not throw any checked exception", e);
    }
  }

  private static <R> List<Callable<R>> toCallables(
      List<ThrowableSupplier<R, TransactionException>> tasks) {
    List<Callable<R>> callables = new ArrayList<>(tasks.size());
    for (ThrowableSupplier<R, TransactionException> task : tasks) {
      callables.add(task::get);
    }
    return callables;
  }

  @VisibleForTesting
  void executeTasks(
      List<ParallelExecutorTask> tasks,
      boolean parallel,
      boolean stopOnError,
      String taskName,
      String transactionId)
      throws ExecutionException, ValidationConflictException, CrudException {
    List<Callable<Void>> callables = new ArrayList<>(tasks.size());
    for (ParallelExecutorTask task : tasks) {
      callables.add(
          () -> {
            task.run();
            return null;
          });
    }
    try {
      executeCallables(callables, parallel, stopOnError, taskName, transactionId);
    } catch (Exception e) {
      rethrow(e);
    }
  }

  private <R> List<R> executeCallables(
      List<? extends Callable<R>> tasks,
      boolean parallel,
      boolean stopOnError,
      String taskName,
      String transactionId)
      throws Exception {
    if (tasks.size() == 1) {
      // If there is only one task, we can run it directly without parallel execution.
      return Collections.singletonList(tasks.get(0).call());
    }

    if (parallel) {
      return executeTasksInParallel(tasks, stopOnError, taskName, transactionId);
    } else {
      return executeTasksSerially(tasks, stopOnError);
    }
  }

  private <R> List<R> executeTasksInParallel(
      List<? extends Callable<R>> tasks, boolean stopOnError, String taskName, String transactionId)
      throws Exception {
    assert parallelExecutorService != null;

    CompletionService<Void> completionService =
        new ExecutorCompletionService<>(parallelExecutorService);
    AtomicReferenceArray<R> results = new AtomicReferenceArray<>(tasks.size());

    // Submit tasks
    for (int i = 0; i < tasks.size(); i++) {
      int index = i;
      Callable<R> task = tasks.get(i);
      completionService.submit(
          () -> {
            try {
              results.set(index, task.call());
            } catch (Exception e) {
              logger.warn(
                  "Failed to run a {} task. Transaction ID: {}", taskName, transactionId, e);
              throw e;
            }
            return null;
          });
    }

    Throwable throwable = null;

    for (int i = 0; i < tasks.size(); i++) {
      Future<Void> future = ScalarDbUtils.takeUninterruptibly(completionService);
      try {
        Uninterruptibles.getUninterruptibly(future);
      } catch (java.util.concurrent.ExecutionException e) {
        Throwable cause = e.getCause();

        if (stopOnError) {
          rethrowTaskException(cause);
        } else {
          if (throwable == null) {
            throwable = cause;
          } else {
            throwable.addSuppressed(cause);
          }
        }
      }
    }

    // Rethrow exception if necessary
    if (!stopOnError && throwable != null) {
      rethrowTaskException(throwable);
    }

    List<R> resultList = new ArrayList<>(tasks.size());
    for (int i = 0; i < tasks.size(); i++) {
      resultList.add(results.get(i));
    }
    return resultList;
  }

  private <R> List<R> executeTasksSerially(List<? extends Callable<R>> tasks, boolean stopOnError)
      throws Exception {
    List<R> results = new ArrayList<>(tasks.size());
    Exception exception = null;
    for (Callable<R> task : tasks) {
      try {
        results.add(task.call());
      } catch (RuntimeException e) {
        // An unchecked exception is thrown right away, even when stopOnError is false
        throw e;
      } catch (Exception e) {
        if (!stopOnError) {
          if (exception == null) {
            exception = e;
          } else {
            exception.addSuppressed(e);
          }
        } else {
          throw e;
        }
      }
    }

    if (!stopOnError && exception != null) {
      throw exception;
    }
    return results;
  }

  private static void rethrowTaskException(Throwable cause) throws Exception {
    if (cause instanceof Exception) {
      throw (Exception) cause;
    } else if (cause instanceof Error) {
      throw (Error) cause;
    } else {
      throw new AssertionError("Unexpected exception type", cause);
    }
  }

  private void rethrow(Throwable cause)
      throws ExecutionException, ValidationConflictException, CrudException {
    if (cause instanceof ExecutionException) {
      throw (ExecutionException) cause;
    } else if (cause instanceof ValidationConflictException) {
      throw (ValidationConflictException) cause;
    } else if (cause instanceof CrudException) {
      throw (CrudException) cause;
    } else if (cause instanceof RuntimeException) {
      throw (RuntimeException) cause;
    } else if (cause instanceof Error) {
      throw (Error) cause;
    } else {
      throw new AssertionError("Unexpected exception type", cause);
    }
  }

  public void close() {
    if (parallelExecutorService != null) {
      parallelExecutorService.shutdown();
      Uninterruptibles.awaitTerminationUninterruptibly(parallelExecutorService);
    }
  }
}

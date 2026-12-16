package com.scalar.db.transaction.consensuscommit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atMost;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.only;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.Uninterruptibles;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.PreparationConflictException;
import com.scalar.db.exception.transaction.PreparationException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.exception.transaction.ValidationConflictException;
import com.scalar.db.transaction.consensuscommit.ParallelExecutor.ParallelExecutorTask;
import com.scalar.db.util.ThrowableSupplier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class ParallelExecutorTest {

  private static final String TX_ID = "id";

  @Mock private ConsensusCommitConfig config;
  @Mock private ParallelExecutorTask task;

  private ExecutorService parallelExecutorService;
  private ParallelExecutor parallelExecutor;
  private List<ParallelExecutorTask> tasks;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();

    // Arrange
    tasks = Arrays.asList(task, task, task);
    parallelExecutorService = spy(Executors.newFixedThreadPool(tasks.size()));
    parallelExecutor = new ParallelExecutor(config, parallelExecutorService);
  }

  @AfterEach
  protected void afterEach() throws Exception {
    parallelExecutorService.shutdown();
    if (!parallelExecutorService.awaitTermination(10, TimeUnit.SECONDS)) {
      parallelExecutorService.shutdownNow();
    }
  }

  @Test
  public void prepareRecords_ParallelPreparationNotEnabled_ShouldExecuteTasksSerially()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(false);

    // Act
    parallelExecutor.prepareRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      prepareRecords_ParallelPreparationNotEnabled_ExecutionExceptionThrownByTask_ShouldStopRunningTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(false);
    doThrow(ExecutionException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.prepareRecords(tasks, TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(task, only()).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void prepareRecords_ParallelPreparationEnabled_ShouldExecuteTasksInParallel()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(true);

    // Act
    parallelExecutor.prepareRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void prepareRecords_ParallelPreparationEnabled_SingleTaskGiven_ShouldExecuteTasksSerially()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(true);

    // A single task
    tasks = Collections.singletonList(task);

    // Act
    parallelExecutor.prepareRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      prepareRecords_ParallelPreparationEnabled_ExecutionExceptionThrownByTask_ShouldNotStopRunningTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(true);
    doThrow(ExecutionException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.prepareRecords(tasks, TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void validateRecords_ParallelValidationNotEnabled_ShouldExecuteTasksSerially()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelValidationEnabled()).thenReturn(false);

    // Act
    parallelExecutor.validateRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      validateRecords_ParallelValidationNotEnabled_ExecutionExceptionThrownByTask_ShouldStopRunningTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelValidationEnabled()).thenReturn(false);
    doThrow(ExecutionException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.validateRecords(tasks, TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(task, only()).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      validateRecords_ParallelValidationNotEnabled_ValidationConflictExceptionThrownByTask_ShouldStopRunningTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelValidationEnabled()).thenReturn(false);
    doThrow(ValidationConflictException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.validateRecords(tasks, TX_ID))
        .isInstanceOf(ValidationConflictException.class);

    verify(task, only()).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void validateRecords_ParallelValidationEnabled_ShouldExecuteTasksInParallel()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelValidationEnabled()).thenReturn(true);

    // Act
    parallelExecutor.validateRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void validateRecords_ParallelValidationEnabled_SingleTaskGiven_ShouldExecuteTasksSerially()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelValidationEnabled()).thenReturn(true);

    // A single task
    tasks = Collections.singletonList(task);

    // Act
    parallelExecutor.validateRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      validateRecords_ParallelValidationEnabled_ExecutionExceptionThrownByTask_ShouldStopRunningTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelValidationEnabled()).thenReturn(true);
    doThrow(ExecutionException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.validateRecords(tasks, TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(task, atMost(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void
      validateRecords_ParallelValidationEnabled_ValidationConflictExceptionThrownByTask_ShouldStopRunningTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelValidationEnabled()).thenReturn(true);
    doThrow(ValidationConflictException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.validateRecords(tasks, TX_ID))
        .isInstanceOf(ValidationConflictException.class);

    verify(task, atMost(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void commitRecords_ParallelCommitNotEnabled_ShouldExecuteTasksSerially()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelCommitEnabled()).thenReturn(false);

    // Act
    parallelExecutor.commitRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      commitRecords_ParallelCommitNotEnabled_ExecutionExceptionThrownByTask_ShouldNotStopRunningTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelCommitEnabled()).thenReturn(false);
    doThrow(ExecutionException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.commitRecords(tasks, TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void commitRecords_ParallelCommitEnabled_ShouldExecuteTasksInParallel()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelCommitEnabled()).thenReturn(true);

    // Act
    parallelExecutor.commitRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void commitRecords_ParallelCommitEnabled_SingleTaskGiven_ShouldExecuteTasksSerially()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelCommitEnabled()).thenReturn(true);

    // A single task
    tasks = Collections.singletonList(task);

    // Act
    parallelExecutor.commitRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      commitRecords_ParallelCommitEnabled_ExecutionExceptionThrownByTask_ShouldNotStopRunningTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelCommitEnabled()).thenReturn(true);
    doThrow(ExecutionException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.commitRecords(tasks, TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void rollbackRecords_ParallelRollbackNotEnabled_ShouldExecuteTasksSerially()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(false);

    // Act
    parallelExecutor.rollbackRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      rollbackRecords_ParallelRollbackNotEnabled_ExecutionExceptionThrownByTask_ShouldNotStopRunningTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(false);
    doThrow(ExecutionException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.rollbackRecords(tasks, TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void rollbackRecords_ParallelRollbackEnabled_ShouldExecuteTasksInParallel()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(true);

    // Act
    parallelExecutor.rollbackRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void rollbackRecords_ParallelRollbackEnabled_SingleTaskGiven_ShouldExecuteTasksSerially()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(true);

    // A single task
    tasks = Collections.singletonList(task);

    // Act
    parallelExecutor.rollbackRecords(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      rollbackRecords_ParallelRollbackEnabled_ExecutionExceptionThrownByTask_ShouldNotStopRunningTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(true);
    doThrow(ExecutionException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.rollbackRecords(tasks, TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void readRecordsForRollback_ParallelRollbackNotEnabled_ShouldExecuteTasksSerially()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(false);

    // Act
    parallelExecutor.readRecordsForRollback(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      readRecordsForRollback_ParallelRollbackNotEnabled_ExecutionExceptionThrownByTask_ShouldStopRunningTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(false);
    doThrow(ExecutionException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.readRecordsForRollback(tasks, TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(task, only()).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void readRecordsForRollback_ParallelRollbackEnabled_ShouldExecuteTasksInParallel()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(true);

    // Act
    parallelExecutor.readRecordsForRollback(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void
      readRecordsForRollback_ParallelRollbackEnabledAndAsyncRollbackEnabled_ShouldWaitForTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // The results are needed to compose the rollback, so these reads are waited for even when the
    // rollback itself is asynchronous. An asynchronous rollback runs them on a thread of the
    // AsyncExecutor instead of the thread of the transaction.

    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(true);
    when(config.isAsyncRollbackEnabled()).thenReturn(true);

    // Act
    parallelExecutor.readRecordsForRollback(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void
      readRecordsForRollback_ParallelRollbackEnabledAndAsyncRollbackEnabled_ExecutionExceptionThrownByTask_ShouldThrowExecutionException()
          throws ExecutionException, ValidationConflictException, CrudException {
    // An implementation that does not wait for the reads could not throw here

    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(true);
    when(config.isAsyncRollbackEnabled()).thenReturn(true);
    doThrow(ExecutionException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.readRecordsForRollback(tasks, TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void
      readRecordsForRollback_ParallelRollbackEnabled_SingleTaskGiven_ShouldExecuteTasksSerially()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(true);

    // A single task
    tasks = Collections.singletonList(task);

    // Act
    parallelExecutor.readRecordsForRollback(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void executeImplicitPreRead_ParallelImplicitPreReadNotEnabled_ShouldExecuteTasksSerially()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelImplicitPreReadEnabled()).thenReturn(false);

    // Act
    parallelExecutor.executeImplicitPreRead(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      executeImplicitPreRead_ParallelImplicitPreReadNotEnabled_CrudExceptionThrownByTask_ShouldThrowCrudException()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelImplicitPreReadEnabled()).thenReturn(false);
    doThrow(CrudException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.executeImplicitPreRead(tasks, TX_ID))
        .isInstanceOf(CrudException.class);
  }

  @Test
  public void
      executeBatchGets_ParallelBatchGetEnabled_ShouldRunAllTasksOnCallerAndParallelExecutorWithinConcurrencyCap()
          throws Exception {
    // Arrange
    when(config.isParallelBatchGetEnabled()).thenReturn(true);
    when(config.getParallelBatchGetMaxConcurrencyPerBatch()).thenReturn(2);
    AtomicInteger running = new AtomicInteger();
    AtomicInteger maxRunning = new AtomicInteger();
    AtomicInteger completed = new AtomicInteger();
    ParallelExecutorTask sleepingTask =
        () -> {
          maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
          Uninterruptibles.sleepUninterruptibly(50, TimeUnit.MILLISECONDS);
          running.decrementAndGet();
          completed.incrementAndGet();
        };

    // Act
    parallelExecutor.executeBatchGets(Collections.nCopies(6, sleepingTask), TX_ID);

    // Assert
    assertThat(completed.get()).isEqualTo(6);
    assertThat(maxRunning.get()).isEqualTo(2);
    verify(parallelExecutorService, times(1)).execute(any());
  }

  @Test
  public void
      executeBatchGets_ParallelBatchGetNotEnabled_ShouldRunTasksSeriallyInOrderOnCallingThread()
          throws Exception {
    // Arrange
    when(config.isParallelBatchGetEnabled()).thenReturn(false);
    List<Integer> order = new ArrayList<>();
    List<Thread> threads = new ArrayList<>();
    List<ParallelExecutorTask> batchGetTasks = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      int index = i;
      batchGetTasks.add(
          () -> {
            order.add(index);
            threads.add(Thread.currentThread());
          });
    }

    // Act
    parallelExecutor.executeBatchGets(batchGetTasks, TX_ID);

    // Assert
    assertThat(order).containsExactly(0, 1, 2);
    assertThat(threads).containsOnly(Thread.currentThread());
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      executeBatchGets_ParallelExecutorBusy_ShouldReturnWithoutWaitingForWorkersNotStartedYet()
          throws Exception {
    // Arrange
    when(config.isParallelBatchGetEnabled()).thenReturn(true);
    when(config.getParallelBatchGetMaxConcurrencyPerBatch()).thenReturn(3);
    int poolSize = 2;
    ExecutorService busyExecutorService = Executors.newFixedThreadPool(poolSize);
    ParallelExecutor executor = new ParallelExecutor(config, busyExecutorService);
    CountDownLatch blocker = new CountDownLatch(1);
    for (int i = 0; i < poolSize; i++) {
      busyExecutorService.execute(() -> Uninterruptibles.awaitUninterruptibly(blocker));
    }
    AtomicInteger completed = new AtomicInteger();
    ParallelExecutorTask countingTask = completed::incrementAndGet;
    ExecutorService caller = Executors.newSingleThreadExecutor();

    try {
      // Act
      Future<?> future =
          caller.submit(
              () -> {
                executor.executeBatchGets(Collections.nCopies(4, countingTask), TX_ID);
                return null;
              });

      // Assert
      future.get(10, TimeUnit.SECONDS);
      assertThat(completed.get()).isEqualTo(4);
    } finally {
      blocker.countDown();
      caller.shutdown();
    }

    // The workers queued behind the blocking tasks should run no task once they start
    busyExecutorService.shutdown();
    assertThat(busyExecutorService.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    assertThat(completed.get()).isEqualTo(4);
  }

  @Test
  public void
      executeBatchGets_SubmissionFailed_ShouldThrowWithoutLettingSubmittedWorkersRunTasksLater()
          throws Exception {
    // Arrange
    when(config.isParallelBatchGetEnabled()).thenReturn(true);
    when(config.getParallelBatchGetMaxConcurrencyPerBatch()).thenReturn(3);
    ExecutorService busyExecutorService = spy(Executors.newFixedThreadPool(1));
    ParallelExecutor executor = new ParallelExecutor(config, busyExecutorService);
    doCallRealMethod()
        .doThrow(new RejectedExecutionException())
        .when(busyExecutorService)
        .submit(ArgumentMatchers.<Callable<Void>>any());
    // Stub the spy before its pool starts a thread, since the pool thread invokes the spy and
    // Mockito can't stub a mock while another thread invokes it
    CountDownLatch blocker = new CountDownLatch(1);
    busyExecutorService.execute(() -> Uninterruptibles.awaitUninterruptibly(blocker));
    AtomicInteger completed = new AtomicInteger();
    ParallelExecutorTask countingTask = completed::incrementAndGet;

    try {
      // Act Assert
      assertThatThrownBy(
              () -> executor.executeBatchGets(Collections.nCopies(4, countingTask), TX_ID))
          .isInstanceOf(RejectedExecutionException.class);
    } finally {
      blocker.countDown();
    }

    // The worker submitted before the failure should run no task once it starts
    busyExecutorService.shutdown();
    assertThat(busyExecutorService.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    assertThat(completed.get()).isEqualTo(0);
  }

  @Test
  public void executeImplicitPreRead_ParallelImplicitPreReadEnabled_ShouldExecuteTasksInParallel()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelImplicitPreReadEnabled()).thenReturn(true);

    // Act
    parallelExecutor.executeImplicitPreRead(tasks, TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void
      executeImplicitPreRead_ParallelImplicitPreReadEnabled_CrudExceptionThrownByTask_ShouldThrowCrudException()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    when(config.isParallelImplicitPreReadEnabled()).thenReturn(true);
    doThrow(CrudException.class).when(task).run();

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.executeImplicitPreRead(tasks, TX_ID))
        .isInstanceOf(CrudException.class);
  }

  @Test
  public void executeTasks_SingleTaskGiven_ShouldExecuteDirectly()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    List<ParallelExecutorTask> tasks = Collections.singletonList(task);
    boolean parallel = true; // Should be ignored
    boolean stopOnError = true;

    // Act
    parallelExecutor.executeTasks(tasks, parallel, stopOnError, "test", TX_ID);

    // Assert
    verify(task).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void executeTasks_ParallelTrue_ShouldExecuteTasksInParallel()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    boolean parallel = true;
    boolean stopOnError = false;

    // Act
    parallelExecutor.executeTasks(tasks, parallel, stopOnError, "test", TX_ID);

    // Assert
    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void executeTasks_ParallelFalse_ShouldExecuteTasksSerially()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    boolean parallel = false;
    boolean stopOnError = false;

    // Act
    parallelExecutor.executeTasks(tasks, parallel, stopOnError, "test", TX_ID);

    // Assert
    verify(task, times(tasks.size())).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void executeTasks_ParallelTrueAndStopOnErrorTrue_ExceptionThrown_ShouldStopExecution()
      throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    boolean parallel = true;
    boolean stopOnError = true;

    doThrow(new ExecutionException("Test exception")).when(task).run();

    // Act Assert
    assertThatThrownBy(
            () -> parallelExecutor.executeTasks(tasks, parallel, stopOnError, "test", TX_ID))
        .isInstanceOf(ExecutionException.class)
        .hasMessage("Test exception");

    verify(parallelExecutorService, times(tasks.size())).execute(any());
  }

  @Test
  public void
      executeTasks_ParallelTrueAndStopOnErrorFalse_ExceptionThrown_ShouldContinueOtherTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    boolean parallel = true;
    boolean stopOnError = false;

    ParallelExecutorTask failingTask = mock(ParallelExecutorTask.class);
    doThrow(new ExecutionException("Test exception")).when(failingTask).run();

    List<ParallelExecutorTask> mixedTasks = Arrays.asList(failingTask, task);

    // Act Assert
    assertThatThrownBy(
            () -> parallelExecutor.executeTasks(mixedTasks, parallel, stopOnError, "test", TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(parallelExecutorService, times(mixedTasks.size())).execute(any());
  }

  @Test
  public void
      executeTasks_ParallelTrueAndStopOnErrorFalse_ExceptionThrownByMultipleTasks_ShouldContinueOtherTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    boolean parallel = true;
    boolean stopOnError = false;

    ExecutionException executionException1 = new ExecutionException("Test exception1");
    ParallelExecutorTask failingTask1 = mock(ParallelExecutorTask.class);
    doThrow(executionException1).when(failingTask1).run();

    ExecutionException executionException2 = new ExecutionException("Test exception2");
    ParallelExecutorTask failingTask2 = mock(ParallelExecutorTask.class);
    doThrow(executionException2).when(failingTask2).run();

    List<ParallelExecutorTask> mixedTasks = Arrays.asList(failingTask1, failingTask2, task);

    // Act
    Exception exception =
        catchException(
            () -> parallelExecutor.executeTasks(mixedTasks, parallel, stopOnError, "test", TX_ID));

    // Assert
    assertThat(exception)
        .satisfiesAnyOf(
            e ->
                assertThat(e)
                    .isEqualTo(executionException1)
                    .hasSuppressedException(executionException2),
            e ->
                assertThat(e)
                    .isEqualTo(executionException2)
                    .hasSuppressedException(executionException1));

    verify(parallelExecutorService, times(mixedTasks.size())).execute(any());
  }

  @Test
  public void
      executeTasks_ParallelFalseAndStopOnErrorFalse_ExceptionThrown_ShouldContinueOtherTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    boolean parallel = false;
    boolean stopOnError = false;

    ParallelExecutorTask failingTask = mock(ParallelExecutorTask.class);
    doThrow(new ExecutionException("Test exception")).when(failingTask).run();

    List<ParallelExecutorTask> mixedTasks = Arrays.asList(failingTask, task);

    // Act Assert
    assertThatThrownBy(
            () -> parallelExecutor.executeTasks(mixedTasks, parallel, stopOnError, "test", TX_ID))
        .isInstanceOf(ExecutionException.class);

    verify(failingTask, only()).run();
    verify(task, only()).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      executeTasks_ParallelFalseAndStopOnErrorFalse_ExceptionThrownByMultipleTasks_ShouldContinueOtherTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    boolean parallel = false;
    boolean stopOnError = false;

    ExecutionException executionException1 = new ExecutionException("Test exception1");
    ParallelExecutorTask failingTask1 = mock(ParallelExecutorTask.class);
    doThrow(executionException1).when(failingTask1).run();

    ExecutionException executionException2 = new ExecutionException("Test exception2");
    ParallelExecutorTask failingTask2 = mock(ParallelExecutorTask.class);
    doThrow(executionException2).when(failingTask2).run();

    List<ParallelExecutorTask> mixedTasks = Arrays.asList(failingTask1, failingTask2, task);

    // Act Assert
    assertThatThrownBy(
            () -> parallelExecutor.executeTasks(mixedTasks, parallel, stopOnError, "test", TX_ID))
        .isEqualTo(executionException1)
        .hasSuppressedException(executionException2);

    verify(failingTask1, only()).run();
    verify(failingTask2, only()).run();
    verify(task, only()).run();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      executeTasks_ParallelFalseAndStopOnErrorFalse_UncheckedExceptionThrown_ShouldThrowItWithoutRunningOtherTasks()
          throws ExecutionException, ValidationConflictException, CrudException {
    // Arrange
    boolean parallel = false;
    boolean stopOnError = false;

    IllegalStateException uncheckedException = new IllegalStateException("Test exception");
    ParallelExecutorTask failingTask = mock(ParallelExecutorTask.class);
    doThrow(uncheckedException).when(failingTask).run();

    List<ParallelExecutorTask> mixedTasks = Arrays.asList(failingTask, task);

    // Act Assert
    assertThatThrownBy(
            () -> parallelExecutor.executeTasks(mixedTasks, parallel, stopOnError, "test", TX_ID))
        .isSameAs(uncheckedException);

    verify(failingTask, only()).run();
    verify(task, never()).run();
  }

  @Test
  public void
      prepareParticipants_ParallelPreparationEnabled_ShouldRunTasksInParallelAndReturnResultsInTaskOrder()
          throws Exception {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(true);
    CountDownLatch allStarted = new CountDownLatch(3);
    List<ThrowableSupplier<String, TransactionException>> participantTasks = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      String result = "result-" + i;
      // A later task finishes earlier, so the completion order is the reverse of the task order
      long delayMillis = (2 - i) * 100L;
      participantTasks.add(
          () -> {
            allStarted.countDown();
            // Every task waits until all of them have started, which happens only if they run in
            // parallel
            if (!Uninterruptibles.awaitUninterruptibly(allStarted, 10, TimeUnit.SECONDS)) {
              throw new AssertionError("The tasks did not run in parallel");
            }
            Uninterruptibles.sleepUninterruptibly(delayMillis, TimeUnit.MILLISECONDS);
            return result;
          });
    }

    // Act
    List<String> results = parallelExecutor.prepareParticipants(participantTasks, TX_ID);

    // Assert
    assertThat(results).containsExactly("result-0", "result-1", "result-2");
    verify(parallelExecutorService, times(3)).execute(any());
  }

  @Test
  public void prepareParticipants_SingleTaskGiven_ShouldRunItDirectlyAndReturnItsResult()
      throws Exception {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(true);
    Thread caller = Thread.currentThread();
    AtomicBoolean onCaller = new AtomicBoolean();
    ThrowableSupplier<String, TransactionException> participantTask =
        () -> {
          onCaller.set(Thread.currentThread() == caller);
          return "result";
        };

    // Act
    List<String> results =
        parallelExecutor.prepareParticipants(Collections.singletonList(participantTask), TX_ID);

    // Assert
    assertThat(results).containsExactly("result");
    assertThat(onCaller).isTrue();
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void prepareParticipants_ParallelPreparationNotEnabled_ShouldRunTasksSeriallyInOrder()
      throws Exception {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(false);
    List<Integer> order = Collections.synchronizedList(new ArrayList<>());
    List<ThrowableSupplier<Integer, TransactionException>> participantTasks = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      int index = i;
      participantTasks.add(
          () -> {
            order.add(index);
            return index;
          });
    }

    // Act
    List<Integer> results = parallelExecutor.prepareParticipants(participantTasks, TX_ID);

    // Assert
    assertThat(order).containsExactly(0, 1, 2);
    assertThat(results).containsExactly(0, 1, 2);
    verify(parallelExecutorService, never()).execute(any());
  }

  @Test
  public void
      prepareParticipants_ParallelPreparationEnabled_TaskFails_ShouldWaitForAllTasksBeforeThrowing() {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(true);
    PreparationConflictException failure = new PreparationConflictException("conflict", TX_ID);
    AtomicBoolean slowTaskFinished = new AtomicBoolean();
    List<ThrowableSupplier<String, TransactionException>> participantTasks =
        Arrays.asList(
            () -> {
              throw failure;
            },
            () -> {
              Uninterruptibles.sleepUninterruptibly(300, TimeUnit.MILLISECONDS);
              slowTaskFinished.set(true);
              return "result";
            });

    // Act
    Exception exception =
        catchException(() -> parallelExecutor.prepareParticipants(participantTasks, TX_ID));

    // Assert
    assertThat(exception).isSameAs(failure);
    assertThat(slowTaskFinished).isTrue();
  }

  @Test
  public void
      prepareParticipants_ParallelPreparationEnabled_TwoTasksFail_ShouldThrowFirstCompletedWithOtherSuppressed() {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(true);
    PreparationConflictException first = new PreparationConflictException("first", TX_ID);
    PreparationException second = new PreparationException("second", TX_ID);
    List<ThrowableSupplier<String, TransactionException>> participantTasks =
        Arrays.asList(
            () -> {
              // Completes after the other task
              Uninterruptibles.sleepUninterruptibly(300, TimeUnit.MILLISECONDS);
              throw second;
            },
            () -> {
              throw first;
            });

    // Act
    Exception exception =
        catchException(() -> parallelExecutor.prepareParticipants(participantTasks, TX_ID));

    // Assert
    assertThat(exception).isSameAs(first);
    assertThat(exception.getSuppressed()).containsExactly(second);
  }

  @Test
  public void prepareParticipants_ParallelPreparationNotEnabled_TaskFails_ShouldStopRunningTasks() {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(false);
    PreparationException failure = new PreparationException("failure", TX_ID);
    AtomicInteger laterTaskCalls = new AtomicInteger();
    List<ThrowableSupplier<String, TransactionException>> participantTasks =
        Arrays.asList(
            () -> "result",
            () -> {
              throw failure;
            },
            () -> {
              laterTaskCalls.incrementAndGet();
              return "result";
            });

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.prepareParticipants(participantTasks, TX_ID))
        .isSameAs(failure);
    assertThat(laterTaskCalls).hasValue(0);
  }

  @Test
  public void prepareParticipants_TaskThrowsTransactionNotFoundException_ShouldThrowItAsIs() {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(true);
    TransactionNotFoundException failure = new TransactionNotFoundException("not found", TX_ID);
    List<ThrowableSupplier<String, TransactionException>> participantTasks =
        Arrays.asList(
            () -> "result",
            () -> {
              throw failure;
            });

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.prepareParticipants(participantTasks, TX_ID))
        .isSameAs(failure);
  }

  @Test
  public void prepareParticipants_TaskThrowsUncheckedException_ShouldThrowItAsIs() {
    // Arrange
    when(config.isParallelPreparationEnabled()).thenReturn(true);
    IllegalStateException failure = new IllegalStateException("illegal state");
    List<ThrowableSupplier<String, TransactionException>> participantTasks =
        Arrays.asList(
            () -> "result",
            () -> {
              throw failure;
            });

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.prepareParticipants(participantTasks, TX_ID))
        .isSameAs(failure);
  }

  @Test
  public void
      validateParticipants_ParallelValidationEnabled_TaskFails_ShouldThrowWithoutWaitingForOtherTasks()
          throws Exception {
    // Arrange
    when(config.isParallelValidationEnabled()).thenReturn(true);
    ValidationConflictException failure = new ValidationConflictException("conflict", TX_ID);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch blockedTaskFinished = new CountDownLatch(1);
    List<ThrowableSupplier<Void, TransactionException>> participantTasks =
        Arrays.asList(
            () -> {
              throw failure;
            },
            () -> {
              try {
                if (!Uninterruptibles.awaitUninterruptibly(release, 10, TimeUnit.SECONDS)) {
                  throw new AssertionError("The task was not released");
                }
              } finally {
                blockedTaskFinished.countDown();
              }
              return null;
            });

    // Act
    Exception exception =
        catchException(() -> parallelExecutor.validateParticipants(participantTasks, TX_ID));

    // Assert — the blocked task is still running when this throws, and runs to the end afterward
    assertThat(exception).isSameAs(failure);
    assertThat(blockedTaskFinished.getCount()).isEqualTo(1);
    release.countDown();
    assertThat(blockedTaskFinished.await(10, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  public void validateParticipants_ParallelValidationNotEnabled_TaskFails_ShouldStopRunningTasks() {
    // Arrange
    when(config.isParallelValidationEnabled()).thenReturn(false);
    ValidationConflictException failure = new ValidationConflictException("conflict", TX_ID);
    AtomicInteger laterTaskCalls = new AtomicInteger();
    List<ThrowableSupplier<Void, TransactionException>> participantTasks =
        Arrays.asList(
            () -> {
              throw failure;
            },
            () -> {
              laterTaskCalls.incrementAndGet();
              return null;
            });

    // Act Assert
    assertThatThrownBy(() -> parallelExecutor.validateParticipants(participantTasks, TX_ID))
        .isSameAs(failure);
    assertThat(laterTaskCalls).hasValue(0);
  }

  @Test
  public void commitParticipants_ParallelCommitEnabled_ShouldExecuteTasksInParallel() {
    // Arrange
    when(config.isParallelCommitEnabled()).thenReturn(true);
    AtomicInteger finished = new AtomicInteger();

    // Act
    parallelExecutor.commitParticipants(tasksWaitingForEachOther(3, finished), TX_ID);

    // Assert
    assertThat(finished).hasValue(3);
    verify(parallelExecutorService, times(3)).execute(any());
  }

  @Test
  public void rollbackParticipants_ParallelRollbackEnabled_ShouldExecuteTasksInParallel() {
    // Arrange
    when(config.isParallelRollbackEnabled()).thenReturn(true);
    AtomicInteger finished = new AtomicInteger();

    // Act
    parallelExecutor.rollbackParticipants(tasksWaitingForEachOther(3, finished), TX_ID);

    // Assert
    assertThat(finished).hasValue(3);
    verify(parallelExecutorService, times(3)).execute(any());
  }

  // Tasks that each wait until all of them have started, which happens only if they run in
  // parallel, and count when they finish
  private static List<ThrowableSupplier<Void, TransactionException>> tasksWaitingForEachOther(
      int count, AtomicInteger finished) {
    CountDownLatch allStarted = new CountDownLatch(count);
    List<ThrowableSupplier<Void, TransactionException>> participantTasks = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      participantTasks.add(
          () -> {
            allStarted.countDown();
            if (Uninterruptibles.awaitUninterruptibly(allStarted, 10, TimeUnit.SECONDS)) {
              finished.incrementAndGet();
            }
            return null;
          });
    }
    return participantTasks;
  }
}

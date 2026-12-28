package com.scalar.db.transaction.consensuscommit;

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.annotations.VisibleForTesting;
import com.scalar.db.api.CrudOperable;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.DistributedStorageAdmin;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.TransactionCrudOperable;
import com.scalar.db.api.TwoPhaseCommitCoordinator;
import com.scalar.db.api.TwoPhaseCommitParticipant;
import com.scalar.db.api.Update;
import com.scalar.db.api.Upsert;
import com.scalar.db.common.BatchResultImpl;
import com.scalar.db.common.CoreError;
import com.scalar.db.common.ScannerIterator;
import com.scalar.db.common.StorageInfoProvider;
import com.scalar.db.common.VirtualTableInfoManager;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.transaction.CrudConflictException;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.PreparationConflictException;
import com.scalar.db.exception.transaction.PreparationException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.exception.transaction.UnsatisfiedConditionException;
import com.scalar.db.exception.transaction.ValidationException;
import com.scalar.db.io.Key;
import com.scalar.db.service.StorageFactory;
import com.scalar.db.util.ScalarDbUtils;
import com.scalar.db.util.ThrowableRunnable;
import com.scalar.db.util.ThrowableSupplier;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

/**
 * Consensus-commit-backed {@link TwoPhaseCommitParticipant} implementation.
 *
 * <p>Maintains a per-transaction {@link TransactionContext} keyed by the canonical transaction ID
 * supplied by the Coordinator. The context is created by {@link #join} and removed once the
 * participant has run the last step the Coordinator drives for it: {@link #commitRecords} or {@link
 * #rollbackRecords} for a participant with writes, or an earlier step for a write-less participant
 * whose later steps the Coordinator skips — {@link #validateRecords}, or {@link #prepareRecords}
 * when validation is not required either.
 *
 * <p>When a CRUD operation of a transaction, including reading from or closing a scanner, throws an
 * exception other than {@link UnsatisfiedConditionException}, the transaction fails: the
 * participant discards its open scanners and rejects its CRUD operations and {@link
 * #prepareRecords} after that. The context stays until {@link #rollbackRecords} or {@link
 * #releaseTransactionContext} removes it.
 *
 * <p>This implementation requires a stable {@code participantId} (see {@link
 * ConsensusCommitConfig#PARTICIPANT_ID}) so that {@link TwoPhaseCommitParticipant.WriteSetEntry}
 * instances carry the participant attribution needed by active recovery. The constructor throws if
 * the property is unset.
 *
 * <p>State writes on the Coordinator table are <strong>not</strong> performed by this class — those
 * are the {@link TwoPhaseCommitCoordinator}'s responsibility. This class only touches
 * participant-owned records via {@link CrudHandler} and {@link ParticipantCommitHandler}'s
 * record-level primitives ({@code prepareRecords}, {@code validateRecords}, {@code commitRecords},
 * {@code rollbackRecords}).
 */
@ThreadSafe
public class ConsensusCommitParticipant implements TwoPhaseCommitParticipant {
  private final ConsensusCommitConfig config;
  private final String participantId;
  private final DistributedStorage storage;
  private final DistributedStorageAdmin admin;
  private final TransactionTableMetadataManager tableMetadataManager;
  private final ParallelExecutor parallelExecutor;
  private final AsyncExecutor asyncExecutor;
  private final RecoveryExecutor recoveryExecutor;
  private final CrudHandler crud;
  private final ParticipantCommitHandler commit;
  private final ConsensusCommitOperationChecker operationChecker;

  private final ConcurrentMap<String, ParticipantContext> contexts = new ConcurrentHashMap<>();

  public ConsensusCommitParticipant(DatabaseConfig databaseConfig) {
    this.config = new ConsensusCommitConfig(databaseConfig);
    this.participantId = resolveParticipantId(config);
    StorageFactory storageFactory = StorageFactory.create(databaseConfig.getProperties());
    this.storage = storageFactory.getStorage();
    this.admin = storageFactory.getStorageAdmin();
    this.tableMetadataManager =
        new TransactionTableMetadataManager(
            admin, databaseConfig.getMetadataCacheExpirationTimeSecs());
    CoordinatorStateAccessor coordinator = new CoordinatorStateAccessor(storage, config);
    this.parallelExecutor = new ParallelExecutor(config);
    this.asyncExecutor = new AsyncExecutor(config);
    RecoveryHandler recovery = new RecoveryHandler(storage, coordinator, tableMetadataManager);
    this.recoveryExecutor =
        new RecoveryExecutor(storage, coordinator, recovery, tableMetadataManager);
    this.crud =
        new CrudHandler(
            storage,
            recoveryExecutor,
            tableMetadataManager,
            config.isIncludeMetadataEnabled(),
            config.isIndexEventuallyConsistentReadEnabled(),
            parallelExecutor);
    StorageInfoProvider storageInfoProvider = new StorageInfoProvider(admin);
    VirtualTableInfoManager virtualTableInfoManager =
        new VirtualTableInfoManager(admin, databaseConfig.getMetadataCacheExpirationTimeSecs());
    this.commit =
        new ParticipantCommitHandler(
            storage,
            recoveryExecutor,
            tableMetadataManager,
            virtualTableInfoManager,
            parallelExecutor,
            asyncExecutor,
            new MutationsGrouper(storageInfoProvider),
            config.isOnePhaseCommitEnabled());
    this.operationChecker =
        new ConsensusCommitOperationChecker(
            tableMetadataManager,
            virtualTableInfoManager,
            storageInfoProvider,
            config.isIncludeMetadataEnabled());
  }

  @VisibleForTesting
  ConsensusCommitParticipant(
      ConsensusCommitConfig config,
      TransactionTableMetadataManager tableMetadataManager,
      ParallelExecutor parallelExecutor,
      AsyncExecutor asyncExecutor,
      RecoveryExecutor recoveryExecutor,
      CrudHandler crud,
      ParticipantCommitHandler commit,
      ConsensusCommitOperationChecker operationChecker) {
    this.config = checkNotNull(config);
    this.participantId = resolveParticipantId(config);
    this.storage = null;
    this.admin = null;
    this.tableMetadataManager = checkNotNull(tableMetadataManager);
    this.parallelExecutor = checkNotNull(parallelExecutor);
    this.asyncExecutor = checkNotNull(asyncExecutor);
    this.recoveryExecutor = checkNotNull(recoveryExecutor);
    this.crud = checkNotNull(crud);
    this.commit = checkNotNull(commit);
    this.operationChecker = checkNotNull(operationChecker);
  }

  private static String resolveParticipantId(ConsensusCommitConfig config) {
    return config
        .getParticipantId()
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    CoreError.CONSENSUS_COMMIT_PARTICIPANT_ID_IS_REQUIRED.buildMessage()));
  }

  @Override
  public String getId() {
    return participantId;
  }

  @Override
  public void join(String transactionId, boolean readOnly, Map<String, String> attributes)
      throws TransactionException {
    Snapshot snapshot = new Snapshot(transactionId, tableMetadataManager, parallelExecutor);
    // The isolation level can be overridden per transaction via the transaction-isolation
    // attribute; otherwise it falls back to the participant's configured default.
    Isolation isolation =
        ConsensusCommitOperationAttributes.getTransactionIsolation(attributes)
            .orElse(config.getIsolation());
    TransactionContext context =
        new TransactionContext(transactionId, snapshot, isolation, readOnly, false);
    ParticipantContext existing =
        contexts.putIfAbsent(transactionId, new ParticipantContext(context));
    if (existing != null) {
      throw new TransactionException(
          CoreError.TRANSACTION_ALREADY_EXISTS.buildMessage(), transactionId);
    }
  }

  @Override
  public Optional<Result> get(String transactionId, Get get)
      throws CrudException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.checkActive();
      return pc.failOnException(
          () -> {
            TransactionContext context = pc.context();
            try {
              operationChecker.check(get, context);
            } catch (ExecutionException e) {
              throw new CrudException(e.getMessage(), e, transactionId);
            }
            return crud.get(get, context);
          });
    }
  }

  @Override
  public List<Result> scan(String transactionId, Scan scan)
      throws CrudException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.checkActive();
      return pc.failOnException(
          () -> {
            TransactionContext context = pc.context();
            try {
              operationChecker.check(scan, context);
            } catch (ExecutionException e) {
              throw new CrudException(e.getMessage(), e, transactionId);
            }
            return crud.scan(scan, context);
          });
    }
  }

  @Override
  public TransactionCrudOperable.Scanner getScanner(String transactionId, Scan scan)
      throws CrudException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.checkActive();
      return pc.failOnException(
          () -> {
            TransactionContext context = pc.context();
            try {
              operationChecker.check(scan, context);
            } catch (ExecutionException e) {
              throw new CrudException(e.getMessage(), e, transactionId);
            }
            return new SynchronizedParticipantScanner(pc, crud.getScanner(scan, context));
          });
    }
  }

  /** @deprecated As of release 3.19.0. Will be removed in release 4.0.0 */
  @Deprecated
  @Override
  public void put(String transactionId, Put put)
      throws CrudException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.checkActive();
      pc.failOnException(
          () -> {
            TransactionContext context = pc.context();
            checkWritable(transactionId, context);
            checkMutation(transactionId, put);
            crud.put(put, context);
          });
    }
  }

  @Override
  public void insert(String transactionId, Insert insert)
      throws CrudException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.checkActive();
      pc.failOnException(
          () -> {
            TransactionContext context = pc.context();
            checkWritable(transactionId, context);
            Put put = ConsensusCommitUtils.createPutForInsert(insert);
            checkMutation(transactionId, put);
            crud.put(put, context);
          });
    }
  }

  @Override
  public void upsert(String transactionId, Upsert upsert)
      throws CrudException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.checkActive();
      pc.failOnException(
          () -> {
            TransactionContext context = pc.context();
            checkWritable(transactionId, context);
            Put put = ConsensusCommitUtils.createPutForUpsert(upsert);
            checkMutation(transactionId, put);
            crud.put(put, context);
          });
    }
  }

  @Override
  public void update(String transactionId, Update update)
      throws CrudException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.checkActive();
      pc.failOnException(
          () -> {
            TransactionContext context = pc.context();
            checkWritable(transactionId, context);
            ScalarDbUtils.checkUpdate(update);
            Put put = ConsensusCommitUtils.createPutForUpdate(update);
            checkMutation(transactionId, put);
            try {
              crud.put(put, context);
            } catch (UnsatisfiedConditionException e) {
              if (update.getCondition().isPresent()) {
                throw new UnsatisfiedConditionException(
                    ConsensusCommitUtils.convertUnsatisfiedConditionExceptionMessageForUpdate(
                        e, update.getCondition().get()),
                    transactionId);
              }
              // If the condition is not specified, the record does not exist; do nothing.
            }
          });
    }
  }

  @Override
  public void delete(String transactionId, Delete delete)
      throws CrudException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.checkActive();
      pc.failOnException(
          () -> {
            TransactionContext context = pc.context();
            checkWritable(transactionId, context);
            checkMutation(transactionId, delete);
            crud.delete(delete, context);
          });
    }
  }

  @Override
  public void mutate(String transactionId, List<? extends Mutation> mutations)
      throws CrudException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    // The monitor is held across the whole list, so no other operation of the transaction comes in
    // between the mutations
    synchronized (pc) {
      pc.checkActive();
      pc.failOnException(
          () -> {
            if (mutations.isEmpty()) {
              throw new IllegalArgumentException(
                  CoreError.EMPTY_MUTATIONS_SPECIFIED.buildMessage());
            }
          });
      for (Mutation mutation : mutations) {
        if (mutation instanceof Put) {
          put(transactionId, (Put) mutation);
        } else if (mutation instanceof Insert) {
          insert(transactionId, (Insert) mutation);
        } else if (mutation instanceof Upsert) {
          upsert(transactionId, (Upsert) mutation);
        } else if (mutation instanceof Update) {
          update(transactionId, (Update) mutation);
        } else if (mutation instanceof Delete) {
          delete(transactionId, (Delete) mutation);
        } else {
          throw new AssertionError("Unknown mutation: " + mutation);
        }
      }
    }
  }

  /**
   * Executes the operations in order, one by one, except that each run of consecutive Gets goes
   * through {@link CrudHandler#batchGet(List, TransactionContext)}, which can run them in parallel.
   * As in {@link ConsensusCommit#batch(List)}, every Get of a run is checked before any of them is
   * executed.
   *
   * @param transactionId the canonical transaction ID
   * @param operations the operations to execute, in order
   * @return the results, one per operation and in the same order
   * @throws CrudException if an operation fails
   * @throws TransactionNotFoundException if the transaction is not found on this participant
   */
  @Override
  public List<CrudOperable.BatchResult> batch(
      String transactionId, List<? extends Operation> operations)
      throws CrudException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    // The monitor is held across the whole list, so no other operation of the transaction comes in
    // between the operations
    synchronized (pc) {
      pc.checkActive();
      pc.failOnException(
          () -> {
            if (operations.isEmpty()) {
              throw new IllegalArgumentException(
                  CoreError.EMPTY_OPERATIONS_SPECIFIED.buildMessage());
            }
          });
      List<CrudOperable.BatchResult> results = new ArrayList<>(operations.size());
      int i = 0;
      while (i < operations.size()) {
        if (!(operations.get(i) instanceof Get)) {
          results.add(batchOne(transactionId, operations.get(i)));
          i++;
          continue;
        }

        int end = i + 1;
        while (end < operations.size() && operations.get(end) instanceof Get) {
          end++;
        }
        for (Optional<Result> result : batchGet(transactionId, pc, operations.subList(i, end))) {
          results.add(new BatchResultImpl(result));
        }
        i = end;
      }
      return results;
    }
  }

  // Called with the monitor of the participant context held
  private List<Optional<Result>> batchGet(
      String transactionId, ParticipantContext pc, List<? extends Operation> gets)
      throws CrudException {
    return pc.failOnException(
        () -> {
          TransactionContext context = pc.context();
          List<Get> run = new ArrayList<>(gets.size());
          for (Operation operation : gets) {
            Get get = (Get) operation;
            try {
              operationChecker.check(get, context);
            } catch (ExecutionException e) {
              throw new CrudException(e.getMessage(), e, transactionId);
            }
            run.add(get);
          }
          return crud.batchGet(run, context);
        });
  }

  private CrudOperable.BatchResult batchOne(String transactionId, Operation operation)
      throws CrudException, TransactionNotFoundException {
    if (operation instanceof Scan) {
      return new BatchResultImpl(scan(transactionId, (Scan) operation));
    } else if (operation instanceof Insert) {
      insert(transactionId, (Insert) operation);
      return BatchResultImpl.INSERT_BATCH_RESULT;
    } else if (operation instanceof Upsert) {
      upsert(transactionId, (Upsert) operation);
      return BatchResultImpl.UPSERT_BATCH_RESULT;
    } else if (operation instanceof Update) {
      update(transactionId, (Update) operation);
      return BatchResultImpl.UPDATE_BATCH_RESULT;
    } else if (operation instanceof Delete) {
      delete(transactionId, (Delete) operation);
      return BatchResultImpl.DELETE_BATCH_RESULT;
    } else if (operation instanceof Put) {
      put(transactionId, (Put) operation);
      return BatchResultImpl.PUT_BATCH_RESULT;
    } else {
      throw new AssertionError("Unknown operation: " + operation);
    }
  }

  @Override
  public void markRollbackOnly(String transactionId) throws TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.markRollbackOnly();
    }
  }

  @Override
  public TwoPhaseCommitParticipant.PreparationResult prepareRecords(
      String transactionId,
      long preparedAt,
      TwoPhaseCommitParticipant.WriteSetDetailLevel detailLevel)
      throws PreparationException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.checkActive();
      TransactionContext context = pc.context();
      if (!context.areAllScannersClosed()) {
        throw new IllegalStateException(
            CoreError.CONSENSUS_COMMIT_SCANNER_NOT_CLOSED.buildMessage());
      }
      try {
        crud.readIfImplicitPreReadEnabled(context);
      } catch (CrudConflictException e) {
        throw new PreparationConflictException(
            CoreError.CONSENSUS_COMMIT_CONFLICT_OCCURRED_WHILE_IMPLICIT_PRE_READ.buildMessage(
                e.getMessage()),
            e,
            transactionId);
      } catch (CrudException e) {
        throw new PreparationException(
            CoreError.CONSENSUS_COMMIT_EXECUTING_IMPLICIT_PRE_READ_FAILED.buildMessage(
                e.getMessage()),
            e,
            transactionId);
      }
      try {
        crud.waitForRecoveryCompletionIfNecessary(context);
      } catch (CrudConflictException e) {
        throw new PreparationConflictException(e.getMessage(), e, transactionId);
      } catch (CrudException e) {
        throw new PreparationException(e.getMessage(), e, transactionId);
      }
      try {
        commit.prepareRecords(context, preparedAt);
      } finally {
        // Mark PREPARED even if prepareRecords throws partway: a partial prepare leaves PREPARED
        // records in storage that rollbackRecords must undo (it gates the storage rollback on this
        // status).
        pc.toPrepared();
      }
      List<TwoPhaseCommitParticipant.WriteSetEntry> writeSet =
          buildWriteSetEntries(context, detailLevel);
      boolean validationRequired = context.isValidationRequired();
      boolean commitRequired = context.isCommitRequired();
      // The Coordinator skips validateRecords when validation is not required and commitRecords
      // when commit is not required. When both are skipped, prepareRecords is this participant's
      // last step, so release the context now (a write-less participant has written no PREPARED
      // record). The status thus goes ACTIVE -> PREPARED -> RELEASED within this synchronized
      // block; the transient PREPARED is harmless because a concurrent rollbackRecords sees
      // RELEASED and no-ops.
      if (!validationRequired && !commitRequired) {
        release(transactionId, pc);
      }
      return new PreparationResultImpl(writeSet, validationRequired, commitRequired);
    }
  }

  @Override
  public void validateRecords(String transactionId)
      throws ValidationException, TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.checkPrepared();
      TransactionContext context = pc.context();
      commit.validateRecords(context);
      if (context.isCommitRequired()) {
        pc.toValidated();
      } else {
        // The Coordinator skips commitRecords for a write-less participant, so validateRecords is
        // this participant's last step. Release the context now (no PREPARED records to commit).
        // This stays in agreement with the Coordinator's commit-step skip by construction: both
        // this self-release and PreparationResult#isCommitRequired derive from
        // context.isCommitRequired(), so the Coordinator skips commitRecords exactly when this
        // branch has already released the context (otherwise it could drive commitRecords on a
        // released context -> TNF).
        release(transactionId, pc);
      }
    }
  }

  @Override
  public void commitRecords(String transactionId, long committedAt)
      throws TransactionNotFoundException {
    ParticipantContext pc = getParticipantContext(transactionId);
    synchronized (pc) {
      pc.checkPreparedOrValidated();
      try {
        commit.commitRecords(pc.context(), committedAt);
      } finally {
        // The Coordinator has durably decided COMMITTED; release the context even on failure (lazy
        // recovery commits the records via the COMMITTED Coordinator state).
        release(transactionId, pc);
      }
    }
  }

  @Override
  public void rollbackRecords(String transactionId) {
    ParticipantContext pc = contexts.get(transactionId);
    if (pc == null) {
      // Unknown or already-released transaction (e.g., a write-less participant that released early
      // when its later steps were skipped, or a prior rollback): nothing to undo. Lenient no-op.
      return;
    }
    synchronized (pc) {
      if (pc.isReleased()) {
        // Released by a concurrent terminal step after we fetched the reference; nothing to undo.
        return;
      }
      TransactionContext context = pc.context();
      try {
        context.closeScanners();
        if (pc.isPrepared()) {
          // Only a prepared transaction has PREPARED records in storage to roll back. An unprepared
          // transaction has only an in-memory snapshot, discarded by removing the context below.
          commit.rollbackRecords(context);
        }
      } finally {
        release(transactionId, pc);
      }
    }
  }

  @Override
  public boolean hasTransactionContext(String transactionId) {
    return contexts.containsKey(transactionId);
  }

  @Override
  public void releaseTransactionContext(String transactionId) {
    ParticipantContext pc = contexts.get(transactionId);
    if (pc == null) {
      // Unknown or already-released transaction: nothing to release.
      return;
    }
    synchronized (pc) {
      if (pc.isReleased()) {
        // Released by a concurrent terminal step after we fetched the reference; nothing to do.
        return;
      }
      TransactionContext context = pc.context();
      try {
        // Reap-only terminal: close scanners and discard the in-memory snapshot WITHOUT touching
        // storage. Even if the transaction is PREPARED, we must not roll its records back here (the
        // outcome may be undetermined or COMMITTED); lazy recovery reconciles them on a later read.
        context.closeScanners();
      } finally {
        release(transactionId, pc);
      }
    }
  }

  // Releases a participant context: marks it RELEASED (visible under the lock to a concurrent op
  // that obtained the reference before the removal) and removes it from the map. The caller must
  // hold {@code synchronized(pc)}.
  private void release(String transactionId, ParticipantContext pc) {
    pc.toReleased();
    contexts.remove(transactionId, pc);
  }

  // Resolves the participant context for a known transaction, or throws if none is registered
  // (never joined, already terminated and removed, or expired). Callers must synchronize on the
  // returned context before reading/transitioning its status or touching its TransactionContext.
  private ParticipantContext getParticipantContext(String transactionId)
      throws TransactionNotFoundException {
    ParticipantContext context = contexts.get(transactionId);
    if (context == null) {
      throw new TransactionNotFoundException(
          CoreError.TRANSACTION_NOT_FOUND.buildMessage(), transactionId);
    }
    return context;
  }

  // Rejects a mutation on a read-only transaction. Read-only is carried on the context from join,
  // so the TwoPhaseCommitParticipant is the authoritative enforcement point (CRUD lands here).
  private void checkWritable(String transactionId, TransactionContext context) {
    if (context.readOnly) {
      throw new IllegalStateException(
          CoreError.MUTATION_NOT_ALLOWED_IN_READ_ONLY_TRANSACTION.buildMessage(transactionId));
    }
  }

  private void checkMutation(String transactionId, Mutation mutation) throws CrudException {
    try {
      operationChecker.check(mutation);
    } catch (ExecutionException e) {
      throw new CrudException(e.getMessage(), e, transactionId);
    }
  }

  private List<TwoPhaseCommitParticipant.WriteSetEntry> buildWriteSetEntries(
      TransactionContext context, TwoPhaseCommitParticipant.WriteSetDetailLevel detailLevel) {
    // KEYS_ONLY is the only level this participant knows how to build. A level added later must
    // fail here rather than be served silently as KEYS_ONLY, which would ship the Coordinator a
    // write set quietly poorer than the one it requested.
    if (detailLevel != TwoPhaseCommitParticipant.WriteSetDetailLevel.KEYS_ONLY) {
      throw new AssertionError("Unknown write-set detail: " + detailLevel);
    }
    Snapshot snapshot = context.snapshot;
    List<TwoPhaseCommitParticipant.WriteSetEntry> entries = new ArrayList<>();
    // Returns empty iff !snapshot.hasWritesOrDeletes(), so the write set shipped to the Coordinator
    // is empty exactly for a write-less participant, regardless of detailLevel (which controls only
    // how much of each record an entry carries, never which entries exist). The Coordinator gates
    // writing the COMMITTED state row on this write set being non-empty, which must agree with
    // isCommitRequired and the validate-step self-release (all derived from
    // context.isCommitRequired()); preserve this empty-iff-write-less guarantee if this method ever
    // starts filtering entries.
    if (!snapshot.hasWritesOrDeletes()) {
      return entries;
    }
    // KEYS_ONLY is the only detail level, so every entry carries just its primary keys.
    for (Map.Entry<Snapshot.Key, Put> e : snapshot.getWriteSet()) {
      Put put = e.getValue();
      entries.add(
          new WriteSetEntryImpl(
              TwoPhaseCommitParticipant.WriteSetEntry.Type.WRITE,
              put.forNamespace().get(),
              put.forTable().get(),
              put.getPartitionKey(),
              put.getClusteringKey()));
    }
    for (Map.Entry<Snapshot.Key, Delete> e : snapshot.getDeleteSet()) {
      Delete delete = e.getValue();
      entries.add(
          new WriteSetEntryImpl(
              TwoPhaseCommitParticipant.WriteSetEntry.Type.DELETE,
              delete.forNamespace().get(),
              delete.forTable().get(),
              delete.getPartitionKey(),
              delete.getClusteringKey()));
    }
    return entries;
  }

  @Override
  public void close() {
    // Close the executors that drive work of their own first, so that what is in flight can finish
    // while the storage and the parallel executor are still open. The asynchronous executor runs
    // the commit and rollback phases, and the recovery executor recovers records
    asyncExecutor.close();
    recoveryExecutor.close();
    parallelExecutor.close();
    storage.close();
    admin.close();
  }

  private static final class PreparationResultImpl
      implements TwoPhaseCommitParticipant.PreparationResult {
    private final List<TwoPhaseCommitParticipant.WriteSetEntry> writeSet;
    private final boolean validationRequired;
    private final boolean commitRequired;

    PreparationResultImpl(
        List<TwoPhaseCommitParticipant.WriteSetEntry> writeSet,
        boolean validationRequired,
        boolean commitRequired) {
      this.writeSet = writeSet;
      this.validationRequired = validationRequired;
      this.commitRequired = commitRequired;
    }

    @Override
    public List<TwoPhaseCommitParticipant.WriteSetEntry> getWriteSet() {
      return writeSet;
    }

    @Override
    public boolean isValidationRequired() {
      return validationRequired;
    }

    @Override
    public boolean isCommitRequired() {
      return commitRequired;
    }
  }

  private static final class WriteSetEntryImpl implements TwoPhaseCommitParticipant.WriteSetEntry {
    private final Type type;
    private final String namespaceName;
    private final String tableName;
    private final Key partitionKey;
    private final Optional<Key> clusteringKey;

    WriteSetEntryImpl(
        Type type,
        String namespaceName,
        String tableName,
        Key partitionKey,
        Optional<Key> clusteringKey) {
      this.type = type;
      this.namespaceName = namespaceName;
      this.tableName = tableName;
      this.partitionKey = partitionKey;
      this.clusteringKey = clusteringKey;
    }

    @Override
    public Type getType() {
      return type;
    }

    @Override
    public String getNamespaceName() {
      return namespaceName;
    }

    @Override
    public String getTableName() {
      return tableName;
    }

    @Override
    public Key getPartitionKey() {
      return partitionKey;
    }

    @Override
    public Optional<Key> getClusteringKey() {
      return clusteringKey;
    }
  }

  /**
   * A {@link TransactionCrudOperable.Scanner} that serializes its operations on the per-transaction
   * {@link ParticipantContext} — the same monitor every participant method holds, including the
   * context release that closes the scanners ({@code commitRecords} / {@code rollbackRecords}).
   * This keeps scanner iteration and context release mutually exclusive, so the not-thread-safe
   * underlying scanner is never touched by two threads at once.
   *
   * <p>Each {@code one()} / {@code all()} re-checks, under the lock, that the context has not been
   * released; an iteration that loses the race to a release surfaces a retriable {@link
   * CrudConflictException} (the {@link TransactionNotFoundException} the released context would
   * raise cannot be thrown from the scanner API) instead of reading through a released, closed
   * scanner. {@code iterator()} returns an iterator that drives {@code one()} for every element, so
   * {@code hasNext()} / {@code next()} inherit the same lock and liveness re-check.
   *
   * <p>An exception thrown by {@code one()}, {@code all()}, or {@code close()} makes the
   * transaction fail, as an exception of any other CRUD operation does. Once the transaction has
   * failed, {@code one()} and {@code all()} are rejected, and {@code close()} does nothing because
   * the scanner was discarded when the transaction failed.
   */
  private static final class SynchronizedParticipantScanner
      implements TransactionCrudOperable.Scanner {

    private final ParticipantContext pc;
    private final TransactionCrudOperable.Scanner delegate;

    SynchronizedParticipantScanner(
        ParticipantContext pc, TransactionCrudOperable.Scanner delegate) {
      this.pc = pc;
      this.delegate = delegate;
    }

    @Override
    public Optional<Result> one() throws CrudException {
      synchronized (pc) {
        checkNotReleased();
        pc.checkNotFailed();
        return pc.failOnException(delegate::one);
      }
    }

    @Override
    public List<Result> all() throws CrudException {
      synchronized (pc) {
        checkNotReleased();
        pc.checkNotFailed();
        return pc.failOnException(delegate::all);
      }
    }

    @Override
    public void close() throws CrudException {
      synchronized (pc) {
        if (pc.isFailed()) {
          return;
        }
        pc.failOnException(delegate::close);
      }
    }

    @Nonnull
    @Override
    public Iterator<Result> iterator() {
      // Drive iteration through this wrapper's one() (synchronized on pc, with the liveness
      // re-check) rather than returning delegate.iterator(): the delegate's iterator is bound to
      // the raw scanner, so its hasNext()/next() would touch the underlying scanner without the
      // lock.
      return new ScannerIterator<>(this);
    }

    // Translates a context released by a concurrent terminal step (a commitRecords /
    // rollbackRecords on another thread) into a retriable conflict, so the caller retries the whole
    // transaction rather than iterating a released, closed scanner. Must be called while
    // synchronized on pc.
    private void checkNotReleased() throws CrudConflictException {
      try {
        pc.checkAlive();
      } catch (TransactionNotFoundException e) {
        throw new CrudConflictException(e.getMessage(), e, e.getTransactionId().orElse(null));
      }
    }
  }

  /**
   * Per-transaction state: the shared {@link TransactionContext} plus a two-phase-commit lifecycle
   * status. The status enforces the order the Coordinator drives the protocol in (and rejects
   * application operations that arrive out of phase) by throwing {@link IllegalStateException}. It
   * is kept here rather than on {@link TransactionContext} because that class is shared with the
   * single-phase paths ({@code ConsensusCommit} / {@code ConsensusCommitManager}), which have no
   * such lifecycle.
   *
   * <p>The entry is removed from {@link #contexts} at the participant's last driven step (no
   * terminal retention). {@link Status#RELEASED} is not for retention: it only lets a concurrent
   * in-flight operation that obtained its reference before the removal observe the termination
   * (under the lock) and fail with {@link TransactionNotFoundException} instead of acting on a
   * finished transaction.
   *
   * <p>Apart from the status, it holds whether the transaction has failed, and the exception that
   * made it fail. Marking the transaction as rollback-only makes it fail without an exception. A
   * failed transaction stays {@code ACTIVE} and keeps its context, so that {@code rollbackRecords}
   * and {@code releaseTransactionContext} handle it as they handle any other active transaction.
   *
   * <p>Not internally synchronized: every status read/transition below must be performed while
   * synchronized on the instance (the participant holds {@code synchronized(context)} across check,
   * work, and transition so they are atomic and concurrent same-transaction operations are
   * serialized).
   */
  private static final class ParticipantContext {

    private enum Status {
      ACTIVE,
      PREPARED,
      VALIDATED,
      RELEASED
    }

    private final TransactionContext context;
    private Status status = Status.ACTIVE;

    private boolean failed;

    // The exception that made the transaction fail. It is null if the transaction failed by being
    // marked as rollback-only
    @Nullable private Exception failure;

    ParticipantContext(TransactionContext context) {
      this.context = context;
    }

    TransactionContext context() {
      return context;
    }

    /** Throws if the transaction has already been terminated (committed or rolled back). */
    void checkAlive() throws TransactionNotFoundException {
      if (status == Status.RELEASED) {
        throw new TransactionNotFoundException(
            CoreError.TRANSACTION_NOT_FOUND.buildMessage(), context.transactionId);
      }
    }

    /**
     * Requires {@code ACTIVE} and a transaction that has not failed (CRUD operations and {@code
     * prepareRecords}).
     */
    void checkActive() throws TransactionNotFoundException {
      checkAlive();
      if (status != Status.ACTIVE) {
        throw new IllegalStateException(CoreError.TRANSACTION_NOT_ACTIVE.buildMessage(status));
      }
      checkNotFailed();
    }

    /**
     * Throws if the transaction has failed, by a CRUD operation or by {@link #markRollbackOnly}.
     */
    void checkNotFailed() {
      if (!failed) {
        return;
      }
      if (failure == null) {
        throw new IllegalStateException(
            CoreError.TRANSACTION_MARKED_AS_ROLLBACK_ONLY.buildMessage());
      }
      throw new IllegalStateException(
          CoreError.TRANSACTION_ALREADY_FAILED.buildMessage(failure), failure);
    }

    /** Whether the transaction has failed, by a CRUD operation or by {@link #markRollbackOnly}. */
    boolean isFailed() {
      return failed;
    }

    /** Makes the transaction fail without an exception. Requires {@code ACTIVE}. */
    void markRollbackOnly() throws TransactionNotFoundException {
      checkAlive();
      if (status != Status.ACTIVE) {
        throw new IllegalStateException(CoreError.TRANSACTION_NOT_ACTIVE.buildMessage(status));
      }
      fail(null);
    }

    /**
     * Runs the given CRUD operation, and makes the transaction fail when the operation throws an
     * exception other than {@link UnsatisfiedConditionException}.
     */
    <T> T failOnException(ThrowableSupplier<T, CrudException> operation) throws CrudException {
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

    void failOnException(ThrowableRunnable<CrudException> operation) throws CrudException {
      failOnException(
          () -> {
            operation.run();
            return null;
          });
    }

    private void fail(@Nullable Exception e) {
      // Only an active transaction accepts CRUD operations and can be prepared, so there is
      // nothing to reject in the other statuses. The first reason is kept
      if (status != Status.ACTIVE || failed) {
        return;
      }
      failed = true;
      failure = e;

      // The transaction can no longer be prepared, so discard the open scanners without checking
      // or recording their results
      context.closeScanners();
    }

    /** Requires {@code PREPARED} ({@code validateRecords}). */
    void checkPrepared() throws TransactionNotFoundException {
      checkAlive();
      if (status != Status.PREPARED) {
        throw new IllegalStateException(CoreError.TRANSACTION_NOT_PREPARED.buildMessage(status));
      }
    }

    /** Requires {@code PREPARED} or {@code VALIDATED} ({@code commitRecords}). */
    void checkPreparedOrValidated() throws TransactionNotFoundException {
      checkAlive();
      if (status != Status.PREPARED && status != Status.VALIDATED) {
        throw new IllegalStateException(
            CoreError.TRANSACTION_NOT_PREPARED_OR_VALIDATED.buildMessage(status));
      }
    }

    /** Whether records have been PREPARED in storage (so a rollback must undo them). */
    boolean isPrepared() {
      return status == Status.PREPARED || status == Status.VALIDATED;
    }

    /** Whether the context has already been released (terminated). */
    boolean isReleased() {
      return status == Status.RELEASED;
    }

    void toPrepared() {
      status = Status.PREPARED;
    }

    void toValidated() {
      status = Status.VALIDATED;
    }

    void toReleased() {
      status = Status.RELEASED;
    }
  }
}

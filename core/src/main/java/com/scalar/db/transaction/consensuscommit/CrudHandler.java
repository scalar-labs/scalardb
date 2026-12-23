package com.scalar.db.transaction.consensuscommit;

import static com.google.common.base.Preconditions.checkNotNull;
import static com.scalar.db.transaction.consensuscommit.ConsensusCommitOperationAttributes.isImplicitPreReadEnabled;
import static com.scalar.db.transaction.consensuscommit.ConsensusCommitUtils.createGet;

import com.google.common.annotations.VisibleForTesting;
import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.Get;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.ScanAll;
import com.scalar.db.api.Scanner;
import com.scalar.db.api.Selection;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.api.TransactionCrudOperable;
import com.scalar.db.common.AbstractScanner;
import com.scalar.db.common.AbstractTransactionCrudOperableScanner;
import com.scalar.db.common.CoreError;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.storage.RetriableExecutionException;
import com.scalar.db.exception.transaction.CrudConflictException;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.io.Column;
import com.scalar.db.util.DiagnosticLog;
import com.scalar.db.util.ScalarDbUtils;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;
import javax.annotation.concurrent.ThreadSafe;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@ThreadSafe
public class CrudHandler {
  private static final Logger logger = LoggerFactory.getLogger(CrudHandler.class);
  private static final int MAX_BEFORE_INDEX_CHECK_RETRIES = 3;
  private final DistributedStorage storage;
  private final RecoveryExecutor recoveryExecutor;
  private final TransactionTableMetadataManager tableMetadataManager;
  private final boolean isIncludeMetadataEnabled;
  private final boolean isIndexEventuallyConsistentReadEnabled;
  private final int scanFetchSize;
  private final MutationConditionsValidator mutationConditionsValidator;
  private final ParallelExecutor parallelExecutor;

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public CrudHandler(
      DistributedStorage storage,
      RecoveryExecutor recoveryExecutor,
      TransactionTableMetadataManager tableMetadataManager,
      boolean isIncludeMetadataEnabled,
      boolean isIndexEventuallyConsistentReadEnabled,
      int scanFetchSize,
      ParallelExecutor parallelExecutor) {
    this.storage = checkNotNull(storage);
    this.recoveryExecutor = checkNotNull(recoveryExecutor);
    this.tableMetadataManager = checkNotNull(tableMetadataManager);
    this.isIncludeMetadataEnabled = isIncludeMetadataEnabled;
    this.isIndexEventuallyConsistentReadEnabled = isIndexEventuallyConsistentReadEnabled;
    this.scanFetchSize = scanFetchSize;
    this.mutationConditionsValidator = new MutationConditionsValidator();
    this.parallelExecutor = checkNotNull(parallelExecutor);
  }

  @VisibleForTesting
  CrudHandler(
      DistributedStorage storage,
      RecoveryExecutor recoveryExecutor,
      TransactionTableMetadataManager tableMetadataManager,
      boolean isIncludeMetadataEnabled,
      boolean isIndexEventuallyConsistentReadEnabled,
      int scanFetchSize,
      MutationConditionsValidator mutationConditionsValidator,
      ParallelExecutor parallelExecutor) {
    this.storage = checkNotNull(storage);
    this.recoveryExecutor = checkNotNull(recoveryExecutor);
    this.tableMetadataManager = checkNotNull(tableMetadataManager);
    this.isIncludeMetadataEnabled = isIncludeMetadataEnabled;
    this.isIndexEventuallyConsistentReadEnabled = isIndexEventuallyConsistentReadEnabled;
    this.scanFetchSize = scanFetchSize;
    this.mutationConditionsValidator = checkNotNull(mutationConditionsValidator);
    this.parallelExecutor = checkNotNull(parallelExecutor);
  }

  public Optional<Result> get(Get get, TransactionContext context) throws CrudException {
    TransactionTableMetadata txMetadata = getTransactionTableMetadata(get, context.transactionId);
    TableMetadata metadata = txMetadata.getTableMetadata();

    Snapshot.Key key;
    if (ScalarDbUtils.isSecondaryIndexSpecified(get, metadata)) {
      // In case of a Get with index, we don't know the key until we read the record
      key = null;
    } else {
      key = new Snapshot.Key(get);
    }

    if (isSnapshotReadRequired(context)) {
      readUnread(key, get, context, txMetadata);
      return context
          .snapshot
          .getResult(key, get)
          .map(
              r ->
                  new FilteredResult(
                      r, get.getProjections(), txMetadata, isIncludeMetadataEnabled));
    } else {
      Optional<TransactionResult> result = read(key, get, context, txMetadata);
      return context
          .snapshot
          .mergeResult(key, result, get.getConjunctions())
          .map(
              r ->
                  new FilteredResult(
                      r, get.getProjections(), txMetadata, isIncludeMetadataEnabled));
    }
  }

  /**
   * Executes the Gets as {@link #get(Get, TransactionContext)} would one by one, but runs the Gets
   * on distinct records in parallel. Gets of the same transaction can run concurrently because they
   * only add to the read set and the get set, which are concurrent maps, and to the recovery
   * results, a concurrent list, while the write set and the delete set stay unchanged. Two Gets on
   * the same record, however, would race on the read set, so a Get on a record that another Get of
   * the list already reads, and a Get with index, whose record is unknown until it is read, run one
   * by one after the others. When parallel batch Gets are disabled, the Gets on distinct records
   * run one by one on the calling thread instead, still before the others.
   *
   * <p>When some of the parallel Gets fail, the ones that have not started yet are skipped, and
   * this waits for the running ones to finish, so that none of them is left running on the
   * transaction. It then throws the failure of the first failed Get in the order of the Gets.
   * Unlike in a serial run, Gets after it in the order may have run as well, and the failure thrown
   * may not be the one a serial run would hit first.
   *
   * @param gets the Gets
   * @param context the transaction context
   * @return the results of the Gets, in the order of the Gets
   * @throws CrudException if any of the Gets fails
   */
  public List<Optional<Result>> batchGet(List<Get> gets, TransactionContext context)
      throws CrudException {
    @SuppressWarnings("unchecked")
    Optional<Result>[] results = new Optional[gets.size()];
    if (gets.size() < 2) {
      for (int i = 0; i < gets.size(); i++) {
        results[i] = get(gets.get(i), context);
      }
      return Arrays.asList(results);
    }

    CrudException[] failures = new CrudException[gets.size()];
    AtomicBoolean failed = new AtomicBoolean();
    List<ParallelExecutor.ParallelExecutorTask> tasks = new ArrayList<>();
    List<Integer> serial = new ArrayList<>();
    Set<Snapshot.Key> keys = new HashSet<>();
    for (int i = 0; i < gets.size(); i++) {
      Get get = gets.get(i);
      TableMetadata metadata =
          getTransactionTableMetadata(get, context.transactionId).getTableMetadata();
      if (!ScalarDbUtils.isSecondaryIndexSpecified(get, metadata)
          && keys.add(new Snapshot.Key(get))) {
        int index = i;
        tasks.add(
            () -> {
              // Once a Get fails, the Gets that have not started yet are skipped
              if (failed.get()) {
                return;
              }
              try {
                results[index] = get(get, context);
              } catch (CrudException e) {
                failures[index] = e;
                failed.set(true);
              }
            });
      } else {
        serial.add(i);
      }
    }

    if (!tasks.isEmpty()) {
      parallelExecutor.executeBatchGets(tasks, context.transactionId);
    }
    for (CrudException failure : failures) {
      if (failure != null) {
        throw failure;
      }
    }
    for (int i : serial) {
      results[i] = get(gets.get(i), context);
    }
    return Arrays.asList(results);
  }

  // Only for a Get with index, the argument `key` is null
  @VisibleForTesting
  void readUnread(
      @Nullable Snapshot.Key key,
      Get get,
      TransactionContext context,
      TransactionTableMetadata txMetadata)
      throws CrudException {
    if (!context.snapshot.containsKeyInGetSet(get)) {
      read(key, get, context, txMetadata);
    }
  }

  @VisibleForTesting
  Optional<TransactionResult> read(
      @Nullable Snapshot.Key originalKey,
      Get get,
      TransactionContext context,
      TransactionTableMetadata txMetadata)
      throws CrudException {
    TableMetadata metadata = txMetadata.getTableMetadata();
    boolean beforeIndexCheckRequired = requiresBeforeIndexCheck(get, txMetadata);

    for (int i = 0; ; i++) {
      @Nullable Snapshot.Key key = originalKey;
      Optional<TransactionResult> result;
      boolean indexKeyFilteredOut;

      if (ScalarDbUtils.isSecondaryIndexSpecified(get, metadata)) {
        // For a Get with index, we read with a Scan with index instead of a single-row Get. A
        // delete + insert on two records that have different primary keys but the same index value
        // can momentarily leave two physical rows (a DELETED record and a PREPARED record). A
        // single-row storage Get rejects that with GET_OPERATION_USED_FOR_NON_EXACT_MATCH_SELECTION
        // before lazy recovery can resolve the transient state. Reading with a Scan lets us run
        // lazy recovery per row and then assert that at most one record survives.
        IndexGetResolution resolution = resolveIndexGet(get, context, metadata);
        result = resolution.result;
        key = resolution.key;
        indexKeyFilteredOut = resolution.indexKeyFilteredOut;
      } else {
        Optional<TransactionResult> fromStorage =
            getFromStorage(get, metadata, context.transactionId);
        if (fromStorage.isPresent()) {
          RecoveredResult recovered =
              recoverAndFilter(key, get, fromStorage.get(), context, metadata);
          result = recovered.result;
          indexKeyFilteredOut = recovered.indexKeyFilteredOut;
        } else {
          result = Optional.empty();
          indexKeyFilteredOut = false;
        }
      }

      // Check if there are PREPARED/DELETED records whose committed (before-image) values match
      // the query. If any were rolled back, the storage read result may be stale, so retry from
      // the beginning before caching into the snapshot.
      if (beforeIndexCheckRequired && checkAndRecoverBeforeIndexRecords(get, context, txMetadata)) {
        if (i >= MAX_BEFORE_INDEX_CHECK_RETRIES - 1) {
          throw new CrudConflictException(
              CoreError.CONSENSUS_COMMIT_BEFORE_INDEX_RECOVERY_RETRY_LIMIT_EXCEEDED.buildMessage(
                  context.transactionId),
              context.transactionId);
        }
        continue;
      }

      // Put the result in the snapshot.
      //
      // When the result is present, we always cache it. When the result is absent, we cache
      // Optional.empty() only when we are certain that no record exists for this key. That
      // requires both of the following conditions to hold:
      //
      //   (a) get.getConjunctions().isEmpty(): the Get has no conjunctions (additional
      //       predicates applied on top of the key/index lookup). If conjunctions exist, a
      //       record may actually exist for this key but have been filtered out by the
      //       conjunctions above. In that case we cannot conclude that the record is absent, so
      //       we must not cache Optional.empty().
      //
      //   (b) !indexKeyFilteredOut: the result was not discarded by the post-rollback
      //       index-key check above. If it was, a record does exist for this key, but its
      //       index column value was reverted by rollback to a value that no longer matches the
      //       queried index key. Caching Optional.empty() in that case would be incorrect
      //       because the record still exists with a different index value.
      if (result.isPresent() || (get.getConjunctions().isEmpty() && !indexKeyFilteredOut)) {
        if (key != null) {
          putIntoReadSetInSnapshot(key, result, context);
        } else {
          // Only for a Get with index, the argument `key` is null

          if (result.isPresent()) {
            // Only when we can get the record with the Get with index, we can put it into the read
            // set
            key = new Snapshot.Key(get, result.get(), metadata);
            putIntoReadSetInSnapshot(key, result, context);
          }
        }
      }
      putIntoGetSetInSnapshot(get, result, context);

      return result;
    }
  }

  /**
   * Reads a Get with index by issuing a Scan with index and resolving each matched row through lazy
   * recovery, then asserts that at most one record survives. This is necessary because a single-row
   * storage Get throws {@code GET_OPERATION_USED_FOR_NON_EXACT_MATCH_SELECTION} as soon as the
   * index matches more than one physical row, which happens transiently while a delete + insert
   * that share the index value are mid-commit (a DELETED and a PREPARED record coexist). Running
   * recovery per row resolves the transient duplicate; if more than one genuinely committed record
   * still matches, the same exact-match error is raised here so callers are still told to use a
   * Scan.
   *
   * <p>Unlike {@link #scan}, this does not apply {@code verifyNoOverlap}, so a same-transaction
   * write followed by an index Get behaves exactly as a non-index {@link #read} does.
   *
   * <p>The Scan with index is read through {@link #scanEveryRecordFromStorage}, which reads it with
   * the scan fetch size as its limit first. Every matched row is processed, and the result does not
   * depend on the order of the rows, so unlike a scan (see {@link #shouldProbe}), it is read this
   * way also in a serializable transaction.
   *
   * @param get the Get with index to resolve
   * @param context the current transaction context
   * @param metadata the table metadata
   * @return the single surviving record (if any), its resolved snapshot key, and whether a result
   *     was dropped by the post-rollback index-key filter
   * @throws CrudException if scanning or recovery fails
   * @throws IllegalArgumentException if more than one genuinely committed record matches the index
   *     value (the Get-with-index exact-match contract cannot be satisfied)
   */
  private IndexGetResolution resolveIndexGet(
      Get get, TransactionContext context, TableMetadata metadata) throws CrudException {
    Scan indexScan = ConsensusCommitUtils.createScanWithIndexFromGet(get);

    Optional<TransactionResult> survivor = Optional.empty();
    @Nullable Snapshot.Key survivorKey = null;
    boolean indexKeyFilteredOut = false;

    try (Scanner scanner =
        scanEveryRecordFromStorage(
            ConsensusCommitUtils.prepareScanForStorage(indexScan, metadata, false),
            context.transactionId)) {
      for (Result r : scanner) {
        TransactionResult result = new TransactionResult(r);
        Snapshot.Key key = new Snapshot.Key(get, r, metadata);
        RecoveredResult recovered = recoverAndFilter(key, get, result, context, metadata);
        if (recovered.indexKeyFilteredOut) {
          indexKeyFilteredOut = true;
        }
        if (recovered.result.isPresent()) {
          if (survivor.isPresent()) {
            // More than one record survives recovery for this index value, so the Get-with-index
            // exact-match contract cannot be satisfied. Raise the same error the storage layer
            // raises for a single-row Get matching multiple rows, but only after lazy recovery has
            // resolved any transient duplicates.
            throw new IllegalArgumentException(
                CoreError.GET_OPERATION_USED_FOR_NON_EXACT_MATCH_SELECTION.buildMessage(get));
          }
          survivor = recovered.result;
          survivorKey = key;
        }
      }
    } catch (IllegalArgumentException e) {
      // The >1-survivor exact-match contract violation thrown above is a RuntimeException too;
      // rethrow it explicitly so it is not handled by the ExecutionException-unwrapping branch
      // below.
      throw e;
    } catch (RuntimeException e) {
      if (e.getCause() instanceof ExecutionException) {
        ExecutionException cause = (ExecutionException) e.getCause();
        throw new CrudException(
            CoreError.CONSENSUS_COMMIT_SCANNING_RECORDS_FROM_STORAGE_FAILED.buildMessage(
                cause.getMessage()),
            cause,
            context.transactionId);
      }
      throw e;
    } catch (IOException e) {
      logger.warn("Failed to close the scanner. Transaction ID: {}", context.transactionId, e);
    }

    return new IndexGetResolution(survivor, survivorKey, indexKeyFilteredOut);
  }

  /**
   * Runs lazy recovery on a single uncommitted storage result and applies the post-rollback
   * index-key filter and conjunction filter, without caching anything into the snapshot. A
   * committed result is returned as-is (still subject to conjunction filtering). Shared by the
   * single-row read path ({@link #read}), the index-Get resolution ({@link #resolveIndexGet}), and
   * the scan paths ({@link #scanInternal}, {@link ConsensusCommitStorageScanner#one}); each caller
   * is responsible for its own snapshot caching.
   *
   * <p>Only the Get paths use {@code indexKeyFilteredOut}, where it guards caching {@code
   * Optional.empty()} for a single key. The scan paths ignore it: a scan returns each surviving row
   * independently and never caches an absent result.
   *
   * @param key the snapshot key of the record
   * @param selection the original selection (Get or Scan); used to choose the recovery type, to
   *     decide whether the post-rollback index-key filter applies, and to read the conjunctions
   * @param result the storage result to recover and filter
   * @param context the current transaction context
   * @param metadata the table metadata
   * @return the recovered and filtered result, together with whether a present result was dropped
   *     by the post-rollback index-key filter
   * @throws CrudException if recovery fails
   */
  private RecoveredResult recoverAndFilter(
      Snapshot.Key key,
      Selection selection,
      TransactionResult result,
      TransactionContext context,
      TableMetadata metadata)
      throws CrudException {
    Optional<TransactionResult> ret;
    boolean indexKeyFilteredOut = false;
    if (!result.isCommitted()) {
      // Lazy recovery
      RecoveryExecutor.Result recoveryResult = executeRecovery(key, selection, result, context);

      // After recovery (e.g., rollback), the index column value may have changed back to its
      // original value, which might not match the queried index key. Filter out such results.
      if (recoveryResult.rolledBack
          && ScalarDbUtils.isSecondaryIndexSpecified(selection, metadata)) {
        Optional<TransactionResult> unfiltered = recoveryResult.recoveredResult;
        ret = unfiltered.filter(r -> resultMatchesIndexKey(selection, r));
        if (unfiltered.isPresent() && !ret.isPresent()) {
          indexKeyFilteredOut = true;
        }
      } else {
        ret = recoveryResult.recoveredResult;
      }
    } else {
      ret = Optional.of(result);
    }

    // Because we also get records whose before images match the conjunctions, we need to check if
    // the current status of the records actually match the conjunctions.
    ret = ret.filter(r -> ConsensusCommitUtils.matchesConjunctions(r.getColumns(), selection));

    return new RecoveredResult(ret, indexKeyFilteredOut);
  }

  /**
   * Executes lazy recovery for a single uncommitted record and registers the recovery's future in
   * the transaction context so its completion can be awaited later. The future is registered
   * unconditionally, regardless of whether the record was rolled back or forward. The recovery type
   * is chosen from the isolation level and read-only mode: in READ_COMMITTED the committed
   * (before-image) result is returned (and recovered too, unless the transaction is read-only),
   * while in SNAPSHOT and SERIALIZABLE the record is recovered and the latest result is returned.
   *
   * <p>The before-index recovery path ({@link #checkAndRecoverBeforeIndexRecords}) deliberately
   * does not use this method: it must force {@code RETURN_LATEST_RESULT_AND_RECOVER} regardless of
   * isolation and must distinguish rolled-back records (which trigger a retry) from rolled-forward
   * ones (which are registered for async completion).
   *
   * @param key the snapshot key of the record
   * @param selection the original selection (Get or Scan) that read the record
   * @param result the uncommitted storage result to recover
   * @param context the current transaction context
   * @return the recovery result (the recovered record and whether it was rolled back)
   * @throws CrudException if recovery fails
   */
  private RecoveryExecutor.Result executeRecovery(
      Snapshot.Key key, Selection selection, TransactionResult result, TransactionContext context)
      throws CrudException {
    RecoveryExecutor.RecoveryType recoveryType;
    if (context.isolation == Isolation.READ_COMMITTED) {
      // In READ_COMMITTED isolation

      if (context.readOnly) {
        // In read-only mode, we don't recover the record, but return the committed result
        // (before-image)
        recoveryType = RecoveryExecutor.RecoveryType.RETURN_COMMITTED_RESULT_AND_NOT_RECOVER;
      } else {
        // In read-write mode, we recover the record and return the committed result (before-image)
        recoveryType = RecoveryExecutor.RecoveryType.RETURN_COMMITTED_RESULT_AND_RECOVER;
      }
    } else {
      // In SNAPSHOT or SERIALIZABLE isolation, we always recover the record and return the latest
      // result
      recoveryType = RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER;
    }

    RecoveryExecutor.Result recoveryResult =
        recoveryExecutor.execute(key, selection, result, context.transactionId, recoveryType);
    context.recoveryResults.add(recoveryResult);
    return recoveryResult;
  }

  public List<Result> scan(Scan scan, TransactionContext context) throws CrudException {
    TransactionTableMetadata txMetadata = getTransactionTableMetadata(scan, context.transactionId);
    LinkedHashMap<Snapshot.Key, TransactionResult> results =
        scanInternal(scan, context, txMetadata);
    // The batch scan path exempts nothing: no write can be interleaved with it, so a key found in
    // the write set here was necessarily written before the scan ran.
    verifyNoOverlap(scan, results, Collections.emptySet(), context);
    return results.values().stream()
        .map(
            r -> new FilteredResult(r, scan.getProjections(), txMetadata, isIncludeMetadataEnabled))
        .collect(Collectors.toList());
  }

  private LinkedHashMap<Snapshot.Key, TransactionResult> scanInternal(
      Scan scan, TransactionContext context, TransactionTableMetadata txMetadata)
      throws CrudException {
    TableMetadata metadata = txMetadata.getTableMetadata();

    Optional<LinkedHashMap<Snapshot.Key, TransactionResult>> resultsInSnapshot =
        context.snapshot.getResults(scan);
    if (resultsInSnapshot.isPresent()) {
      return resultsInSnapshot.get();
    }

    boolean beforeIndexCheckRequired = requiresBeforeIndexCheck(scan, txMetadata);

    for (int i = 0; ; i++) {
      LinkedHashMap<Snapshot.Key, TransactionResult> results = new LinkedHashMap<>();

      try (Scanner scanner = scanFromStorageWithProbe(scan, metadata, context)) {
        for (Result r : scanner) {
          TransactionResult result = new TransactionResult(r);
          Snapshot.Key key = new Snapshot.Key(scan, r, metadata);
          // Not put into the read set yet: this attempt may be discarded below.
          Optional<TransactionResult> processedScanResult =
              recoverAndFilter(key, scan, result, context, metadata).result;
          processedScanResult.ifPresent(res -> results.put(key, res));

          if (scan.getLimit() > 0 && results.size() >= scan.getLimit()) {
            // If the scan has a limit, we stop scanning when we reach the limit.
            break;
          }
        }
      } catch (RuntimeException e) {
        if (e.getCause() instanceof ExecutionException) {
          ExecutionException cause = (ExecutionException) e.getCause();
          throw new CrudException(
              CoreError.CONSENSUS_COMMIT_SCANNING_RECORDS_FROM_STORAGE_FAILED.buildMessage(
                  cause.getMessage()),
              cause,
              context.transactionId);
        }
        throw e;
      } catch (IOException e) {
        logger.warn("Failed to close the scanner. Transaction ID: {}", context.transactionId, e);
      }

      // Check if there are PREPARED/DELETED records whose committed (before-image) values match
      // the query. If any were rolled back, the scan result may be stale, so retry from the
      // beginning before caching into the snapshot.
      if (beforeIndexCheckRequired
          && checkAndRecoverBeforeIndexRecords(scan, context, txMetadata)) {
        if (i >= MAX_BEFORE_INDEX_CHECK_RETRIES - 1) {
          throw new CrudConflictException(
              CoreError.CONSENSUS_COMMIT_BEFORE_INDEX_RECOVERY_RETRY_LIMIT_EXCEEDED.buildMessage(
                  context.transactionId),
              context.transactionId);
        }
        continue;
      }

      // Put the results in the snapshot. Only an accepted attempt's rows go into the read set, so a
      // discarded attempt leaves no stale version there.
      results.forEach((key, res) -> putIntoReadSetInSnapshot(key, Optional.of(res), context));
      putIntoScanSetInSnapshot(scan, results, context);

      return results;
    }
  }

  public TransactionCrudOperable.Scanner getScanner(Scan scan, TransactionContext context)
      throws CrudException {
    TransactionTableMetadata txMetadata = getTransactionTableMetadata(scan, context.transactionId);
    ConsensusCommitScanner scanner;
    Optional<LinkedHashMap<Snapshot.Key, TransactionResult>> resultsInSnapshot =
        context.snapshot.getResults(scan);
    if (resultsInSnapshot.isPresent()) {
      scanner =
          new ConsensusCommitSnapshotScanner(scan, context, txMetadata, resultsInSnapshot.get());
    } else {
      scanner = new ConsensusCommitStorageScanner(scan, context, txMetadata);
    }

    context.scanners.add(scanner);
    return scanner;
  }

  private void putIntoReadSetInSnapshot(
      Snapshot.Key key, Optional<TransactionResult> result, TransactionContext context) {
    // In read-only mode, we don't need to put the result into the read set
    if (!context.readOnly && !context.snapshot.containsKeyInReadSet(key)) {
      context.snapshot.putIntoReadSet(key, result);
    }
  }

  private boolean isSnapshotReadRequired(TransactionContext context) {
    // In one-operation mode, we don't need snapshot reads
    return !context.oneOperation && context.isSnapshotReadRequired();
  }

  private boolean isValidationOrSnapshotReadRequired(TransactionContext context) {
    return context.isValidationPossiblyRequired() || isSnapshotReadRequired(context);
  }

  private void putIntoGetSetInSnapshot(
      Get get, Optional<TransactionResult> result, TransactionContext context) {
    // If neither validation nor snapshot reads are required, we don't need to put the result into
    // the get set
    if (isValidationOrSnapshotReadRequired(context)) {
      context.snapshot.putIntoGetSet(get, result);
    }
  }

  private void putIntoScanSetInSnapshot(
      Scan scan,
      LinkedHashMap<Snapshot.Key, TransactionResult> results,
      TransactionContext context) {
    // If neither validation nor snapshot reads are required, we don't need to put the results into
    // the scan set
    if (isValidationOrSnapshotReadRequired(context)) {
      context.snapshot.putIntoScanSet(scan, results);
    }
  }

  private void putIntoScannerSetInSnapshot(
      Scan scan,
      LinkedHashMap<Snapshot.Key, TransactionResult> results,
      TransactionContext context) {
    // if validation is not required, we don't need to put the results into the scanner set
    if (context.isValidationPossiblyRequired()) {
      context.snapshot.putIntoScannerSet(scan, results);
    }
  }

  private void verifyNoOverlap(
      Scan scan,
      Map<Snapshot.Key, TransactionResult> results,
      @Nullable Set<Snapshot.Key> exemptKeys,
      TransactionContext context) {
    if (isOverlapVerificationRequired(context)) {
      // Reaching here guarantees exemptKeys was allocated: both scanners allocate it under exactly
      // this condition, and the flags it reads are final on the context, so the condition cannot
      // have differed at construction time. A scanner that skips the allocation therefore never
      // gets here. The batch scan path passes an empty set explicitly.
      assert exemptKeys != null;

      context.snapshot.verifyNoOverlap(scan, results, exemptKeys);
    }
  }

  /**
   * Returns whether this transaction has not yet written or deleted the given key.
   *
   * <p>A scanner calls this at the moment it produces a record. If the key is still absent from
   * both the write set and the delete set, any later write to it necessarily happened after the
   * caller had already seen the record, which is safe and makes the key exempt from the overlap
   * check at close time. A key that is already written or deleted here is never exempt, so the scan
   * is still rejected for it. Union membership is monotonic (see {@link Snapshot#putIntoWriteSet}),
   * which is what makes this membership test equivalent to comparing the order of the two
   * operations.
   */
  private boolean isNotYetWrittenOrDeleted(Snapshot.Key key, TransactionContext context) {
    return !context.snapshot.containsKeyInWriteSet(key)
        && !context.snapshot.containsKeyInDeleteSet(key);
  }

  private boolean isOverlapVerificationRequired(TransactionContext context) {
    // In either read-only mode or one-operation mode, we don't need to verify overlap
    return !context.readOnly && !context.oneOperation;
  }

  public void put(Put put, TransactionContext context) throws CrudException {
    TransactionTableMetadata txMetadata = getTransactionTableMetadata(put, context.transactionId);
    Snapshot.Key key = new Snapshot.Key(put);

    if (put.getCondition().isPresent()
        && (!isImplicitPreReadEnabled(put) && !context.snapshot.containsKeyInReadSet(key))) {
      throw new IllegalArgumentException(
          CoreError
              .CONSENSUS_COMMIT_PUT_CANNOT_HAVE_CONDITION_WHEN_TARGET_RECORD_UNREAD_AND_IMPLICIT_PRE_READ_DISABLED
              .buildMessage(put));
    }

    if (put.getCondition().isPresent()) {
      if (isImplicitPreReadEnabled(put) && !context.snapshot.containsKeyInReadSet(key)) {
        read(key, createGet(key), context, txMetadata);
      }
      mutationConditionsValidator.checkIfConditionIsSatisfied(
          put, context.snapshot.getResult(key).orElse(null), context.transactionId);
    }

    context.snapshot.putIntoWriteSet(key, put);
  }

  public void delete(Delete delete, TransactionContext context) throws CrudException {
    TransactionTableMetadata txMetadata =
        getTransactionTableMetadata(delete, context.transactionId);
    Snapshot.Key key = new Snapshot.Key(delete);

    if (delete.getCondition().isPresent()) {
      if (!context.snapshot.containsKeyInReadSet(key)) {
        read(key, createGet(key), context, txMetadata);
      }
      mutationConditionsValidator.checkIfConditionIsSatisfied(
          delete, context.snapshot.getResult(key).orElse(null), context.transactionId);
    }

    context.snapshot.putIntoDeleteSet(key, delete);
  }

  public void readIfImplicitPreReadEnabled(TransactionContext context) throws CrudException {
    List<ParallelExecutor.ParallelExecutorTask> tasks = new ArrayList<>();

    // For each put in the write set, if implicit pre-read is enabled and the record is not read
    // yet, read the record
    for (Map.Entry<Snapshot.Key, Put> entry : context.snapshot.getWriteSet()) {
      Put put = entry.getValue();
      if (isImplicitPreReadEnabled(put)) {
        Snapshot.Key key = entry.getKey();
        if (!context.snapshot.containsKeyInReadSet(key)) {
          Get get = createGet(key);
          TransactionTableMetadata txMetadata =
              getTransactionTableMetadata(get, context.transactionId);
          tasks.add(() -> read(key, get, context, txMetadata));
        }
      }
    }

    // For each delete in the write set, if the record is not read yet, read the record. This is
    // unconditional, unlike the puts above, and ParticipantCommitHandler relies on it to leave the
    // deletes out of the recovery of the records blocking the writes of a transaction
    for (Map.Entry<Snapshot.Key, Delete> entry : context.snapshot.getDeleteSet()) {
      Snapshot.Key key = entry.getKey();
      if (!context.snapshot.containsKeyInReadSet(key)) {
        Get get = createGet(key);
        TransactionTableMetadata txMetadata =
            getTransactionTableMetadata(get, context.transactionId);
        tasks.add(() -> read(key, get, context, txMetadata));
      }
    }

    if (!tasks.isEmpty()) {
      parallelExecutor.executeImplicitPreRead(tasks, context.transactionId);
    }
  }

  /**
   * Waits for the completion of recovery tasks if necessary.
   *
   * <p>This method is expected to be called before committing the transaction.
   *
   * <p>We wait for the completion of recovery tasks when the recovered records are either in the
   * write set or delete set, or when serializable validation is required.
   *
   * <p>This is necessary because:
   *
   * <ul>
   *   <li>For records in the write set or delete set, if we don’t wait for recovery tasks for them
   *       to complete, we might attempt to perform prepare-records on records whose status is still
   *       PREPARED or DELETED.
   *       <ul>
   *         <li>If we perform prepare-records on records that should be rolled forward, the
   *             prepare-records will succeed. However, it will create a PREPARED-state before
   *             image, which is unexpected. While this may not affect correctness, it’s something
   *             we should avoid.
   *         <li>If we perform prepare-records on records that should be rolled back, the
   *             prepare-records will always fail, causing the transaction to abort.
   *         <li>If we one-phase commit updates of records that should be rolled forward, the
   *             updates will succeed. However, they will leave the before images in the committed
   *             records because they set the before image columns to null only when the read
   *             results have a before image, and the results returned for such records have none.
   *       </ul>
   *   <li>When serializable validation is required, if we don’t wait for recovery tasks to
   *       complete, the validation could fail due to records with PREPARED or DELETED status.
   * </ul>
   *
   * @param context the transaction context
   * @throws CrudConflictException if any recovery task fails due to a conflict
   * @throws CrudException if any recovery task fails
   */
  public void waitForRecoveryCompletionIfNecessary(TransactionContext context)
      throws CrudException {
    for (RecoveryExecutor.Result recoveryResult : context.recoveryResults) {
      if (context.snapshot.containsKeyInWriteSet(recoveryResult.key)
          || context.snapshot.containsKeyInDeleteSet(recoveryResult.key)
          || context.isValidationPossiblyRequired()) {
        waitForRecoveryCompletion(recoveryResult, context.transactionId);
      }
    }
  }

  @VisibleForTesting
  void waitForRecoveryCompletion(TransactionContext context) throws CrudException {
    for (RecoveryExecutor.Result recoveryResult : context.recoveryResults) {
      waitForRecoveryCompletion(recoveryResult, context.transactionId);
    }
  }

  private void waitForRecoveryCompletion(
      RecoveryExecutor.Result recoveryResult, String transactionId) throws CrudException {
    try {
      recoveryResult.recoveryFuture.get();
    } catch (java.util.concurrent.ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof CrudException) {
        throw (CrudException) cause;
      }
      if (cause instanceof RetriableExecutionException) {
        // The recovery mutation faced a conflict that outlived the retries in RecoveryHandler. The
        // record is left unrecovered, and a subsequent read recovers it, so the caller can resolve
        // this by retrying the transaction. Report it as a conflict to say so.
        throw new CrudConflictException(
            CoreError.CONSENSUS_COMMIT_CONFLICT_OCCURRED_WHEN_RECOVERING_RECORDS.buildMessage(
                cause.getMessage()),
            cause,
            transactionId);
      }

      throw new CrudException(
          CoreError.CONSENSUS_COMMIT_RECOVERING_RECORDS_FAILED.buildMessage(cause.getMessage()),
          cause,
          transactionId);
    } catch (Exception e) {
      throw new CrudException(
          CoreError.CONSENSUS_COMMIT_RECOVERING_RECORDS_FAILED.buildMessage(e.getMessage()),
          e,
          transactionId);
    }
  }

  @VisibleForTesting
  Optional<TransactionResult> getFromStorage(Get get, TableMetadata metadata, String transactionId)
      throws CrudException {
    try {
      return storage
          .get(ConsensusCommitUtils.prepareGetForStorage(get, metadata))
          .map(TransactionResult::new);
    } catch (ExecutionException e) {
      throw new CrudException(
          CoreError.CONSENSUS_COMMIT_READING_RECORD_FROM_STORAGE_FAILED.buildMessage(
              e.getMessage()),
          e,
          transactionId);
    }
  }

  private Scanner scanFromStorage(
      Scan scan, TableMetadata metadata, String transactionId, boolean keepLimit)
      throws CrudException {
    return openStorageScanner(
        ConsensusCommitUtils.prepareScanForStorage(scan, metadata, keepLimit), transactionId);
  }

  private Scanner openStorageScanner(Scan storageScan, String transactionId) throws CrudException {
    try {
      return storage.scan(storageScan);
    } catch (ExecutionException e) {
      throw new CrudException(
          CoreError.CONSENSUS_COMMIT_SCANNING_RECORDS_FROM_STORAGE_FAILED.buildMessage(
              e.getMessage()),
          e,
          transactionId);
    }
  }

  private Scanner scanFromStorageWithProbe(
      Scan scan, TableMetadata metadata, TransactionContext context) throws CrudException {
    if (shouldProbe(scan, metadata, context, false)) {
      return resolveProbe(
          scanFromStorage(scan, metadata, context.transactionId, true),
          scan,
          metadata,
          context.transactionId);
    }
    return scanFromStorage(scan, metadata, context.transactionId, false);
  }

  /**
   * Returns whether to read the given scan with its limit first. Such a read, a probe, lets the
   * storage stop reading early, but the recovery process and the conjunction processing may exclude
   * some of its records. So the records of a probe are used only when none of them can be excluded
   * (see {@link #isProbeUsable}). Otherwise, they are discarded without being processed, and the
   * scan is read without the limit as it would be without the probe.
   *
   * <p>In a serializable transaction, the validation re-reads every scan at commit, so only a
   * partition scan is probed. The validation reads the scan without the limit and compares the
   * records with the ones the scan returned, in order. A partition scan returns its records ordered
   * by the whole clustering key, so its first records are the same with and without the limit.
   * Other scans have no such order, and the storage may return their records in a different order
   * when the limit differs.
   *
   * <p>A scanner holds the records of a probe until it returns them, so it probes only when the
   * limit does not exceed the scan fetch size: the storage reads the records in one round trip, and
   * the scanner holds no more records than the storage scanner fetches at a time.
   *
   * @param scan the scan
   * @param metadata the table metadata
   * @param context the transaction context
   * @param forScanner whether the scan is read through a scanner
   * @return whether to probe the scan
   */
  private boolean shouldProbe(
      Scan scan, TableMetadata metadata, TransactionContext context, boolean forScanner) {
    if (scan.getLimit() <= 0) {
      return false;
    }
    if (context.isValidationPossiblyRequired()
        && (scan instanceof ScanAll || ScalarDbUtils.isSecondaryIndexSpecified(scan, metadata))) {
      return false;
    }
    return !forScanner || scan.getLimit() <= scanFetchSize;
  }

  /**
   * Reads the records of a probe and returns the scanner to read the scan through: one over the
   * records of the probe if they are usable, otherwise a new storage scanner without the limit. The
   * scanner of the probe is closed in either case, also when this throws.
   *
   * @param probeScanner the storage scanner of the probe
   * @param scan the scan
   * @param metadata the table metadata
   * @param transactionId the transaction ID
   * @return the scanner to read the scan through
   * @throws CrudException if reading the probe or opening the storage scanner fails
   */
  private Scanner resolveProbe(
      Scanner probeScanner, Scan scan, TableMetadata metadata, String transactionId)
      throws CrudException {
    List<Result> records = readProbe(probeScanner, scan.getLimit(), transactionId);
    if (DiagnosticLog.isTarget(scan)) {
      DiagnosticLog.log(
          "probe tx={} ordering={} limit={} usable={} records={}",
          transactionId,
          scan.getOrderings(),
          scan.getLimit(),
          isProbeUsable(scan, records),
          DiagnosticLog.describe(records));
    }
    if (isProbeUsable(scan, records)) {
      return new ProbedRecordsScanner(records);
    }
    return scanFromStorage(scan, metadata, transactionId, false);
  }

  /**
   * Reads the records of a probe up to its limit and closes the scanner of the probe, also when
   * this throws.
   *
   * @param probeScanner the storage scanner of the probe
   * @param limit the limit of the probe
   * @param transactionId the transaction ID
   * @return the records of the probe
   * @throws CrudException if reading the probe fails
   */
  private List<Result> readProbe(Scanner probeScanner, int limit, String transactionId)
      throws CrudException {
    List<Result> records = new ArrayList<>();
    try {
      while (records.size() < limit) {
        Optional<Result> record = probeScanner.one();
        if (!record.isPresent()) {
          break;
        }
        records.add(record.get());
      }
    } catch (ExecutionException e) {
      throw new CrudException(
          CoreError.CONSENSUS_COMMIT_SCANNING_RECORDS_FROM_STORAGE_FAILED.buildMessage(
              e.getMessage()),
          e,
          transactionId);
    } finally {
      try {
        probeScanner.close();
      } catch (IOException e) {
        logger.warn("Failed to close the scanner. Transaction ID: {}", transactionId, e);
      }
    }
    return records;
  }

  /**
   * Returns whether the records of a probe stand for the records that the scan reads without the
   * limit. They do when the probe read every record in the range, or when {@link #recoverAndFilter}
   * excludes none of them: it returns a committed record that matches the conjunctions as it is.
   * The records are checked as read, without processing them, so a record is processed only once,
   * and only if it is used.
   *
   * @param scan the scan
   * @param records the records of the probe
   * @return whether the records of the probe are usable
   */
  private static boolean isProbeUsable(Scan scan, List<Result> records) {
    if (records.size() < scan.getLimit()) {
      return true;
    }
    for (Result record : records) {
      if (!new TransactionResult(record).isCommitted()) {
        return false;
      }
      if (!ConsensusCommitUtils.matchesConjunctions(record.getColumns(), scan)) {
        return false;
      }
    }
    return true;
  }

  /**
   * Opens a scanner over every record of the given storage scan, for a read that processes every
   * record that the scan returns: the scan of a Get with index and the before-index scan. These
   * scans usually return at most one record, so the scan is read with the scan fetch size as its
   * limit first, which the storage reads in one round trip. The records of that read are used only
   * when they are fewer than the limit, that is, when they are every record of the scan. Otherwise,
   * they are discarded without being processed, and the scan is read again without the limit.
   *
   * @param storageScan the scan to pass to the storage, without a limit
   * @param transactionId the transaction ID
   * @return the scanner to read every record of the scan through
   * @throws CrudException if reading the scan fails
   */
  private Scanner scanEveryRecordFromStorage(Scan storageScan, String transactionId)
      throws CrudException {
    if (scanFetchSize <= 0) {
      // A scan fetch size below 1 gives no limit to read the scan with
      return openStorageScanner(storageScan, transactionId);
    }

    Scan probe = Scan.newBuilder(storageScan).limit(scanFetchSize).build();
    List<Result> records =
        readProbe(openStorageScanner(probe, transactionId), scanFetchSize, transactionId);
    if (records.size() < scanFetchSize) {
      return new ProbedRecordsScanner(records);
    }
    return openStorageScanner(storageScan, transactionId);
  }

  private TransactionTableMetadata getTransactionTableMetadata(
      Operation operation, String transactionId) throws CrudException {
    assert operation.forFullTableName().isPresent();

    try {
      return ConsensusCommitUtils.getTransactionTableMetadata(tableMetadataManager, operation);
    } catch (ExecutionException e) {
      throw new CrudException(
          CoreError.GETTING_TABLE_METADATA_FAILED.buildMessage(operation.forFullTableName().get()),
          e,
          transactionId);
    }
  }

  /**
   * Returns whether the given selection requires a before-image index check.
   *
   * <p>For index-based selections (Get with index, Scan with index), this returns true when the
   * index column has a corresponding before-image secondary index. For ScanAll, this returns true
   * when any conjunction condition is on a column that has both a secondary index and a
   * corresponding before-image secondary index.
   *
   * <p>If the before-image index does not exist (e.g., for tables created before the before-image
   * index check feature was introduced), the check is skipped. In SNAPSHOT and READ_COMMITTED
   * isolation, this means index-based reads may return eventually consistent results, which is a
   * known limitation (a warning is logged at startup via {@code warnIfBeforeIndexesAreMissing}). In
   * SERIALIZABLE isolation, this case does not occur because {@link
   * ConsensusCommitOperationChecker} rejects index-based operations on tables without before-image
   * indexes.
   *
   * @param selection the selection operation
   * @param metadata the transaction table metadata
   * @return true if before-image index check is required
   */
  @VisibleForTesting
  boolean requiresBeforeIndexCheck(Selection selection, TransactionTableMetadata metadata) {
    if (isIndexEventuallyConsistentReadEnabled) {
      return false;
    }

    if (selection instanceof ScanAll) {
      for (Selection.Conjunction conjunction : selection.getConjunctions()) {
        for (ConditionalExpression condition : conjunction.getConditions()) {
          String columnName = condition.getColumn().getName();
          if (metadata.getTableMetadata().getSecondaryIndexNames().contains(columnName)
              && metadata.hasBeforeImageSecondaryIndex(columnName)) {
            return true;
          }
        }
      }
      return false;
    }

    if (ScalarDbUtils.isSecondaryIndexSpecified(selection, metadata.getTableMetadata())) {
      String indexColumnName = selection.getPartitionKey().getColumns().get(0).getName();
      return metadata.hasBeforeImageSecondaryIndex(indexColumnName);
    }

    return false;
  }

  /**
   * Checks if the result's index column value matches the queried index key value. This is needed
   * because after lazy recovery (e.g., rollback), the index column value may revert to its original
   * value, which might not match the queried index key.
   *
   * @param selection the index-based selection operation
   * @param result the result to check
   * @return true if the result's index column matches the queried index key
   */
  private boolean resultMatchesIndexKey(Selection selection, TransactionResult result) {
    assert selection.getPartitionKey().getColumns().size() == 1;
    Column<?> indexColumn = selection.getPartitionKey().getColumns().get(0);
    Column<?> resultColumn = result.getColumns().get(indexColumn.getName());
    return resultColumn != null && resultColumn.equals(indexColumn);
  }

  /**
   * Checks if there are PREPARED/DELETED records that match the before-image index conditions of
   * the given selection, and if so, executes recovery on them.
   *
   * <p>This method scans using the before-image index to find uncommitted records whose committed
   * values match the original query. If such records are found, recovery is executed.
   *
   * <p>A retry is only needed when a record is rolled back, because rolling back restores the
   * before-image values, which means the record will now match the original query's index
   * conditions and should be included in the results. In contrast, when a record is rolled forward,
   * the current (after-image) values are committed as-is, so the original query's results are
   * unaffected.
   *
   * <p>Note: This method passes the before-index scan to the storage as it is, through {@link
   * #scanEveryRecordFromStorage} instead of {@code scanFromStorage()}, because the before-index
   * scan is already prepared with the correct consistency and conditions. Passing it through {@code
   * prepareScanForStorage()} would incorrectly double-convert the before-image column conditions.
   * Every record of the scan is processed, and the result does not depend on the order of the
   * records, so it is read this way also in a serializable transaction.
   *
   * @param selection the original selection operation
   * @param context the transaction context
   * @param metadata the transaction table metadata
   * @return true if any records were rolled back, indicating a retry is needed
   * @throws CrudException if scanning or recovery fails
   */
  @VisibleForTesting
  boolean checkAndRecoverBeforeIndexRecords(
      Selection selection, TransactionContext context, TransactionTableMetadata metadata)
      throws CrudException {
    Scan beforeIndexScan;
    if (selection instanceof ScanAll) {
      beforeIndexScan =
          ConsensusCommitUtils.createBeforeIndexScanAll(
              (ScanAll) selection, metadata.getTableMetadata());
    } else {
      beforeIndexScan = ConsensusCommitUtils.createBeforeIndexScan(selection);
    }

    boolean needsRetry = false;
    List<RecoveryExecutor.Result> rolledBackRecoveryResults = new ArrayList<>();

    try (Scanner scanner = scanEveryRecordFromStorage(beforeIndexScan, context.transactionId)) {
      for (Result r : scanner) {
        TransactionResult result = new TransactionResult(r);
        if (!result.isCommitted()) {
          Snapshot.Key key = new Snapshot.Key(beforeIndexScan, r, metadata.getTableMetadata());
          // This intentionally bypasses executeRecovery(): it always uses
          // RETURN_LATEST_RESULT_AND_RECOVER regardless of isolation level (recovery must actually
          // execute; otherwise the PREPARED/DELETED record remains in storage and retrying would be
          // useless) and registers only rolled-forward futures below, treating rolled-back records
          // as a retry signal instead.
          RecoveryExecutor.Result recoveryResult =
              recoveryExecutor.execute(
                  key,
                  beforeIndexScan,
                  result,
                  context.transactionId,
                  RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER);
          if (recoveryResult.rolledBack) {
            rolledBackRecoveryResults.add(recoveryResult);
            needsRetry = true;
          } else {
            // For rolled-forward records, track the recovery asynchronously
            context.recoveryResults.add(recoveryResult);
          }
        }
      }
    } catch (RuntimeException e) {
      if (e.getCause() instanceof ExecutionException) {
        ExecutionException cause = (ExecutionException) e.getCause();
        throw new CrudException(
            CoreError.CONSENSUS_COMMIT_SCANNING_RECORDS_FROM_STORAGE_FAILED.buildMessage(
                cause.getMessage()),
            cause,
            context.transactionId);
      }
      throw e;
    } catch (IOException e) {
      logger.warn("Failed to close the scanner. Transaction ID: {}", context.transactionId, e);
    }

    // Wait for all rolled-back recoveries to complete before retrying
    for (RecoveryExecutor.Result rolledBackResult : rolledBackRecoveryResults) {
      waitForRecoveryCompletion(rolledBackResult, context.transactionId);
    }

    return needsRetry;
  }

  @NotThreadSafe
  private class ConsensusCommitStorageScanner extends AbstractTransactionCrudOperableScanner
      implements ConsensusCommitScanner {

    private final Scan scan;
    private final TransactionContext context;
    private final TableMetadata metadata;
    private final TransactionTableMetadata txMetadata;

    // The storage scanner to read the records from. While the probe is pending, it is the scanner
    // of the probe, which the first one() replaces with the one that resolveProbe() returns
    private Scanner scanner;

    private boolean probePending;

    @Nullable private final LinkedHashMap<Snapshot.Key, TransactionResult> results;

    // The keys this scanner produced while they were still absent from the write set and the
    // delete set. Writes to them happened after the caller saw the record, so they are exempt from
    // the overlap check at close time.
    @Nullable private final Set<Snapshot.Key> exemptKeys;

    private final AtomicInteger scanCount = new AtomicInteger();
    private final AtomicBoolean fullyScanned = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();

    public ConsensusCommitStorageScanner(
        Scan scan, TransactionContext context, TransactionTableMetadata txMetadata)
        throws CrudException {
      this.scan = scan;
      this.context = context;
      this.txMetadata = txMetadata;
      this.metadata = txMetadata.getTableMetadata();

      // The probe opens its storage scanner here, as the read without the limit does, so a failure
      // to open it surfaces at the same point
      probePending = shouldProbe(scan, metadata, context, true);
      scanner = scanFromStorage(scan, metadata, context.transactionId, probePending);

      if (isValidationOrSnapshotReadRequired(context) || isOverlapVerificationRequired(context)) {
        results = new LinkedHashMap<>();
      } else {
        // If neither validation nor snapshot reads are required, we don't need to put the results
        // into the scan set
        results = null;
      }

      // This gate is narrower than the one for `results` above, which also fires for validation and
      // snapshot reads. Read-only and one-operation transactions never verify overlap, so they
      // track nothing here.
      exemptKeys = isOverlapVerificationRequired(context) ? new HashSet<>() : null;
    }

    @Override
    public Optional<Result> one() throws CrudException {
      if (fullyScanned.get()) {
        return Optional.empty();
      }

      if (probePending) {
        probePending = false;
        try {
          scanner = resolveProbe(scanner, scan, metadata, context.transactionId);
        } catch (CrudException e) {
          // resolveProbe() has closed the scanner of the probe, and no other scanner is open
          closed.set(true);
          throw e;
        }
      }

      try {
        while (true) {
          Optional<Result> r = scanner.one();

          if (!r.isPresent()) {
            fullyScanned.set(true);
            return Optional.empty();
          }

          Snapshot.Key key = new Snapshot.Key(scan, r.get(), metadata);
          TransactionResult result = new TransactionResult(r.get());

          Optional<TransactionResult> processedScanResult =
              recoverAndFilter(key, scan, result, context, metadata).result;
          if (!processedScanResult.isPresent()) {
            continue;
          }

          // Put into the read set right away: unlike scanInternal(), which may discard an attempt,
          // the scanner delivers every row it processes to the caller. The records of a probe that
          // it does not use are discarded before they are processed.
          putIntoReadSetInSnapshot(key, processedScanResult, context);

          // Recorded only for rows that are actually delivered. Rows dropped by the conjunction
          // filter or by lazy recovery above never reach the caller, so exempting them would let a
          // later write to such a key escape the overlap check.
          if (exemptKeys != null && isNotYetWrittenOrDeleted(key, context)) {
            exemptKeys.add(key);
          }

          if (results != null) {
            results.put(key, processedScanResult.get());
          }
          scanCount.incrementAndGet();

          if (scan.getLimit() > 0 && scanCount.get() >= scan.getLimit()) {
            // If the scan has a limit, we stop scanning when we reach the limit.
            fullyScanned.set(true);
          }

          return Optional.of(
              new FilteredResult(
                  processedScanResult.get(),
                  scan.getProjections(),
                  txMetadata,
                  isIncludeMetadataEnabled));
        }
      } catch (ExecutionException e) {
        closeScanner();
        throw new CrudException(
            CoreError.CONSENSUS_COMMIT_SCANNING_RECORDS_FROM_STORAGE_FAILED.buildMessage(
                e.getMessage()),
            e,
            context.transactionId);
      } catch (CrudException e) {
        closeScanner();
        throw e;
      }
    }

    @Override
    public List<Result> all() throws CrudException {
      List<Result> results = new ArrayList<>();

      while (true) {
        Optional<Result> result = one();
        if (!result.isPresent()) {
          break;
        }
        results.add(result.get());
      }

      return results;
    }

    @Override
    public void close() throws CrudException {
      if (closed.get()) {
        return;
      }

      closeScanner();

      // Check if there are PREPARED/DELETED records whose committed (before-image) values match
      // the query. If any were rolled back, the scan results may be incomplete. Unlike read() and
      // scanInternal(), the scanner cannot retry internally, so throw CrudConflictException to
      // prompt a transaction-level retry.
      if (requiresBeforeIndexCheck(scan, txMetadata)
          && checkAndRecoverBeforeIndexRecords(scan, context, txMetadata)) {
        throw new CrudConflictException(
            CoreError.CONSENSUS_COMMIT_BEFORE_INDEX_RECOVERY_NEEDED_IN_SCANNER.buildMessage(
                context.transactionId),
            context.transactionId);
      }

      if (fullyScanned.get()) {
        // If the scanner is fully scanned, we can treat it as a normal scan, and put the results
        // into the scan set
        putIntoScanSetInSnapshot(scan, results, context);
      } else {
        // If the scanner is not fully scanned, put the results into the scanner set
        putIntoScannerSetInSnapshot(scan, results, context);
      }

      verifyNoOverlap(scan, results, exemptKeys, context);
    }

    @Override
    public void discard() {
      if (closed.get()) {
        return;
      }

      try {
        closeScanner();
      } catch (Exception e) {
        logger.warn("Failed to discard the scanner. Transaction ID: {}", context.transactionId, e);
      }
    }

    @Override
    public boolean isClosed() {
      return closed.get();
    }

    private void closeScanner() {
      closed.set(true);
      try {
        scanner.close();
      } catch (IOException e) {
        logger.warn("Failed to close the scanner. Transaction ID: {}", context.transactionId, e);
      }
    }
  }

  @NotThreadSafe
  private class ConsensusCommitSnapshotScanner extends AbstractTransactionCrudOperableScanner
      implements ConsensusCommitScanner {

    private final Scan scan;
    private final TransactionContext context;
    private final TransactionTableMetadata txMetadata;
    private final Iterator<Map.Entry<Snapshot.Key, TransactionResult>> resultsIterator;

    private final LinkedHashMap<Snapshot.Key, TransactionResult> results = new LinkedHashMap<>();

    // See ConsensusCommitStorageScanner#exemptKeys
    @Nullable private final Set<Snapshot.Key> exemptKeys;

    private boolean closed;

    public ConsensusCommitSnapshotScanner(
        Scan scan,
        TransactionContext context,
        TransactionTableMetadata txMetadata,
        LinkedHashMap<Snapshot.Key, TransactionResult> resultsInSnapshot) {
      this.scan = scan;
      this.context = context;
      this.txMetadata = txMetadata;
      resultsIterator = resultsInSnapshot.entrySet().iterator();
      exemptKeys = isOverlapVerificationRequired(context) ? new HashSet<>() : null;
    }

    @Override
    public Optional<Result> one() {
      if (!resultsIterator.hasNext()) {
        return Optional.empty();
      }

      Map.Entry<Snapshot.Key, TransactionResult> entry = resultsIterator.next();

      if (exemptKeys != null && isNotYetWrittenOrDeleted(entry.getKey(), context)) {
        exemptKeys.add(entry.getKey());
      }

      results.put(entry.getKey(), entry.getValue());

      return Optional.of(
          new FilteredResult(
              entry.getValue(), scan.getProjections(), txMetadata, isIncludeMetadataEnabled));
    }

    @Override
    public List<Result> all() {
      List<Result> results = new ArrayList<>();

      while (true) {
        Optional<Result> result = one();
        if (!result.isPresent()) {
          break;
        }
        results.add(result.get());
      }

      return results;
    }

    @Override
    public void close() {
      if (closed) {
        return;
      }

      closed = true;
      verifyNoOverlap(scan, results, exemptKeys, context);
    }

    @Override
    public void discard() {
      closed = true;
    }

    @Override
    public boolean isClosed() {
      return closed;
    }
  }

  /** A scanner over the records that a probe read. */
  @NotThreadSafe
  private static final class ProbedRecordsScanner extends AbstractScanner {
    private final Iterator<Result> records;

    private ProbedRecordsScanner(List<Result> records) {
      this.records = records.iterator();
    }

    @Override
    public Optional<Result> one() {
      return records.hasNext() ? Optional.of(records.next()) : Optional.empty();
    }

    @Override
    public List<Result> all() {
      List<Result> ret = new ArrayList<>();
      records.forEachRemaining(ret::add);
      return ret;
    }

    @Override
    public void close() {}
  }

  private static final class RecoveredResult {
    final Optional<TransactionResult> result;
    final boolean indexKeyFilteredOut;

    RecoveredResult(Optional<TransactionResult> result, boolean indexKeyFilteredOut) {
      this.result = result;
      this.indexKeyFilteredOut = indexKeyFilteredOut;
    }
  }

  private static final class IndexGetResolution {
    final Optional<TransactionResult> result;
    @Nullable final Snapshot.Key key;
    final boolean indexKeyFilteredOut;

    IndexGetResolution(
        Optional<TransactionResult> result,
        @Nullable Snapshot.Key key,
        boolean indexKeyFilteredOut) {
      this.result = result;
      this.key = key;
      this.indexKeyFilteredOut = indexKeyFilteredOut;
    }
  }
}

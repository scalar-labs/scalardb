package com.scalar.db.transaction.consensuscommit;

import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class TransactionContext {

  // The transaction ID
  public final String transactionId;

  // The snapshot of the transaction
  public final Snapshot snapshot;

  // The isolation level of the transaction
  public final Isolation isolation;

  // Whether the transaction is in read-only mode or not.
  public final boolean readOnly;

  // Whether the transaction is in one-operation mode or not. A transaction in this mode executes at
  // most one CRUD operation, so what is needed only between the operations of a transaction, i.e.,
  // snapshot reads and the verification that a scan does not overlap the preceding writes, is
  // skipped.
  public final boolean oneOperation;

  // Whether a group commit slot was reserved for this transaction at begin time. It is true only
  // when the group commit feature is enabled and a slot was actually reserved (see
  // ConsensusCommitManager.begin()). The rollback and commit paths check this flag to decide
  // whether the reserved slot must be released.
  public final boolean groupCommitSlotReserved;

  // A list of scanners opened in the transaction
  public final List<ConsensusCommitScanner> scanners = new ArrayList<>();

  // The recovery tasks this transaction has started. The ones started while reading a record are
  // awaited before the transaction writes its records when it writes or deletes that record, or
  // when its reads may be validated, i.e., in SERIALIZABLE (see
  // CrudHandler#waitForRecoveryCompletionIfNecessary). The ones started for the records blocking
  // the writes of the transaction, once it has failed to commit or is rolled back, are not
  // awaited: they are there for the next attempt. Tests use them to wait for a recovery.
  public final List<RecoveryExecutor.Result> recoveryResults = new CopyOnWriteArrayList<>();

  public TransactionContext(
      String transactionId,
      Snapshot snapshot,
      Isolation isolation,
      boolean readOnly,
      boolean oneOperation,
      boolean groupCommitSlotReserved) {
    this.transactionId = transactionId;
    this.snapshot = snapshot;
    this.isolation = isolation;
    this.readOnly = readOnly;
    this.oneOperation = oneOperation;
    this.groupCommitSlotReserved = groupCommitSlotReserved;
  }

  @VisibleForTesting
  TransactionContext(
      String transactionId,
      Snapshot snapshot,
      Isolation isolation,
      boolean readOnly,
      boolean oneOperation) {
    this(transactionId, snapshot, isolation, readOnly, oneOperation, false);
  }

  public boolean isSnapshotReadRequired() {
    return isolation != Isolation.READ_COMMITTED;
  }

  public boolean isValidationPossiblyRequired() {
    return isolation == Isolation.SERIALIZABLE;
  }

  public boolean isValidationRequired() {
    // Only SERIALIZABLE isolation level requires validation
    if (isolation != Isolation.SERIALIZABLE) {
      return false;
    }

    // If the scan set is not empty, we need to perform validation
    if (!snapshot.isScanSetEmpty()) {
      return true;
    }

    // If the scanner set is not empty, we need to perform validation
    if (!snapshot.isScannerSetEmpty()) {
      return true;
    }

    // If all the records in the get set are included in the write set or delete set, no validation
    // is required
    return snapshot.getGetSet().stream()
        .anyMatch(
            getSetEntry -> {
              Snapshot.Key key = new Snapshot.Key(getSetEntry.getKey());
              return !snapshot.containsKeyInWriteSet(key) && !snapshot.containsKeyInDeleteSet(key);
            });
  }

  public boolean isCommitRequired() {
    // commitRecords is required iff this transaction has writes or deletes to commit. In the
    // TwoPhaseCommit protocol this is the single source the participant uses both to drive the
    // Coordinator's commit-step skip (via PreparationResult#isCommitRequired) and to decide the
    // validate-step self-release, so those two stay in lockstep.
    return snapshot.hasWritesOrDeletes();
  }

  public boolean areAllScannersClosed() {
    return scanners.stream().allMatch(ConsensusCommitScanner::isClosed);
  }

  /**
   * Discards the scanners that are still open without checking or recording their results. Must
   * only be called when the transaction will not be committed or prepared afterwards. See {@link
   * ConsensusCommitScanner#discard()}.
   */
  public void closeScanners() {
    for (ConsensusCommitScanner scanner : scanners) {
      if (!scanner.isClosed()) {
        scanner.discard();
      }
    }
  }
}

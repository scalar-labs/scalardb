package com.scalar.db.api;

import com.scalar.db.exception.transaction.CommitConflictException;
import com.scalar.db.exception.transaction.CommitException;
import com.scalar.db.exception.transaction.PreparationException;
import com.scalar.db.exception.transaction.RollbackException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.exception.transaction.UnknownTransactionStatusException;
import com.scalar.db.exception.transaction.ValidationException;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * The coordinator role of the internal two-phase commit primitives that drive a transaction
 * spanning multiple participants; {@link TwoPhaseCommitParticipant} is the other role.
 *
 * <p>This is an internal interface for components that orchestrate two-phase commit across multiple
 * participants. It is not part of the application-facing transaction API: application code should
 * drive transactions through that API and leave this role to the components that orchestrate the
 * protocol on its behalf. Breaking changes can and will be introduced; users should not depend on
 * it. The primitives are designed with the Consensus Commit protocol in mind.
 *
 * <p>The two roles together make up a multi-participant transaction:
 *
 * <ul>
 *   <li>This {@link TwoPhaseCommitCoordinator} drives the protocol. It owns the per-transaction
 *       state (the enlisted participants, the canonical transaction ID, and any coordinator-side
 *       resources) and orchestrates the prepare/validate/commit/rollback steps across participants.
 *       Writing the durable state record on the Coordinator table is an internal detail of this
 *       role, not a separate method on this interface.
 *   <li>{@link TwoPhaseCommitParticipant} performs CRUD operations against the data stores it owns
 *       and the record-level steps (prepare/validate/commit/rollback) on those records. A single
 *       participant may front one or multiple data stores (for example, with multi-storage).
 * </ul>
 *
 * <p>The primitives are identifier-based: every operation takes the transaction ID as an argument
 * rather than relying on implicit per-connection or per-session state, so callers may distribute
 * work across processes or resume after a restart. The implementations are not stateless, though —
 * both roles hold per-transaction state keyed by the transaction ID.
 *
 * <p>One-phase commit (skipping the PREPARE phase) is intentionally out of scope; it applies only
 * to transactions confined to a single participant.
 *
 * <p>A typical flow driven by the Coordinator implementation is:
 *
 * <pre>
 *   String tx = coordinator.begin(null, readOnly, attrs);
 *   coordinator.enlist(tx, participant1);
 *   coordinator.enlist(tx, participant2);
 *   // ... application CRUD against each participant via its CRUD methods ...
 *   coordinator.commit(tx);
 *   // or coordinator.rollback(tx);
 * </pre>
 *
 * <p>Every transaction begun with {@link #begin} must be terminated with either {@link #commit} or
 * {@link #rollback}. This holds on every path out of the flow above, including a failed {@link
 * #enlist}: the failure does not terminate the transaction — the Coordinator's context and any
 * already-enlisted participants stay alive — so a caller that gives up must still roll it back. An
 * unterminated transaction leaves the Coordinator's per-transaction state in place until the
 * implementation's own reaping reclaims it, if it has any.
 *
 * <p>Lazy recovery on the participant side accesses the Coordinator table directly, not through
 * these primitives.
 *
 * <p><b>Concurrency.</b> Implementations must serialize per-transaction work: for one transaction
 * ID the methods here must be mutually exclusive, so concurrent calls cannot corrupt that
 * transaction's state. This explicitly covers {@link #releaseTransactionContext}, which a
 * context-reaper drives from its own thread and may therefore invoke concurrently with any other
 * method for the same transaction ID. Calls for different transaction IDs may proceed concurrently.
 * Decorators that add a background reaper rely on this contract for their own thread-safety.
 */
public interface TwoPhaseCommitCoordinator extends AutoCloseable {

  /**
   * Begins a new transaction.
   *
   * <p>Allocates per-transaction state and returns the canonical transaction ID. The returned ID
   * may incorporate implementation-specific structure, so it is not necessarily equal to {@code
   * transactionId}; all subsequent calls for this transaction must use the returned ID.
   *
   * <p>If {@code transactionId} is non-null, the implementation derives the canonical transaction
   * ID from it. The caller is responsible for ensuring the ID is unique. If it is {@code null}, the
   * implementation generates one.
   *
   * <p>If {@code readOnly} is {@code true}, the implementation may optimize for a transaction that
   * will not write.
   *
   * <p>The transaction begins with no participants; enlist them afterward via {@link #enlist}.
   *
   * @param transactionId the caller-supplied transaction ID, or {@code null} to have the
   *     implementation generate one
   * @param readOnly whether the transaction is known to be read-only
   * @param attributes implementation-specific transaction attributes (may be empty)
   * @return the canonical transaction ID to use for all subsequent operations
   * @throws TransactionNotFoundException if the transaction fails to begin due to transient faults.
   *     You can retry the transaction from the beginning
   * @throws TransactionException if the transaction fails to begin due to transient or nontransient
   *     faults. You can try retrying the transaction, but you may not be able to begin the
   *     transaction due to nontransient faults
   */
  String begin(@Nullable String transactionId, boolean readOnly, Map<String, String> attributes)
      throws TransactionNotFoundException, TransactionException;

  /**
   * Enlists a participant in the transaction.
   *
   * <p>Use this to enlist each participant in the transaction after {@link #begin}.
   *
   * <p>The Coordinator adds the participant to its per-transaction state and internally invokes
   * {@link TwoPhaseCommitParticipant#join} on it—forwarding the {@code readOnly} flag and {@code
   * attributes} supplied to {@link #begin}—so that the participant establishes a local context for
   * the transaction. The {@link TwoPhaseCommitParticipant#join} method is not intended to be
   * invoked directly by callers.
   *
   * <p>Enlisting is idempotent per participant ID: if a participant with the same {@link
   * TwoPhaseCommitParticipant#getId()} is already enlisted in the transaction, this call is a no-op
   * (its {@link TwoPhaseCommitParticipant#join} is not invoked again).
   *
   * @param transactionId the canonical transaction ID returned by {@link #begin}
   * @param participant the participant to enlist
   * @throws TransactionNotFoundException if enlisting the participant fails due to transient
   *     faults. You can retry the transaction from the beginning
   * @throws TransactionException if enlisting the participant fails due to transient or
   *     nontransient faults
   */
  void enlist(String transactionId, TwoPhaseCommitParticipant participant)
      throws TransactionNotFoundException, TransactionException;

  /**
   * Drives the commit protocol across the enlisted participants.
   *
   * <p>The flow runs a prepare phase ({@link TwoPhaseCommitParticipant#prepareRecords}), a
   * validation phase ({@link TwoPhaseCommitParticipant#validateRecords}), then—once the outcome is
   * durably decided—{@link TwoPhaseCommitParticipant#commitRecords}. It is always two-phase; this
   * interface provides no one-phase commit fast path. An implementation may omit work that is
   * unnecessary for a given transaction (for example, for a read-only or write-less transaction it
   * may skip steps that would have nothing to do).
   *
   * <p>An implementation may drive a step on the enlisted participants in parallel, and may drive
   * {@link TwoPhaseCommitParticipant#commitRecords} asynchronously, in which case this method
   * returns once the outcome is durably decided, without waiting for the records to be committed.
   * The records that are not committed yet are committed by lazy recovery when they are read.
   *
   * <p>A commit ends the transaction whatever its outcome, including when this throws an exception,
   * so the caller does not roll it back afterwards.
   *
   * <p>The prepare and validate phases are internal to this method, so their failures are not
   * surfaced as {@link PreparationException} or {@link ValidationException}. On such a failure the
   * Coordinator drives the rollback internally—rolling back the PREPARED records on every enlisted
   * participant, not only the one whose prepare or validate failed—and then reports the outcome as
   * a commit-level exception: a conflict (a retriable failure) as {@link CommitConflictException},
   * any other failure as {@link CommitException}. An implementation may drive that rollback
   * asynchronously, in which case the exception is thrown without waiting for the records to be
   * rolled back, and the records that are not rolled back yet are rolled back by lazy recovery when
   * they are read. If the outcome cannot be durably recorded, {@link
   * UnknownTransactionStatusException} is propagated instead. If a participant no longer knows the
   * transaction while preparing or validating (its local context is gone, e.g. it expired), the
   * Coordinator performs the same internal rollback and then propagates that {@link
   * TransactionNotFoundException} as-is. Likewise, if a participant rejects the preparation with an
   * unchecked exception (e.g., an {@link IllegalStateException} because the transaction can only be
   * rolled back), the Coordinator performs the same internal rollback and then propagates that
   * exception as-is.
   *
   * <p>The Coordinator generates the prepared and committed timestamps internally.
   *
   * @param transactionId the canonical transaction ID returned by {@link #begin}
   * @throws CommitConflictException if the commit fails due to transient faults (e.g., a conflict
   *     error, including one detected while preparing or validating). You can retry the transaction
   *     from the beginning
   * @throws CommitException if the commit fails due to transient or nontransient faults (including
   *     a non-conflict failure detected while preparing or validating)
   * @throws UnknownTransactionStatusException if the final commit status cannot be determined. The
   *     outcome is indeterminate—the transaction may or may not have been committed. Do not blindly
   *     retry or roll back; determine the outcome (for example, by checking the coordinator state,
   *     which lazy recovery also relies on) before deciding how to proceed
   * @throws TransactionNotFoundException if no transaction with this ID is known to this
   *     Coordinator (never begun, or already finished by a prior commit/rollback), or if an
   *     enlisted participant no longer knows the transaction while preparing or validating (its
   *     local context is gone, e.g. it expired). You can retry the transaction from the beginning
   */
  void commit(String transactionId)
      throws CommitConflictException, CommitException, UnknownTransactionStatusException,
          TransactionNotFoundException;

  /**
   * Drives the rollback protocol across the enlisted participants.
   *
   * <p>Drives only the work needed to undo whatever may have been prepared, via {@link
   * TwoPhaseCommitParticipant#rollbackRecords} on each enlisted participant. An implementation may
   * drive it on the participants in parallel, and asynchronously, in which case this method returns
   * without waiting for it.
   *
   * <p>Unlike {@link #commit}, an unknown transaction ID (never begun, or already finished) is a
   * no-op rather than an error: no participants are contacted, and rolling back a transaction the
   * Coordinator does not know about leaves nothing to undo. Any participant context still alive for
   * such a transaction is reclaimed by the participant's own timeout.
   *
   * @param transactionId the canonical transaction ID returned by {@link #begin}
   * @throws RollbackException if the rollback fails due to transient or nontransient faults. Not
   *     thrown for an unknown transaction ID
   */
  void rollback(String transactionId) throws RollbackException;

  /**
   * Releases the Coordinator's in-memory state for the transaction without touching storage.
   *
   * <p>This is a reap-only terminal used to reclaim an in-memory context that did not reach a
   * normal {@link #commit} / {@link #rollback} — for example, an abandoned transaction, or one
   * reaped on idle by a decorator. It discards only this Coordinator's per-transaction state; it
   * does <strong>not</strong> drive the participants and does <strong>not</strong> write any
   * Coordinator state row or mutate records. The transaction's durable outcome is left to lazy
   * recovery, which relies on the Coordinator state row if one was already written (its absence is
   * resolved as an abort).
   *
   * <p>An unknown transaction ID (never begun, or already finished) is a no-op. A decorator may
   * treat this as a terminal step, releasing any per-transaction resources it holds.
   *
   * <p>Not part of the normal caller lifecycle, which is {@link #begin} then {@link #commit} or
   * {@link #rollback}. This terminal is driven in-process by whoever owns this Coordinator's
   * per-transaction state — typically a context reaper co-located with it — and is not invoked
   * across a transport boundary.
   *
   * <p>Implementations must therefore make it a pure in-memory discard that does not fail; that is
   * why it declares no checked exception. An implementation fronting a remote Coordinator should
   * reclaim the remote side's state with that side's own expiration-based reaping rather than
   * turning this call into a wire operation. This is the one asymmetry with {@link
   * TwoPhaseCommitParticipant#releaseTransactionContext}, which the Coordinator drives on
   * participants that may be remote and which may therefore fail or answer on its not-found
   * channel.
   *
   * @param transactionId the canonical transaction ID returned by {@link #begin}
   */
  void releaseTransactionContext(String transactionId);

  /**
   * Closes the Coordinator and releases any resources it holds.
   *
   * <p>Does not commit or roll back transactions that are still in flight; their in-memory state is
   * discarded and any durable outcome is left to lazy recovery. The steps that an implementation
   * drives asynchronously for a transaction whose {@link #commit} or {@link #rollback} has already
   * returned are completed before this returns. Since those steps drive the participants, close the
   * Coordinator before the participants it drives.
   */
  @Override
  void close();
}

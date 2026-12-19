package com.scalar.db.transaction.consensuscommit;

import com.scalar.db.api.Put;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/** A utility class to manipulate the operation attributes for Consensus Commit. */
public final class ConsensusCommitOperationAttributes {

  private static final String OPERATION_ATTRIBUTE_PREFIX = "cc-";

  /**
   * The operation attribute key for whether implicit pre-read is enabled.
   *
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details with no external need to set or
   *     introspect them.
   */
  @Deprecated
  public static final String IMPLICIT_PRE_READ_ENABLED =
      OPERATION_ATTRIBUTE_PREFIX + "implicit-pre-read-enabled";

  /**
   * The operation attribute key for whether insert mode is enabled.
   *
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details with no external need to set or
   *     introspect them.
   */
  @Deprecated
  public static final String INSERT_MODE_ENABLED =
      OPERATION_ATTRIBUTE_PREFIX + "insert-mode-enabled";

  /** The operation attribute key for the transaction isolation level. */
  public static final String TRANSACTION_ISOLATION =
      OPERATION_ATTRIBUTE_PREFIX + "transaction-isolation";

  /**
   * The transaction attribute key for whether one-operation mode is enabled.
   *
   * <p>A transaction begun with this attribute set to {@code true} accepts only one operation. A
   * second operation, or an operation that takes a list of two or more elements, is rejected with
   * an {@link IllegalStateException}, and the transaction fails as a whole. Since the transaction
   * executes only one operation, it skips what is needed only between the operations of a
   * transaction, such as the snapshot reads. Its main use is to reduce the memory used by a single
   * large read in a read-only transaction in SNAPSHOT isolation, and it has little effect on
   * writes.
   *
   * <p>The attribute takes effect only when it is given to {@code begin()} or {@code
   * beginReadOnly()} of the transaction manager. It is ignored when it is set on an operation,
   * including an operation executed directly through the transaction manager, and it has no effect
   * on a participant of a two-phase commit transaction.
   */
  public static final String ONE_OPERATION_MODE_ENABLED =
      OPERATION_ATTRIBUTE_PREFIX + "one-operation-mode-enabled";

  private ConsensusCommitOperationAttributes() {}

  /**
   * Returns a new {@link Put} that has implicit pre-read enabled.
   *
   * @param put the original {@code Put} operation
   * @return a new {@code Put} with implicit pre-read enabled
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details; use the insert, upsert, or update
   *     operations instead.
   */
  @Deprecated
  public static Put enableImplicitPreRead(Put put) {
    return Put.newBuilder(put).attribute(IMPLICIT_PRE_READ_ENABLED, "true").build();
  }

  /**
   * Enables implicit pre-read in the operation attributes.
   *
   * @param attributes the operation attributes
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details; use the insert, upsert, or update
   *     operations instead.
   */
  @Deprecated
  public static void enableImplicitPreRead(Map<String, String> attributes) {
    attributes.put(IMPLICIT_PRE_READ_ENABLED, "true");
  }

  /**
   * Returns a new {@link Put} that has implicit pre-read disabled.
   *
   * @param put the original {@code Put} operation
   * @return a new {@code Put} with implicit pre-read disabled
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details; use the insert, upsert, or update
   *     operations instead.
   */
  @Deprecated
  public static Put disableImplicitPreRead(Put put) {
    return Put.newBuilder(put).clearAttribute(IMPLICIT_PRE_READ_ENABLED).build();
  }

  /**
   * Disables implicit pre-read in the operation attributes.
   *
   * @param attributes the operation attributes
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details; use the insert, upsert, or update
   *     operations instead.
   */
  @Deprecated
  public static void disableImplicitPreRead(Map<String, String> attributes) {
    attributes.remove(IMPLICIT_PRE_READ_ENABLED);
  }

  /**
   * Returns a new {@link Put} that has insert mode enabled.
   *
   * @param put the original {@code Put} operation
   * @return a new {@code Put} with insert mode enabled
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details; use the insert, upsert, or update
   *     operations instead.
   */
  @Deprecated
  public static Put enableInsertMode(Put put) {
    return Put.newBuilder(put).attribute(INSERT_MODE_ENABLED, "true").build();
  }

  /**
   * Enables insert mode in the operation attributes.
   *
   * @param attributes the operation attributes
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details; use the insert, upsert, or update
   *     operations instead.
   */
  @Deprecated
  public static void enableInsertMode(Map<String, String> attributes) {
    attributes.put(INSERT_MODE_ENABLED, "true");
  }

  /**
   * Returns a new {@link Put} that has insert mode disabled.
   *
   * @param put the original {@code Put} operation
   * @return a new {@code Put} with insert mode disabled
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details; use the insert, upsert, or update
   *     operations instead.
   */
  @Deprecated
  public static Put disableInsertMode(Put put) {
    return Put.newBuilder(put).clearAttribute(INSERT_MODE_ENABLED).build();
  }

  /**
   * Disables insert mode in the operation attributes.
   *
   * @param attributes the operation attributes
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details; use the insert, upsert, or update
   *     operations instead.
   */
  @Deprecated
  public static void disableInsertMode(Map<String, String> attributes) {
    attributes.remove(INSERT_MODE_ENABLED);
  }

  /**
   * Returns whether implicit pre-read is enabled for the specified {@link Put} operation.
   *
   * @param put the {@code Put} operation
   * @return {@code true} if implicit pre-read is enabled, {@code false} otherwise
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details with no external need to set or
   *     introspect them.
   */
  @Deprecated
  public static boolean isImplicitPreReadEnabled(Put put) {
    Optional<String> attribute = put.getAttribute(IMPLICIT_PRE_READ_ENABLED);
    return attribute.isPresent() && "true".equalsIgnoreCase(attribute.get());
  }

  /**
   * Returns whether insert mode is enabled for the specified {@link Put} operation.
   *
   * @param put the {@code Put} operation
   * @return {@code true} if insert mode is enabled, {@code false} otherwise
   * @deprecated As of release 3.19.0. Will be removed in release 4.0.0. Implicit pre-read and
   *     insert mode are Consensus Commit internal details with no external need to set or
   *     introspect them.
   */
  @Deprecated
  public static boolean isInsertModeEnabled(Put put) {
    Optional<String> attribute = put.getAttribute(INSERT_MODE_ENABLED);
    return attribute.isPresent() && "true".equalsIgnoreCase(attribute.get());
  }

  /**
   * Sets the specified transaction isolation level in the operation attributes.
   *
   * @param attributes the operation attributes
   * @param isolation the transaction isolation level
   */
  public static void setTransactionIsolation(Map<String, String> attributes, Isolation isolation) {
    attributes.put(TRANSACTION_ISOLATION, isolation.name());
  }

  /**
   * Clears the transaction isolation level from the operation attributes.
   *
   * @param attributes the operation attributes
   */
  public static void clearTransactionIsolation(Map<String, String> attributes) {
    attributes.remove(TRANSACTION_ISOLATION);
  }

  /**
   * Returns the transaction isolation level from the operation attributes.
   *
   * @param attributes the operation attributes
   * @return an {@code Optional} containing the transaction isolation level, or an empty {@code
   *     Optional} if not set
   * @throws IllegalArgumentException if the transaction isolation level value in the attributes is
   *     not a valid {@link Isolation}
   */
  public static Optional<Isolation> getTransactionIsolation(Map<String, String> attributes) {
    String value = attributes.get(TRANSACTION_ISOLATION);
    if (value == null) {
      return Optional.empty();
    }
    return Optional.of(Isolation.valueOf(value.toUpperCase(Locale.ROOT)));
  }

  /**
   * Enables one-operation mode in the transaction attributes. See {@link
   * #ONE_OPERATION_MODE_ENABLED} for the mode.
   *
   * @param attributes the transaction attributes
   */
  public static void enableOneOperationMode(Map<String, String> attributes) {
    attributes.put(ONE_OPERATION_MODE_ENABLED, "true");
  }

  /**
   * Disables one-operation mode in the transaction attributes.
   *
   * @param attributes the transaction attributes
   */
  public static void disableOneOperationMode(Map<String, String> attributes) {
    attributes.remove(ONE_OPERATION_MODE_ENABLED);
  }

  /**
   * Returns whether one-operation mode is enabled in the transaction attributes. It is enabled only
   * when the value is {@code true}, ignoring case.
   *
   * @param attributes the transaction attributes
   * @return {@code true} if one-operation mode is enabled, {@code false} otherwise
   */
  public static boolean isOneOperationModeEnabled(Map<String, String> attributes) {
    return "true".equalsIgnoreCase(attributes.get(ONE_OPERATION_MODE_ENABLED));
  }
}

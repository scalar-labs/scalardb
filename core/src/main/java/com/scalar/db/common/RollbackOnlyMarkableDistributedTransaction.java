package com.scalar.db.common;

import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;

/**
 * A {@link DistributedTransaction} that can be marked as rollback-only.
 *
 * <p>It is for an adapter that shares the transaction with others, and that has to prevent them
 * from committing it without ending it for them. This is an internal interface not invoked by
 * application code directly.
 */
public interface RollbackOnlyMarkableDistributedTransaction extends DistributedTransaction {

  /**
   * Marks the transaction as rollback-only. After that, the transaction rejects operations and a
   * commit with {@link IllegalStateException}, and only accepts a rollback.
   *
   * <p>This does nothing if the transaction can already only be rolled back, whether because an
   * operation has failed or because the transaction has already been marked.
   *
   * <p>When this method throws an exception, the transaction may not have been marked.
   *
   * @throws IllegalStateException if the transaction has already been committed or rolled back
   * @throws TransactionNotFoundException if the transaction is not found (e.g., it expired)
   * @throws TransactionException if marking the transaction fails due to transient or nontransient
   *     faults
   */
  void markRollbackOnly() throws TransactionNotFoundException, TransactionException;
}

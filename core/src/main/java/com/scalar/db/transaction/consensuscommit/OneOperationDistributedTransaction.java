package com.scalar.db.transaction.consensuscommit;

import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.Update;
import com.scalar.db.api.Upsert;
import com.scalar.db.common.CoreError;
import com.scalar.db.common.DecoratedDistributedTransaction;
import com.scalar.db.exception.transaction.CrudException;
import java.util.List;
import java.util.Optional;
import javax.annotation.concurrent.NotThreadSafe;

/**
 * A transaction in one-operation mode, which accepts only one operation. The mode skips what is
 * needed only between the operations of a transaction, so a second operation is rejected here
 * before it reaches the transaction, instead of being executed without them.
 */
@NotThreadSafe
class OneOperationDistributedTransaction extends DecoratedDistributedTransaction {

  private boolean operationAccepted;

  OneOperationDistributedTransaction(DistributedTransaction transaction) {
    super(transaction);
  }

  @Override
  public Optional<Result> get(Get get) throws CrudException {
    acceptOperation();
    return super.get(get);
  }

  @Override
  public List<Result> scan(Scan scan) throws CrudException {
    acceptOperation();
    return super.scan(scan);
  }

  @Override
  public Scanner getScanner(Scan scan) throws CrudException {
    acceptOperation();
    return super.getScanner(scan);
  }

  /** @deprecated As of release 3.13.0. Will be removed in release 4.0.0. */
  @Deprecated
  @Override
  public void put(Put put) throws CrudException {
    acceptOperation();
    super.put(put);
  }

  /** @deprecated As of release 3.13.0. Will be removed in release 4.0.0. */
  @Deprecated
  @Override
  public void put(List<Put> puts) throws CrudException {
    acceptOperations(puts);
    super.put(puts);
  }

  @Override
  public void delete(Delete delete) throws CrudException {
    acceptOperation();
    super.delete(delete);
  }

  /** @deprecated As of release 3.13.0. Will be removed in release 4.0.0. */
  @Deprecated
  @Override
  public void delete(List<Delete> deletes) throws CrudException {
    acceptOperations(deletes);
    super.delete(deletes);
  }

  @Override
  public void insert(Insert insert) throws CrudException {
    acceptOperation();
    super.insert(insert);
  }

  @Override
  public void update(Update update) throws CrudException {
    acceptOperation();
    super.update(update);
  }

  @Override
  public void upsert(Upsert upsert) throws CrudException {
    acceptOperation();
    super.upsert(upsert);
  }

  @Override
  public void mutate(List<? extends Mutation> mutations) throws CrudException {
    acceptOperations(mutations);
    super.mutate(mutations);
  }

  @Override
  public List<BatchResult> batch(List<? extends Operation> operations) throws CrudException {
    acceptOperations(operations);
    return super.batch(operations);
  }

  private void acceptOperations(List<?> operations) {
    // An empty list is passed to the transaction, which rejects it
    if (operations.size() > 1) {
      throw new IllegalStateException(
          CoreError.CONSENSUS_COMMIT_MULTIPLE_OPERATIONS_NOT_ALLOWED_IN_ONE_OPERATION_MODE
              .buildMessage(getId()));
    }
    acceptOperation();
  }

  private void acceptOperation() {
    if (operationAccepted) {
      throw new IllegalStateException(
          CoreError.CONSENSUS_COMMIT_MULTIPLE_OPERATIONS_NOT_ALLOWED_IN_ONE_OPERATION_MODE
              .buildMessage(getId()));
    }
    // Recorded before the operation is executed, so an operation that fails is also counted
    operationAccepted = true;
  }
}

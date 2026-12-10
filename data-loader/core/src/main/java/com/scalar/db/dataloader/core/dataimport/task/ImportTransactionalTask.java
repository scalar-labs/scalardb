package com.scalar.db.dataloader.core.dataimport.task;

import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.Result;
import com.scalar.db.dataloader.core.dataimport.dao.ScalarDbDaoException;
import com.scalar.db.io.Column;
import com.scalar.db.io.Key;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * An import task that operates within a {@link DistributedTransaction} context.
 *
 * <p>This class extends {@link ImportTask} and provides transactional semantics for data import
 * operations. It ensures that all data operations (get and put) are executed within the same
 * transaction context, maintaining ACID properties.
 *
 * <p>The task uses a single {@link DistributedTransaction} instance throughout its lifecycle, which
 * is passed during construction. This transaction must be managed (committed or aborted) by the
 * caller.
 *
 * <p>Once a data operation fails in the transaction, the transaction is going to be aborted. The
 * import targets that have not been processed at that point are aborted without executing data
 * operations for them. This applies to all the tasks that use the same transaction.
 */
public class ImportTransactionalTask extends ImportTask {

  private final DistributedTransaction transaction;
  private final AtomicBoolean transactionFailed;

  /**
   * Constructs an {@code ImportTransactionalTask} with the specified parameters and transaction.
   *
   * @param params the import task parameters containing configuration and DAO objects
   * @param transaction the distributed transaction to be used for all data operations. This
   *     transaction should be properly managed (committed/aborted) by the caller
   * @param transactionFailed whether a data operation has failed in the transaction. This must be
   *     shared by all the tasks that use the same transaction
   */
  public ImportTransactionalTask(
      ImportTaskParams params,
      DistributedTransaction transaction,
      AtomicBoolean transactionFailed) {
    super(params);
    this.transaction = transaction;
    this.transactionFailed = transactionFailed;
  }

  @Override
  protected boolean isAborted() {
    return transactionFailed.get();
  }

  /**
   * Retrieves a data record within the active transaction context.
   *
   * <p>This method overrides the base implementation to ensure the get operation is executed within
   * the transaction context provided during construction.
   *
   * @param namespace the namespace of the table to query
   * @param tableName the name of the table to query
   * @param partitionKey the partition key identifying the record's partition
   * @param clusteringKey the clustering key for further record identification within the partition
   * @return an {@link Optional} containing the {@link Result} if the record exists, otherwise an
   *     empty {@link Optional}
   * @throws ScalarDbDaoException if an error occurs during the database operation or if the
   *     transaction encounters any issues
   */
  @Override
  protected Optional<Result> getDataRecord(
      String namespace, String tableName, Key partitionKey, Key clusteringKey)
      throws ScalarDbDaoException {
    try {
      return params.getDao().get(namespace, tableName, partitionKey, clusteringKey, transaction);
    } catch (ScalarDbDaoException e) {
      transactionFailed.set(true);
      throw e;
    }
  }

  /**
   * Saves a record within the active transaction context.
   *
   * <p>This method overrides the base implementation to ensure the put operation is executed within
   * the transaction context provided during construction.
   *
   * @param namespace the namespace of the target table
   * @param tableName the name of the target table
   * @param partitionKey the partition key determining where the record will be stored
   * @param clusteringKey the clustering key for ordering/organizing records within the partition
   * @param columns the list of columns containing the actual data to be saved
   * @throws ScalarDbDaoException if an error occurs during the database operation or if the
   *     transaction encounters any issues
   */
  @Override
  protected void saveRecord(
      String namespace,
      String tableName,
      Key partitionKey,
      Key clusteringKey,
      List<Column<?>> columns)
      throws ScalarDbDaoException {
    try {
      params.getDao().put(namespace, tableName, partitionKey, clusteringKey, columns, transaction);
    } catch (ScalarDbDaoException e) {
      transactionFailed.set(true);
      throw e;
    }
  }
}

package com.scalar.db.api;

import com.scalar.db.common.CoreError;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.storage.NoMutationException;
import com.scalar.db.exception.storage.RetriableExecutionException;
import java.util.List;
import java.util.Optional;

/**
 * A storage abstraction for interacting with distributed storage implementations. The user can
 * execute CRUD operations to the storage by passing {@link Operation} commands such as {@link Get},
 * {@link Scan}, {@link Put} and {@link Delete}, which specify the location of storage entries and
 * optional information.
 *
 * <p>The data model behind this abstraction is a multi-dimensional map based on key-value data
 * model. A logical record (or entry) is composed of partition key, clustering key and a set of
 * columns. The column value is uniquely mapped by a primary key composed of partition key,
 * clustering key and column name as described in the following scheme.
 *
 * <p>(partition key, clustering key, column name) {@code =>} column value
 *
 * <p>The physical data model is a multi-dimensional map distributed to multiple nodes by key-based
 * hash partitioning. Entries are assumed to be hash-partitioned by partition key (even though an
 * underlying implementation supports range partitioning). Records with the same partition key,
 * which we call a partition, are sorted by clustering key. Thus, each entry in the storage can be
 * located with the partition key and the clustering key, which we call it primary key. Both a
 * partition key and a clustering key also comprise a list of values. Having clustering key is
 * optional, so in that case, primary key is composed of only partition key.
 *
 * <h3>Outcome of a failed mutation</h3>
 *
 * When {@link #put(Put)}, {@link #put(List)}, {@link #delete(Delete)}, {@link #delete(List)}, or
 * {@link #mutate(List)} throws an exception, its type tells whether the mutations were applied:
 *
 * <ul>
 *   <li>{@link NoMutationException}: none of the mutations was applied because a condition was not
 *       satisfied.
 *   <li>{@link RetriableExecutionException}: none of the mutations was applied, and the operation
 *       can be retried.
 *   <li>Any other {@link ExecutionException}: the mutations may or may not have been applied.
 * </ul>
 *
 * <h3>Usage Examples</h3>
 *
 * Here is a simple example to demonstrate how to use them. (Exception handling is omitted for
 * readability.)
 *
 * <pre>{@code
 * StorageFactory factory = StorageFactory.create(configFilePath);
 * DistributedStorage storage = factory.getStorage();
 *
 * // Inserts a new entry which has the primary key value 0 to the storage.
 * // Assumes that the namespace name and the table name are NAMESPACE and TABLE respectively, and
 * // the primary key is composed of a integer column named COL_NAME.
 * Put put =
 *     Put.newBuilder()
 *         .namespace(NAMESPACE)
 *         .table(TABLE)
 *         .partitionKey(Key.ofInt(COL_NAME, 0))
 *         ...
 *         .build();
 * storage.put(put);
 *
 * // Retrieves the entry from the storage.
 * Get get =
 *     Get.newBuilder()
 *         .namespace(NAMESPACE)
 *         .table(TABLE)
 *         .partitionKey(Key.ofInt(COL_NAME, 0))
 *         .build();
 * Optional<Result> result = storage.get(get);
 *
 * // Deletes an entry which has the primary key value 1.
 * Delete delete =
 *     Delete.newBuilder()
 *         .namespace(NAMESPACE)
 *         .table(TABLE)
 *         .partitionKey(Key.ofInt(COL_NAME, 0))
 *         .build();
 * storage.delete(delete);
 * }</pre>
 *
 * @author Hiroyuki Yamada
 */
public interface DistributedStorage extends AutoCloseable {
  /**
   * Sets the specified namespace and the table name as default values in the instance.
   *
   * @param namespace default namespace to operate for
   * @param tableName default table name to operate for
   * @deprecated As of release 3.6.0. Will be removed in release 4.0.0
   */
  @Deprecated
  void with(String namespace, String tableName);

  /**
   * Sets the specified namespace as a default value in the instance.
   *
   * @param namespace default namespace to operate for
   * @deprecated As of release 3.6.0. Will be removed in release 4.0.0
   */
  @Deprecated
  void withNamespace(String namespace);

  /**
   * Returns the namespace.
   *
   * @return an {@code Optional} with the namespace
   * @deprecated As of release 3.6.0. Will be removed in release 4.0.0
   */
  @Deprecated
  Optional<String> getNamespace();

  /**
   * Sets the specified table name as a default value in the instance.
   *
   * @param tableName default table name to operate for
   * @deprecated As of release 3.6.0. Will be removed in release 4.0.0
   */
  @Deprecated
  void withTable(String tableName);

  /**
   * Returns the table name.
   *
   * @return an {@code Optional} with the table name
   * @deprecated As of release 3.6.0. Will be removed in release 4.0.0
   */
  @Deprecated
  Optional<String> getTable();

  /**
   * Retrieves a result from the underlying storage with the specified {@link Get} or {@link
   * GetWithIndex} command.
   *
   * <ul>
   *   <li>{@link Get} : retrieves a result by specifying a primary key (partition key and optional
   *       clustering key).
   *   <li>{@link GetWithIndex} : retrieves a result by specifying an index key.
   * </ul>
   *
   * @param get a {@link Get} or {@link GetWithIndex} command
   * @return an {@code Optional} with the returned result
   * @throws ExecutionException if the operation fails
   */
  Optional<Result> get(Get get) throws ExecutionException;

  /**
   * Retrieves the results of the specified {@link Get} or {@link GetWithIndex} commands, each as
   * {@link #get(Get)} would retrieve it, in the order of the commands.
   *
   * <p>Only a storage that can read several records with one request supports this method (see
   * {@link StorageInfo#isMultiGetSupported()}); check that before calling it. How the commands are
   * split into requests is up to the storage and may change.
   *
   * <p>The commands are not executed atomically: when one of them fails, others may have been
   * executed. The results are not guaranteed to come from one consistent read across the commands.
   *
   * <p>An implementation that wraps another storage should forward this method, so that the
   * commands are still read with as few requests as the wrapped storage can.
   *
   * @param gets a list of {@link Get} or {@link GetWithIndex} commands
   * @return a list with an {@code Optional} with the returned result for each command, in the order
   *     of the commands
   * @throws ExecutionException if the operation fails
   * @throws UnsupportedOperationException if the storage does not support it
   */
  default List<Optional<Result>> get(List<Get> gets) throws ExecutionException {
    throw new UnsupportedOperationException(CoreError.MULTI_GET_NOT_SUPPORTED.buildMessage());
  }

  /**
   * Retrieves results from the underlying storage with the specified {@link Scan}, {@link ScanAll},
   * or {@link ScanWithIndex} command and returns a {@link Scanner} to iterate over the results.
   *
   * <ul>
   *   <li>{@link Scan} : retrieves results within a partition by specifying a partition key.
   *       Results can be filtered by specifying a range of clustering keys.
   *   <li>{@link ScanAll} : retrieves all records in a table even if they span several partitions.
   *   <li>{@link ScanWithIndex} : retrieves results by specifying an index key.
   * </ul>
   *
   * @param scan a {@link Scan}, {@link ScanAll}, or {@link ScanWithIndex} command
   * @return a {@link Scanner} to iterate over the results
   * @throws ExecutionException if the operation fails
   */
  Scanner scan(Scan scan) throws ExecutionException;

  /**
   * Inserts an entry into or updates an entry to the underlying storage with the specified {@link
   * Put} command.
   *
   * @param put a {@code Put} command
   * @throws ExecutionException if the operation fails
   */
  void put(Put put) throws ExecutionException;

  /**
   * Inserts multiple entries into or updates multiple entries within the same partition to the
   * underlying storage with the specified list of {@link Put} commands. When entries spanning
   * multiple partitions are inserted, this will throw {@code MultiPartitionException}.
   *
   * @param puts a list of {@code Put} commands
   * @throws ExecutionException if the operation fails
   */
  void put(List<Put> puts) throws ExecutionException;

  /**
   * Deletes an entry from the underlying storage with the specified {@link Delete} command.
   *
   * @param delete a {@code Delete} command
   * @throws ExecutionException if the operation fails
   */
  void delete(Delete delete) throws ExecutionException;

  /**
   * Deletes entries from the underlying storage with the specified list of {@link Delete} commands.
   *
   * @param deletes a list of {@code Delete} commands
   * @throws ExecutionException if the operation fails
   */
  void delete(List<Delete> deletes) throws ExecutionException;

  /**
   * Mutates entries of the underlying storage with the specified list of {@link Mutation} commands.
   *
   * <p>The execution order of mutations is not guaranteed. Users must not specify multiple
   * mutations for the same record(s) if the outcome depends on the execution order.
   *
   * <p>Note that this method only supports mutations within the atomicity unit specified by {@link
   * StorageInfo#getMutationAtomicityUnit()}. For example, if the atomicity unit of the storage is
   * {@link StorageInfo.MutationAtomicityUnit#PARTITION}, the mutations must occur within the same
   * partition. Also note that the maximum number of mutations that can be performed atomically is
   * defined by {@link StorageInfo#getMaxAtomicMutationsCount()}.
   *
   * <p>To retrieve storage information, use {@link DistributedStorageAdmin#getStorageInfo(String)}.
   *
   * @param mutations a list of {@code Mutation} commands
   * @throws ExecutionException if the operation fails
   */
  void mutate(List<? extends Mutation> mutations) throws ExecutionException;

  /**
   * Closes connections to the cluster. The connections are shared among multiple services such as
   * StorageService and TransactionService, thus this should only be used when closing applications.
   */
  @Override
  void close();
}

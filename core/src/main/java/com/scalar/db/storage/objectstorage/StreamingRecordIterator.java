package com.scalar.db.storage.objectstorage;

import com.google.common.collect.Iterators;
import com.google.common.collect.PeekingIterator;
import com.scalar.db.common.CoreError;
import com.scalar.db.exception.storage.ExecutionException;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

/**
 * Iterator that streams records from partitions in a lazy manner, loading partitions on-demand
 * instead of loading all records into memory at once.
 */
@SuppressFBWarnings("EI_EXPOSE_REP2")
public class StreamingRecordIterator implements Iterator<ObjectStorageRecord> {
  private final ObjectStorageWrapper wrapper;
  private final String namespaceName;
  private final String tableName;
  private final PeekingIterator<String> partitionKeyIterator;
  private Iterator<ObjectStorageRecord> partitionRecordIterator;

  public StreamingRecordIterator(
      ObjectStorageWrapper wrapper,
      String namespaceName,
      String tableName,
      List<String> partitionKeys) {
    this.wrapper = wrapper;
    this.namespaceName = namespaceName;
    this.tableName = tableName;
    this.partitionKeyIterator = Iterators.peekingIterator(partitionKeys.iterator());
    this.partitionRecordIterator = Collections.emptyIterator();
  }

  @Override
  public boolean hasNext() {
    while (!partitionRecordIterator.hasNext() && partitionKeyIterator.hasNext()) {
      loadNextPartition();
    }
    return partitionRecordIterator.hasNext();
  }

  @Override
  public ObjectStorageRecord next() {
    if (!hasNext()) {
      throw new java.util.NoSuchElementException();
    }
    return partitionRecordIterator.next();
  }

  private void loadNextPartition() {
    try {
      // The key is consumed only after the partition is loaded, so that a partition that failed to
      // load is loaded again, instead of being skipped, when hasNext() is called again
      String partitionKey = partitionKeyIterator.peek();
      ObjectStoragePartition partition = getPartition(partitionKey);
      partitionRecordIterator = partition.getRecords().values().iterator();
      partitionKeyIterator.next();
    } catch (ExecutionException e) {
      // An Iterator cannot throw a checked exception, so the ExecutionException is wrapped in a
      // RuntimeException. ScannerImpl unwraps it.
      throw new RuntimeException(e.getMessage(), e);
    }
  }

  private ObjectStoragePartition getPartition(String partitionKey) throws ExecutionException {
    try {
      Optional<ObjectStorageWrapperResponse> response =
          wrapper.get(ObjectStorageUtils.getObjectKey(namespaceName, tableName, partitionKey));
      if (!response.isPresent()) {
        return new ObjectStoragePartition(Collections.emptyMap());
      }
      return ObjectStoragePartition.deserialize(response.get().getPayload());
    } catch (ObjectStorageWrapperException e) {
      throw new ExecutionException(
          CoreError.OBJECT_STORAGE_ERROR_OCCURRED_IN_SELECTION.buildMessage(e.getMessage()), e);
    }
  }
}

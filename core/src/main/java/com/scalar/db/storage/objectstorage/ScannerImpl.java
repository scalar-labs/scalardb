package com.scalar.db.storage.objectstorage;

import com.scalar.db.api.Result;
import com.scalar.db.common.AbstractScanner;
import com.scalar.db.exception.storage.ExecutionException;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.concurrent.NotThreadSafe;

@NotThreadSafe
public class ScannerImpl extends AbstractScanner {
  private final Iterator<ObjectStorageRecord> recordIterator;
  private final ResultInterpreter resultInterpreter;
  private final int recordCountLimit;

  private int recordCount;

  @SuppressFBWarnings("EI_EXPOSE_REP2")
  public ScannerImpl(
      Iterator<ObjectStorageRecord> recordIterator,
      ResultInterpreter resultInterpreter,
      int recordCountLimit) {
    this.recordIterator = recordIterator;
    this.resultInterpreter = resultInterpreter;
    this.recordCountLimit = recordCountLimit;
    this.recordCount = 0;
  }

  @Override
  @Nonnull
  public Optional<Result> one() throws ExecutionException {
    // For a cross-partition scan, the partitions are loaded lazily by StreamingRecordIterator,
    // which can only throw an unchecked exception. A failure in loading a partition is therefore
    // thrown as a RuntimeException that wraps an ExecutionException, and it must be unwrapped here
    // since it would otherwise reach the callers as is.
    ObjectStorageRecord record;
    try {
      // The limit is checked first so that no partition is loaded once the limit is reached
      if (recordCountLimit != 0 && recordCount >= recordCountLimit) {
        return Optional.empty();
      }
      if (!recordIterator.hasNext()) {
        return Optional.empty();
      }
      record = recordIterator.next();
    } catch (RuntimeException e) {
      if (e.getCause() instanceof ExecutionException) {
        throw (ExecutionException) e.getCause();
      }
      throw e;
    }
    recordCount++;
    return Optional.of(resultInterpreter.interpret(record));
  }

  @Override
  @Nonnull
  public List<Result> all() throws ExecutionException {
    List<Result> results = new ArrayList<>();
    Optional<Result> result;
    while ((result = one()).isPresent()) {
      results.add(result.get());
    }
    return results;
  }

  @Override
  public void close() throws IOException {}
}

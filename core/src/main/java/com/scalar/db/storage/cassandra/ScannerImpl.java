package com.scalar.db.storage.cassandra;

import static com.google.common.base.Preconditions.checkNotNull;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.DriverException;
import com.scalar.db.api.Result;
import com.scalar.db.common.AbstractScanner;
import com.scalar.db.common.CoreError;
import com.scalar.db.exception.storage.ExecutionException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.concurrent.NotThreadSafe;

@NotThreadSafe
public final class ScannerImpl extends AbstractScanner {
  private final ResultSet resultSet;
  private final ResultInterpreter resultInterpreter;

  public ScannerImpl(ResultSet resultSet, ResultInterpreter resultInterpreter) {
    this.resultSet = checkNotNull(resultSet);
    this.resultInterpreter = checkNotNull(resultInterpreter);
  }

  @Override
  @Nonnull
  public Optional<Result> one() throws ExecutionException {
    // The rows are fetched lazily page by page, so a DriverException can be thrown while fetching
    // the next page. It must be wrapped here since it would otherwise reach the callers as is.
    Row row;
    try {
      row = resultSet.one();
    } catch (DriverException e) {
      throw new ExecutionException(
          CoreError.CASSANDRA_ERROR_OCCURRED_IN_SELECTION.buildMessage(e.getMessage()), e);
    }
    if (row == null) {
      return Optional.empty();
    }
    return Optional.of(resultInterpreter.interpret(row));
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
  public void close() {}
}

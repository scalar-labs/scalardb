package com.scalar.db.common;

import com.scalar.db.api.Result;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import javax.annotation.concurrent.NotThreadSafe;

/** A scanner over results that have already been read. */
@NotThreadSafe
public final class ListScanner extends AbstractScanner {
  private final Iterator<Result> results;

  /**
   * Creates a scanner that returns the given results in order.
   *
   * @param results the results to return
   */
  public ListScanner(List<Result> results) {
    this.results = results.iterator();
  }

  @Override
  public Optional<Result> one() {
    return results.hasNext() ? Optional.of(results.next()) : Optional.empty();
  }

  @Override
  public List<Result> all() {
    List<Result> ret = new ArrayList<>();
    results.forEachRemaining(ret::add);
    return ret;
  }

  @Override
  public void close() {}
}

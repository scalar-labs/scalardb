package com.scalar.db.api;

import com.scalar.db.io.Column;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.concurrent.NotThreadSafe;

/**
 * The columns that a builder collects. The builder shares them with the operations it builds, and
 * copies them only before the first change after that, so that the change does not affect the
 * operations already built.
 */
@NotThreadSafe
final class BuilderColumns {
  private Map<String, Column<?>> columns = new LinkedHashMap<>();
  private boolean shared;

  void put(String columnName, Column<?> column) {
    copyIfShared();
    columns.put(columnName, column);
  }

  void putAll(Map<String, Column<?>> columns) {
    copyIfShared();
    this.columns.putAll(columns);
  }

  void remove(String columnName) {
    copyIfShared();
    columns.remove(columnName);
  }

  void clear() {
    columns = new LinkedHashMap<>();
    shared = false;
  }

  /** Returns the columns to pass to an operation. */
  Map<String, Column<?>> share() {
    shared = true;
    return columns;
  }

  private void copyIfShared() {
    if (shared) {
      columns = new LinkedHashMap<>(columns);
      shared = false;
    }
  }
}

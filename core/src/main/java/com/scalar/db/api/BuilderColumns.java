package com.scalar.db.api;

import com.scalar.db.io.Column;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.concurrent.NotThreadSafe;

/**
 * The columns that a builder collects. The builder shares them with the operations it builds and
 * the operation it is created from, and copies them only before the first change after that, so
 * that the change does not affect those operations.
 */
@NotThreadSafe
final class BuilderColumns {
  private Map<String, Column<?>> columns = new LinkedHashMap<>();
  private boolean shared;

  void put(String columnName, Column<?> column) {
    copyIfShared();
    columns.put(columnName, column);
  }

  void remove(String columnName) {
    copyIfShared();
    columns.remove(columnName);
  }

  void clear() {
    columns = new LinkedHashMap<>();
    shared = false;
  }

  /**
   * Replaces the columns with the ones of an existing operation.
   *
   * @param columns the columns of an operation, which must never be changed
   */
  void set(Map<String, Column<?>> columns) {
    this.columns = columns;
    shared = true;
  }

  /**
   * Returns the columns to pass to an operation.
   *
   * @return the columns, which the operation must never change
   */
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

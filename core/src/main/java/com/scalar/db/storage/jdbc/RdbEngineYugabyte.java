package com.scalar.db.storage.jdbc;

import com.google.common.annotations.VisibleForTesting;
import com.scalar.db.io.DataType;

class RdbEngineYugabyte extends RdbEnginePostgresql {

  RdbEngineYugabyte(JdbcConfig config) {
    super(config);
  }

  @VisibleForTesting
  RdbEngineYugabyte() {}

  @Override
  public String getDriverClassName() {
    return com.yugabyte.Driver.class.getName();
  }

  @Override
  public boolean supportsComparisonWithArray(DataType dataType) {
    // A lookup through an index in YugabyteDB treats 0.0 and -0.0 as different values, unlike the
    // comparison itself. A comparison with an array can use an index where the equivalent
    // disjunction can't, so for a FLOAT or DOUBLE column it can miss records
    return dataType != DataType.FLOAT && dataType != DataType.DOUBLE;
  }

  @Override
  public boolean supportsComparisonWithList(DataType dataType) {
    // YugabyteDB turns a comparison with a list into a comparison with an array
    return supportsComparisonWithArray(dataType);
  }

  @Override
  public boolean supportsUpdateAndDeleteWithArrays() {
    // YugabyteDB is several times slower with a statement that takes arrays than with a statement
    // for each record when transactions update the same records of a small table concurrently. It
    // can also close the connection with an internal error if the planner settings of
    // MutationWithArraysQuery are sent together with the statement
    return false;
  }
}

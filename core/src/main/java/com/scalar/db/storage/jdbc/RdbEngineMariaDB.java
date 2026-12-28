package com.scalar.db.storage.jdbc;

import com.google.common.base.CharMatcher;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;

class RdbEngineMariaDB extends RdbEngineMysql {

  // Every supported MariaDB version has RENAME COLUMN, which the 10.5 series introduced.
  RdbEngineMariaDB() {
    super(true, "utf8mb4_nopad_bin");
  }

  @Override
  public String adjustJdbcUrl(String jdbcUrl) {
    return jdbcUrl;
  }

  @Override
  public boolean supportsComparisonWithValueInSubquery(Column<?> value) {
    // If the character set of a TEXT column is not a Unicode one, such as latin1, which an imported
    // table can have, MariaDB converts a constant to it, but it converts a value in a subquery only
    // if the value has only ASCII characters. Otherwise, the comparison fails with the "Illegal mix
    // of collations" error
    if (value.getDataType() == DataType.TEXT && !value.hasNullValue()) {
      return CharMatcher.ascii().matchesAllOf(value.getTextValue());
    }
    return super.supportsComparisonWithValueInSubquery(value);
  }
}

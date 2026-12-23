package com.scalar.db.util;

import com.scalar.db.api.Operation;
import com.scalar.db.api.Result;
import java.util.Collection;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Temporary diagnostics for the flaky PREPARED-insertion probe tests on YugabyteDB. */
public final class DiagnosticLog {
  private static final Logger logger = LoggerFactory.getLogger(DiagnosticLog.class);
  private static final String NAMESPACE = "int_test_cc1";
  private static final String TABLE = "tbl1";

  private DiagnosticLog() {}

  public static boolean isTarget(Operation operation) {
    return operation.forNamespace().map(NAMESPACE::equals).orElse(false)
        && operation.forTable().map(TABLE::equals).orElse(false);
  }

  public static void log(String format, Object... args) {
    logger.info("DIAG t=" + System.currentTimeMillis() + " " + format, args);
  }

  public static String describe(Result result) {
    return "["
        + "type="
        + intOrNull(result, "account_type")
        + " state="
        + intOrNull(result, "tx_state")
        + " id="
        + textOrNull(result, "tx_id")
        + " version="
        + intOrNull(result, "tx_version")
        + " balance="
        + intOrNull(result, "balance")
        + "]";
  }

  public static String describe(Collection<? extends Result> results) {
    return results.stream()
        .map(DiagnosticLog::describe)
        .collect(Collectors.joining(", ", "{", "}"));
  }

  private static String intOrNull(Result result, String column) {
    if (!result.contains(column)) {
      return "-";
    }
    return result.isNull(column) ? "null" : String.valueOf(result.getInt(column));
  }

  private static String textOrNull(Result result, String column) {
    if (!result.contains(column)) {
      return "-";
    }
    return result.isNull(column) ? "null" : result.getText(column);
  }
}

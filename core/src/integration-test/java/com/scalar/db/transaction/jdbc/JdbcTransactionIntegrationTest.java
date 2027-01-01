package com.scalar.db.transaction.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.DistributedTransactionIntegrationTestBase;
import com.scalar.db.api.Result;
import com.scalar.db.api.Update;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.transaction.CrudConflictException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.io.Key;
import com.scalar.db.storage.jdbc.JdbcAdminTestUtils;
import com.scalar.db.storage.jdbc.JdbcConfig;
import com.scalar.db.storage.jdbc.JdbcEnv;
import java.util.Optional;
import java.util.Properties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

public class JdbcTransactionIntegrationTest extends DistributedTransactionIntegrationTestBase {

  private JdbcAdminTestUtils jdbcAdminTestUtils;

  @Override
  protected String getTestName() {
    return "tx_jdbc";
  }

  @Override
  protected Properties getProperties(String testName) {
    Properties properties = new Properties();
    properties.putAll(JdbcEnv.getProperties(testName));
    properties.setProperty(DatabaseConfig.TRANSACTION_MANAGER, JdbcConfig.TRANSACTION_MANAGER_NAME);
    if (JdbcEnv.isYugabyte() && jdbcAdminTestUtils == null) {
      jdbcAdminTestUtils = new JdbcAdminTestUtils(properties);
    }
    return properties;
  }

  @AfterAll
  void closeJdbcAdminTestUtils() throws Exception {
    if (jdbcAdminTestUtils != null) {
      jdbcAdminTestUtils.close();
    }
  }

  @Override
  protected void truncateTable(String namespace, String table) throws ExecutionException {
    // Use DML DELETE for YugabyteDB: TRUNCATE is DDL that conflicts with table locking and is slow.
    // This only affects @BeforeEach cleanup. The actual truncateTable() API is tested in admin ITs.
    if (JdbcEnv.isYugabyte()) {
      jdbcAdminTestUtils.deleteAllRowsWithSql(namespace, table);
      return;
    }
    super.truncateTable(namespace, table);
  }

  @Disabled("JDBC transactions don't support getState()")
  @Override
  @Test
  public void getState_forSuccessfulTransaction_ShouldReturnCommittedState() {}

  @Disabled("JDBC transactions don't support getState()")
  @Override
  @Test
  public void getState_forFailedTransaction_ShouldReturnAbortedState() {}

  @Disabled("JDBC transactions don't support abort()")
  @Override
  @Test
  public void abort_forOngoingTransaction_ShouldAbortCorrectly() {}

  @Disabled("JDBC transactions don't support rollback()")
  @Override
  @Test
  public void rollback_forOngoingTransaction_ShouldRollbackCorrectly() {}

  @Test
  public void update_AfterInsertFailed_ShouldThrowIllegalStateExceptionAndLeaveRecordUnchanged()
      throws TransactionException {
    // Arrange
    populateSingleRecord();
    DistributedTransaction transaction = manager.start();
    try {
      // The insert fails because the record already exists
      assertThatThrownBy(() -> transaction.insert(prepareInsert(0, 0)))
          .isInstanceOf(CrudConflictException.class);

      // Act Assert
      assertThatThrownBy(
              () ->
                  transaction.update(
                      Update.newBuilder()
                          .namespace(namespace)
                          .table(TABLE)
                          .partitionKey(Key.ofInt(ACCOUNT_ID, 0))
                          .clusteringKey(Key.ofInt(ACCOUNT_TYPE, 0))
                          .intValue(BALANCE, INITIAL_BALANCE + 100)
                          .build()))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(transaction::commit).isInstanceOf(IllegalStateException.class);
      assertThatCode(transaction::rollback).doesNotThrowAnyException();
    } finally {
      // An open transaction can block the following tests, so end it even if an assertion fails
      transaction.rollback();
    }

    Optional<Result> result = get(prepareGet(0, 0));
    assertThat(result).isPresent();
    assertThat(getBalance(result.get())).isEqualTo(INITIAL_BALANCE);
  }
}

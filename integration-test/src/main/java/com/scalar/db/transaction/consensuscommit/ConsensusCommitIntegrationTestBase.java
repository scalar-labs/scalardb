package com.scalar.db.transaction.consensuscommit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.scalar.db.api.ConditionBuilder;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.DistributedTransactionIntegrationTestBase;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Result;
import com.scalar.db.api.TransactionCrudOperable;
import com.scalar.db.api.Update;
import com.scalar.db.api.Upsert;
import com.scalar.db.common.CoreError;
import com.scalar.db.exception.transaction.CommitConflictException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.UnsatisfiedConditionException;
import com.scalar.db.io.Key;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import org.junit.jupiter.api.Test;

public abstract class ConsensusCommitIntegrationTestBase
    extends DistributedTransactionIntegrationTestBase {

  @Override
  protected String getTestName() {
    return "tx_cc";
  }

  @Override
  protected final Properties getProperties(String testName) {
    Properties properties = new Properties();
    properties.putAll(getProps(testName));
    return properties;
  }

  protected abstract Properties getProps(String testName);

  @Test
  public void
      insertAndInsert_forSameRecord_whenRecordNotExists_shouldThrowIllegalArgumentExceptionOnSecondInsert()
          throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act Assert
    transaction.insert(
        Insert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    assertThatThrownBy(
            () ->
                transaction.insert(
                    Insert.newBuilder()
                        .namespace(namespace)
                        .table(TABLE)
                        .partitionKey(partitionKey)
                        .clusteringKey(clusteringKey)
                        .intValue(BALANCE, INITIAL_BALANCE)
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);

    transaction.rollback();
  }

  @Test
  public void
      insertAndInsert_forSameRecord_whenRecordExists_shouldThrowIllegalArgumentExceptionOnSecondInsert()
          throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act Assert
    transaction.insert(
        Insert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    assertThatThrownBy(
            () ->
                transaction.insert(
                    Insert.newBuilder()
                        .namespace(namespace)
                        .table(TABLE)
                        .partitionKey(partitionKey)
                        .clusteringKey(clusteringKey)
                        .intValue(BALANCE, INITIAL_BALANCE)
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);

    transaction.rollback();
  }

  @Test
  public void insertAndUpsert_forSameRecord_whenRecordNotExists_shouldWorkCorrectly()
      throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);
    int expectedBalance = 100;
    int expectedSomeColumn = 200;

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.insert(
        Insert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.upsert(
        Upsert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, expectedBalance)
            .intValue(SOME_COLUMN, expectedSomeColumn)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isPresent();
    Result result = optResult.get();
    assertThat(result.getInt(ACCOUNT_ID)).isEqualTo(0);
    assertThat(result.getInt(ACCOUNT_TYPE)).isEqualTo(0);
    assertThat(result.getInt(BALANCE)).isEqualTo(expectedBalance);
    assertThat(result.getInt(SOME_COLUMN)).isEqualTo(expectedSomeColumn);
  }

  @Test
  public void
      insertAndUpsert_forSameRecord_whenRecordExists_shouldThrowCommitConflictExceptionOnCommit()
          throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);
    int expectedBalance = 100;
    int expectedSomeColumn = 200;

    DistributedTransaction transaction = manager.start();

    // Act Assert
    transaction.insert(
        Insert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.upsert(
        Upsert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, expectedBalance)
            .intValue(SOME_COLUMN, expectedSomeColumn)
            .build());

    assertThatThrownBy(transaction::commit).isInstanceOf(CommitConflictException.class);
  }

  @Test
  public void insertAndUpdate_forSameRecord_whenRecordNotExists_shouldWorkCorrectly()
      throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);
    int expectedBalance = 100;
    int expectedSomeColumn = 200;

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.insert(
        Insert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, expectedBalance)
            .intValue(SOME_COLUMN, expectedSomeColumn)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isPresent();
    Result result = optResult.get();
    assertThat(result.getInt(ACCOUNT_ID)).isEqualTo(0);
    assertThat(result.getInt(ACCOUNT_TYPE)).isEqualTo(0);
    assertThat(result.getInt(BALANCE)).isEqualTo(expectedBalance);
    assertThat(result.getInt(SOME_COLUMN)).isEqualTo(expectedSomeColumn);
  }

  @Test
  public void
      insertAndUpdate_forSameRecord_whenRecordExists_shouldThrowCommitConflictExceptionOnCommit()
          throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);
    int expectedBalance = 100;
    int expectedSomeColumn = 200;

    DistributedTransaction transaction = manager.start();

    // Act Assert
    transaction.insert(
        Insert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, expectedBalance)
            .intValue(SOME_COLUMN, expectedSomeColumn)
            .build());

    assertThatThrownBy(transaction::commit).isInstanceOf(CommitConflictException.class);
  }

  @Test
  public void
      insertAndDelete_forSameRecord_whenRecordNotExists_shouldThrowIllegalArgumentExceptionOnDelete()
          throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act Assert
    transaction.insert(
        Insert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    assertThatThrownBy(
            () ->
                transaction.delete(
                    Delete.newBuilder()
                        .namespace(namespace)
                        .table(TABLE)
                        .partitionKey(partitionKey)
                        .clusteringKey(clusteringKey)
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);

    transaction.rollback();
  }

  @Test
  public void
      insertAndDelete_forSameRecord_whenRecordExists_shouldThrowIllegalArgumentExceptionOnDelete()
          throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act Assert
    transaction.insert(
        Insert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    assertThatThrownBy(
            () ->
                transaction.delete(
                    Delete.newBuilder()
                        .namespace(namespace)
                        .table(TABLE)
                        .partitionKey(partitionKey)
                        .clusteringKey(clusteringKey)
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);

    transaction.rollback();
  }

  @Test
  public void upsertAndInsert_forSameRecord_shouldThrowIllegalArgumentExceptionOnInsert()
      throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act Assert
    transaction.upsert(
        Upsert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    assertThatThrownBy(
            () ->
                transaction.insert(
                    Insert.newBuilder()
                        .namespace(namespace)
                        .table(TABLE)
                        .partitionKey(partitionKey)
                        .clusteringKey(clusteringKey)
                        .intValue(BALANCE, INITIAL_BALANCE)
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);

    transaction.rollback();
  }

  @Test
  public void upsertAndUpsert_forSameRecord_shouldWorkCorrectly() throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);
    int expectedBalance = 100;
    int expectedSomeColumn = 200;

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.upsert(
        Upsert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.upsert(
        Upsert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, expectedBalance)
            .intValue(SOME_COLUMN, expectedSomeColumn)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isPresent();
    Result result = optResult.get();
    assertThat(result.getInt(ACCOUNT_ID)).isEqualTo(0);
    assertThat(result.getInt(ACCOUNT_TYPE)).isEqualTo(0);
    assertThat(result.getInt(BALANCE)).isEqualTo(expectedBalance);
    assertThat(result.getInt(SOME_COLUMN)).isEqualTo(expectedSomeColumn);
  }

  @Test
  public void upsertAndUpdate_forSameRecord_shouldWorkCorrectly() throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);
    int expectedBalance = 100;
    int expectedSomeColumn = 200;

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.upsert(
        Upsert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, expectedBalance)
            .intValue(SOME_COLUMN, expectedSomeColumn)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isPresent();
    Result result = optResult.get();
    assertThat(result.getInt(ACCOUNT_ID)).isEqualTo(0);
    assertThat(result.getInt(ACCOUNT_TYPE)).isEqualTo(0);
    assertThat(result.getInt(BALANCE)).isEqualTo(expectedBalance);
    assertThat(result.getInt(SOME_COLUMN)).isEqualTo(expectedSomeColumn);
  }

  @Test
  public void upsertAndDelete_forSameRecord_shouldWorkCorrectly() throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.upsert(
        Upsert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.delete(
        Delete.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isNotPresent();
  }

  @Test
  public void updateAndInsert_forSameRecord_whenRecordNotExists_shouldWorkCorrectly()
      throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);
    int expectedBalance = 100;
    int expectedSomeColumn = 200;

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.insert(
        Insert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, expectedBalance)
            .intValue(SOME_COLUMN, expectedSomeColumn)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isPresent();
    Result result = optResult.get();
    assertThat(result.getInt(ACCOUNT_ID)).isEqualTo(0);
    assertThat(result.getInt(ACCOUNT_TYPE)).isEqualTo(0);
    assertThat(result.getInt(BALANCE)).isEqualTo(expectedBalance);
    assertThat(result.getInt(SOME_COLUMN)).isEqualTo(expectedSomeColumn);
  }

  @Test
  public void
      updateAndInsert_forSameRecord_whenRecordExists_shouldThrowIllegalArgumentExceptionOnInsert()
          throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);
    int expectedBalance = 100;
    int expectedSomeColumn = 200;

    DistributedTransaction transaction = manager.start();

    // Act Assert
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    assertThatThrownBy(
            () ->
                transaction.insert(
                    Insert.newBuilder()
                        .namespace(namespace)
                        .table(TABLE)
                        .partitionKey(partitionKey)
                        .clusteringKey(clusteringKey)
                        .intValue(BALANCE, expectedBalance)
                        .intValue(SOME_COLUMN, expectedSomeColumn)
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);

    transaction.rollback();
  }

  @Test
  public void updateAndUpsert_forSameRecord_whenRecordNotExists_shouldWorkCorrectly()
      throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);
    int expectedBalance = 100;
    int expectedSomeColumn = 200;

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.upsert(
        Upsert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, expectedBalance)
            .intValue(SOME_COLUMN, expectedSomeColumn)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isPresent();
    Result result = optResult.get();
    assertThat(result.getInt(ACCOUNT_ID)).isEqualTo(0);
    assertThat(result.getInt(ACCOUNT_TYPE)).isEqualTo(0);
    assertThat(result.getInt(BALANCE)).isEqualTo(expectedBalance);
    assertThat(result.getInt(SOME_COLUMN)).isEqualTo(expectedSomeColumn);
  }

  @Test
  public void updateAndUpsert_forSameRecord_whenRecordExists_shouldWorkCorrectly()
      throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);
    int expectedBalance = 100;
    int expectedSomeColumn = 200;

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.upsert(
        Upsert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, expectedBalance)
            .intValue(SOME_COLUMN, expectedSomeColumn)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isPresent();
    Result result = optResult.get();
    assertThat(result.getInt(ACCOUNT_ID)).isEqualTo(0);
    assertThat(result.getInt(ACCOUNT_TYPE)).isEqualTo(0);
    assertThat(result.getInt(BALANCE)).isEqualTo(expectedBalance);
    assertThat(result.getInt(SOME_COLUMN)).isEqualTo(expectedSomeColumn);
  }

  @Test
  public void updateAndUpdate_forSameRecord_whenRecordNotExists_shouldWorkCorrectly()
      throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isNotPresent();
  }

  @Test
  public void updateAndUpdate_forSameRecord_whenRecordExists_shouldWorkCorrectly()
      throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);
    int expectedBalance = 100;
    int expectedSomeColumn = 200;

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, expectedBalance)
            .intValue(SOME_COLUMN, expectedSomeColumn)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isPresent();
    Result result = optResult.get();
    assertThat(result.getInt(ACCOUNT_ID)).isEqualTo(0);
    assertThat(result.getInt(ACCOUNT_TYPE)).isEqualTo(0);
    assertThat(result.getInt(BALANCE)).isEqualTo(expectedBalance);
    assertThat(result.getInt(SOME_COLUMN)).isEqualTo(expectedSomeColumn);
  }

  @Test
  public void updateAndDelete_forSameRecord_whenRecordNotExists_shouldWorkCorrectly()
      throws TransactionException {
    // Arrange
    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.delete(
        Delete.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isNotPresent();
  }

  @Test
  public void updateAndDelete_forSameRecord_whenRecordExists_shouldWorkCorrectly()
      throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.delete(
        Delete.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isNotPresent();
  }

  @Test
  public void deleteAndInsert_forSameRecord_whenRecordExists_shouldInsertNewRecord()
      throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.delete(
        Delete.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .build());
    transaction.insert(
        Insert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isPresent();
    assertThat(optResult.get().getInt(BALANCE)).isEqualTo(INITIAL_BALANCE);
    assertThat(optResult.get().isNull(SOME_COLUMN)).isTrue();
  }

  @Test
  public void deleteAndUpsert_forSameRecord_whenRecordExists_shouldUpsertNewRecord()
      throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.delete(
        Delete.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .build());
    transaction.upsert(
        Upsert.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());
    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isPresent();
    assertThat(optResult.get().getInt(BALANCE)).isEqualTo(INITIAL_BALANCE);
    assertThat(optResult.get().isNull(SOME_COLUMN)).isTrue();
  }

  @Test
  public void deleteAndUpdate_forSameRecord_whenRecordExists_shouldDoNothing()
      throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.delete(
        Delete.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .build());
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .intValue(BALANCE, INITIAL_BALANCE)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isNotPresent();
  }

  @Test
  public void deleteAndDelete_forSameRecord_shouldWorkCorrectly() throws TransactionException {
    // Arrange
    put(preparePut(0, 0));

    Key partitionKey = Key.ofInt(ACCOUNT_ID, 0);
    Key clusteringKey = Key.ofInt(ACCOUNT_TYPE, 0);

    DistributedTransaction transaction = manager.start();

    // Act
    transaction.delete(
        Delete.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .build());
    transaction.delete(
        Delete.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .build());

    transaction.commit();

    // Assert
    Optional<Result> optResult = get(prepareGet(0, 0));
    assertThat(optResult).isNotPresent();
  }

  @Test
  public void commit_AfterScannerCloseFailed_ShouldThrowIllegalStateException()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = manager.start();
    TransactionCrudOperable.Scanner scanner =
        transaction.getScanner(prepareScan(NUM_ACCOUNTS, 0, NUM_TYPES - 1));
    scanner.all();
    // Inserting a record into the range of the open scanner makes closing the scanner fail
    transaction.insert(prepareInsert(NUM_ACCOUNTS, 0));
    assertThatThrownBy(scanner::close).isInstanceOf(IllegalArgumentException.class);

    // Act Assert
    assertThatThrownBy(transaction::commit).isInstanceOf(IllegalStateException.class);

    assertThatCode(transaction::rollback).doesNotThrowAnyException();
    assertThat(get(prepareGet(NUM_ACCOUNTS, 0))).isNotPresent();
  }

  @Test
  public void get_AfterScannerCloseFailed_ShouldThrowIllegalStateException()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = manager.start();
    TransactionCrudOperable.Scanner scanner =
        transaction.getScanner(prepareScan(NUM_ACCOUNTS, 0, NUM_TYPES - 1));
    scanner.all();
    // Inserting a record into the range of the open scanner makes closing the scanner fail
    transaction.insert(prepareInsert(NUM_ACCOUNTS, 0));
    assertThatThrownBy(scanner::close).isInstanceOf(IllegalArgumentException.class);

    // Act Assert
    assertThatThrownBy(() -> transaction.get(prepareGet(0, 0)))
        .isInstanceOf(IllegalStateException.class);

    transaction.rollback();
  }

  @Test
  public void scanner_AfterAnotherScannerCloseFailed_ShouldRejectReadAndCloseWithoutException()
      throws TransactionException {
    // Arrange
    populateRecords();
    DistributedTransaction transaction = manager.start();
    try {
      TransactionCrudOperable.Scanner scanner =
          transaction.getScanner(prepareScan(NUM_ACCOUNTS, 0, NUM_TYPES - 1));
      scanner.all();
      TransactionCrudOperable.Scanner anotherScanner =
          transaction.getScanner(prepareScan(0, 0, NUM_TYPES - 1));
      assertThat(anotherScanner.one()).isPresent();
      // Inserting a record into the range of the open scanner makes closing the scanner fail
      transaction.insert(prepareInsert(NUM_ACCOUNTS, 0));
      assertThatThrownBy(scanner::close).isInstanceOf(IllegalArgumentException.class);

      // Act Assert
      assertThatThrownBy(anotherScanner::one).isInstanceOf(IllegalStateException.class);
      assertThatCode(anotherScanner::close).doesNotThrowAnyException();
    } finally {
      // An open scanner can block the following tests, so release it even if an assertion fails
      transaction.rollback();
    }
  }

  @Test
  public void
      commit_AfterMutateFailedOnSecondMutation_ShouldThrowIllegalStateExceptionAndNotApplyFirstMutation()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = manager.start();
    // The second insert fails because the first one has already written the record
    assertThatThrownBy(
            () -> transaction.mutate(Arrays.asList(prepareInsert(0, 0), prepareInsert(0, 0))))
        .isInstanceOf(IllegalArgumentException.class);

    // Act Assert
    assertThatThrownBy(transaction::commit).isInstanceOf(IllegalStateException.class);

    transaction.rollback();
    assertThat(get(prepareGet(0, 0))).isNotPresent();
  }

  @Test
  public void
      commit_AfterMutateThrewUnsatisfiedConditionExceptionOnSecondMutation_ShouldApplyFirstMutation()
          throws TransactionException {
    // Arrange
    DistributedTransaction transaction = manager.start();
    // The condition of the update isn't satisfied because the record doesn't exist
    Update updateIf =
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(Key.ofInt(ACCOUNT_ID, 0))
            .clusteringKey(Key.ofInt(ACCOUNT_TYPE, 1))
            .intValue(BALANCE, INITIAL_BALANCE)
            .condition(
                ConditionBuilder.updateIf(ConditionBuilder.column(BALANCE).isNullInt()).build())
            .build();
    assertThatThrownBy(() -> transaction.mutate(Arrays.asList(prepareInsert(0, 0), updateIf)))
        .isInstanceOf(UnsatisfiedConditionException.class);

    // Act
    transaction.commit();

    // Assert
    assertThat(get(prepareGet(0, 0))).isPresent();
    assertThat(get(prepareGet(0, 1))).isNotPresent();
  }

  @Test
  public void commit_AfterUpdateThrewUnsatisfiedConditionException_ShouldCommitFollowingOperations()
      throws TransactionException {
    // Arrange
    populateRecords();
    int expectedBalance = INITIAL_BALANCE + 100;
    DistributedTransaction transaction = manager.start();
    // The condition of the update isn't satisfied because the balance of the record isn't null
    assertThatThrownBy(
            () ->
                transaction.update(
                    Update.newBuilder()
                        .namespace(namespace)
                        .table(TABLE)
                        .partitionKey(Key.ofInt(ACCOUNT_ID, 0))
                        .clusteringKey(Key.ofInt(ACCOUNT_TYPE, 0))
                        .intValue(BALANCE, expectedBalance)
                        .condition(
                            ConditionBuilder.updateIf(ConditionBuilder.column(BALANCE).isNullInt())
                                .build())
                        .build()))
        .isInstanceOf(UnsatisfiedConditionException.class);

    // Act
    Optional<Result> result = transaction.get(prepareGet(0, 0));
    transaction.update(
        Update.newBuilder()
            .namespace(namespace)
            .table(TABLE)
            .partitionKey(Key.ofInt(ACCOUNT_ID, 0))
            .clusteringKey(Key.ofInt(ACCOUNT_TYPE, 1))
            .intValue(BALANCE, expectedBalance)
            .build());
    transaction.commit();

    // Assert
    assertThat(result).isPresent();
    assertThat(getBalance(result.get())).isEqualTo(INITIAL_BALANCE);
    Optional<Result> unchanged = get(prepareGet(0, 0));
    assertThat(unchanged).isPresent();
    assertThat(getBalance(unchanged.get())).isEqualTo(INITIAL_BALANCE);
    Optional<Result> updated = get(prepareGet(0, 1));
    assertThat(updated).isPresent();
    assertThat(getBalance(updated.get())).isEqualTo(expectedBalance);
  }

  @Test
  public void getScanner_InReadOnlyTransactionInOneOperationMode_ShouldReturnAllRecords()
      throws TransactionException {
    // Arrange
    populateRecords();
    DistributedTransaction transaction = manager.beginReadOnly(oneOperationModeAttributes());

    // Act
    List<Result> results;
    try (TransactionCrudOperable.Scanner scanner =
        transaction.getScanner(prepareScan(0, 0, NUM_TYPES - 1))) {
      results = scanner.all();
    }
    transaction.commit();

    // Assert
    assertThat(results).hasSize(NUM_TYPES);
    for (int i = 0; i < NUM_TYPES; i++) {
      assertThat(results.get(i).getInt(ACCOUNT_ID)).isEqualTo(0);
      assertThat(results.get(i).getInt(ACCOUNT_TYPE)).isEqualTo(i);
      assertThat(getBalance(results.get(i))).isEqualTo(INITIAL_BALANCE);
    }
  }

  @Test
  public void insert_InOneOperationMode_ShouldInsertRecord() throws TransactionException {
    // Arrange
    DistributedTransaction transaction = manager.begin(oneOperationModeAttributes());

    // Act
    transaction.insert(prepareInsert(0, 0));
    transaction.commit();

    // Assert
    Optional<Result> result = get(prepareGet(0, 0));
    assertThat(result).isPresent();
    assertThat(getBalance(result.get())).isEqualTo(INITIAL_BALANCE);
  }

  @Test
  public void get_AfterOperationInOneOperationMode_ShouldThrowIllegalStateException()
      throws TransactionException {
    // Arrange
    populateRecords();
    DistributedTransaction transaction = manager.begin(oneOperationModeAttributes());
    transaction.get(prepareGet(0, 0));

    // Act Assert
    assertThatThrownBy(() -> transaction.get(prepareGet(0, 1)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(
            CoreError.CONSENSUS_COMMIT_MULTIPLE_OPERATIONS_NOT_ALLOWED_IN_ONE_OPERATION_MODE
                .buildCode());
    assertThatThrownBy(transaction::commit)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(CoreError.TRANSACTION_ALREADY_FAILED.buildCode());
    assertThatCode(transaction::rollback).doesNotThrowAnyException();
  }

  @Test
  public void get_WhileScannerIsOpenInOneOperationMode_ShouldThrowIllegalStateException()
      throws TransactionException {
    // Arrange
    populateRecords();
    DistributedTransaction transaction = manager.begin(oneOperationModeAttributes());
    try {
      TransactionCrudOperable.Scanner scanner =
          transaction.getScanner(prepareScan(0, 0, NUM_TYPES - 1));
      assertThat(scanner.one()).isPresent();

      // Act Assert
      assertThatThrownBy(() -> transaction.get(prepareGet(1, 0)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining(
              CoreError.CONSENSUS_COMMIT_MULTIPLE_OPERATIONS_NOT_ALLOWED_IN_ONE_OPERATION_MODE
                  .buildCode());
      assertThatThrownBy(scanner::one)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining(CoreError.TRANSACTION_ALREADY_FAILED.buildCode());
      assertThatCode(scanner::close).doesNotThrowAnyException();
    } finally {
      // Roll back the transaction even if an assertion fails, since the open scanner can otherwise
      // block the cleanup of the following tests on some storages
      transaction.rollback();
    }
  }

  @Test
  public void mutate_WithTwoMutationsInOneOperationMode_ShouldThrowIllegalStateException()
      throws TransactionException {
    // Arrange
    DistributedTransaction transaction = manager.begin(oneOperationModeAttributes());

    // Act Assert
    assertThatThrownBy(
            () -> transaction.mutate(Arrays.asList(prepareInsert(0, 0), prepareInsert(0, 1))))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(
            CoreError.CONSENSUS_COMMIT_MULTIPLE_OPERATIONS_NOT_ALLOWED_IN_ONE_OPERATION_MODE
                .buildCode());
    assertThatCode(transaction::rollback).doesNotThrowAnyException();
    assertThat(get(prepareGet(0, 0))).isNotPresent();
    assertThat(get(prepareGet(0, 1))).isNotPresent();
  }

  @Test
  public void
      get_AfterUpdateThrewUnsatisfiedConditionExceptionInOneOperationMode_ShouldThrowIllegalStateException()
          throws TransactionException {
    // Arrange
    populateRecords();
    DistributedTransaction transaction = manager.begin(oneOperationModeAttributes());
    // The condition of the update isn't satisfied because the balance of the record isn't null
    assertThatThrownBy(
            () ->
                transaction.update(
                    Update.newBuilder()
                        .namespace(namespace)
                        .table(TABLE)
                        .partitionKey(Key.ofInt(ACCOUNT_ID, 0))
                        .clusteringKey(Key.ofInt(ACCOUNT_TYPE, 0))
                        .intValue(BALANCE, INITIAL_BALANCE + 100)
                        .condition(
                            ConditionBuilder.updateIf(ConditionBuilder.column(BALANCE).isNullInt())
                                .build())
                        .build()))
        .isInstanceOf(UnsatisfiedConditionException.class);

    // Act Assert
    assertThatThrownBy(() -> transaction.get(prepareGet(0, 0)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(
            CoreError.CONSENSUS_COMMIT_MULTIPLE_OPERATIONS_NOT_ALLOWED_IN_ONE_OPERATION_MODE
                .buildCode());
    assertThatCode(transaction::rollback).doesNotThrowAnyException();
  }

  @Test
  public void
      get_AfterOperationThrewIllegalArgumentExceptionInOneOperationMode_ShouldThrowTransactionAlreadyFailedError()
          throws TransactionException {
    // Arrange
    populateRecords();
    DistributedTransaction transaction = manager.begin(oneOperationModeAttributes());
    // The get is invalid because the partition key column doesn't exist
    assertThatThrownBy(
            () ->
                transaction.get(
                    Get.newBuilder()
                        .namespace(namespace)
                        .table(TABLE)
                        .partitionKey(Key.ofInt("invalid", 0))
                        .clusteringKey(Key.ofInt(ACCOUNT_TYPE, 0))
                        .build()))
        .isInstanceOf(IllegalArgumentException.class);

    // Act Assert
    assertThatThrownBy(() -> transaction.get(prepareGet(0, 0)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(CoreError.TRANSACTION_ALREADY_FAILED.buildCode());
    assertThatCode(transaction::rollback).doesNotThrowAnyException();
  }

  @Test
  public void insert_AfterGetInReadOnlyTransactionInOneOperationMode_ShouldThrowReadOnlyError()
      throws TransactionException {
    // Arrange
    populateRecords();
    DistributedTransaction transaction = manager.beginReadOnly(oneOperationModeAttributes());
    transaction.get(prepareGet(0, 0));

    // Act Assert
    assertThatThrownBy(() -> transaction.insert(prepareInsert(NUM_ACCOUNTS, 0)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(CoreError.MUTATION_NOT_ALLOWED_IN_READ_ONLY_TRANSACTION.buildCode());
    assertThatCode(transaction::rollback).doesNotThrowAnyException();
  }

  private static Map<String, String> oneOperationModeAttributes() {
    Map<String, String> attributes = new HashMap<>();
    ConsensusCommitOperationAttributes.enableOneOperationMode(attributes);
    return attributes;
  }
}

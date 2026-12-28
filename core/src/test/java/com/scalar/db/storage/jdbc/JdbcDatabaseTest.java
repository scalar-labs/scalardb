package com.scalar.db.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.scalar.db.api.ConditionBuilder;
import com.scalar.db.api.Consistency;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DeleteBuilder;
import com.scalar.db.api.Get;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.MutationCondition;
import com.scalar.db.api.Put;
import com.scalar.db.api.PutBuilder;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.Scanner;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.api.VirtualTableInfo;
import com.scalar.db.api.VirtualTableJoinType;
import com.scalar.db.common.TableMetadataManager;
import com.scalar.db.common.VirtualTableInfoManager;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.storage.NoMutationException;
import com.scalar.db.exception.storage.RetriableExecutionException;
import com.scalar.db.io.DataType;
import com.scalar.db.io.Key;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class JdbcDatabaseTest {

  private static final String NAMESPACE = "ns";
  private static final String TABLE = "tbl";
  private static final int SCAN_FETCH_SIZE = 10;

  @Mock private DatabaseConfig databaseConfig;
  @Mock private HikariDataSource dataSource;
  @Mock private HikariDataSource tableMetadataDataSource;
  @Mock private TableMetadataManager tableMetadataManager;
  @Mock private VirtualTableInfoManager virtualTableInfoManager;
  @Mock private JdbcCrudService jdbcCrudService;

  @Mock private ResultInterpreter resultInterpreter;
  @Mock private Connection connection;
  @Mock private PreparedStatement preparedStatement;
  @Mock private ResultSet resultSet;
  @Mock private SQLException sqlException;

  private JdbcDatabase jdbcDatabase;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();

    // Arrange
    when(dataSource.getConnection()).thenReturn(connection);
    when(databaseConfig.getScanFetchSize()).thenReturn(SCAN_FETCH_SIZE);

    jdbcDatabase =
        new JdbcDatabase(
            databaseConfig,
            RdbEngine.createRdbEngineStrategy(RdbEngine.POSTGRESQL),
            dataSource,
            tableMetadataDataSource,
            tableMetadataManager,
            virtualTableInfoManager,
            jdbcCrudService,
            false);
  }

  @Test
  public void whenGetOperationExecuted_shouldCallJdbcCrudService() throws Exception {
    // Arrange

    // Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    jdbcDatabase.get(get);

    // Assert
    verify(connection).setReadOnly(true);
    verify(jdbcCrudService).get(any(), any());
    verify(connection).close();
  }

  @Test
  public void
      whenGetOperationExecutedAndJdbcCrudServiceThrowsSQLException_shouldThrowExecutionException()
          throws Exception {
    // Arrange
    when(jdbcCrudService.get(any(), any())).thenThrow(sqlException);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Get get =
                  Get.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val"))
                      .build();
              jdbcDatabase.get(get);
            })
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
    verify(connection).setReadOnly(true);
    verify(connection).close();
  }

  @Test
  public void whenScanOperationExecutedAndScannerClosed_shouldCallJdbcCrudService()
      throws Exception {
    // Arrange
    when(jdbcCrudService.scan(any(), any(), anyInt()))
        .thenReturn(createResults(SCAN_FETCH_SIZE + 1));
    when(jdbcCrudService.getScanner(any(), any()))
        .thenReturn(
            new ScannerImpl(resultInterpreter, connection, preparedStatement, resultSet, true));

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    Scanner scanner = jdbcDatabase.scan(scan);
    scanner.close();

    // Assert
    verify(connection).setAutoCommit(false);
    verify(connection).setReadOnly(true);
    verify(jdbcCrudService).scan(any(), any(), eq(SCAN_FETCH_SIZE + 1));
    verify(jdbcCrudService).getScanner(any(), any());
    verify(connection).commit();
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationExecutedAndJdbcCrudServiceThrowsSQLException_shouldThrowExecutionException()
          throws Exception {
    // Arrange
    when(jdbcCrudService.scan(any(), any(), anyInt()))
        .thenReturn(createResults(SCAN_FETCH_SIZE + 1));
    when(jdbcCrudService.getScanner(any(), any())).thenThrow(sqlException);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Scan scan =
                  Scan.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val"))
                      .build();
              jdbcDatabase.scan(scan);
            })
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
    verify(connection).setAutoCommit(false);
    verify(connection).setReadOnly(true);
    verify(connection).rollback();
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationExecutedAndJdbcCrudServiceThrowsIllegalArgumentException_shouldCloseConnectionAndThrowIllegalArgumentException()
          throws Exception {
    // Arrange
    when(jdbcCrudService.scan(any(), any(), anyInt()))
        .thenReturn(createResults(SCAN_FETCH_SIZE + 1));
    Exception cause = new IllegalArgumentException("Table not found");
    // Simulate the table not found scenario.
    when(jdbcCrudService.getScanner(any(), any())).thenThrow(cause);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Scan scan =
                  Scan.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val"))
                      .build();
              jdbcDatabase.scan(scan);
            })
        .isInstanceOf(IllegalArgumentException.class);
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationExecutedAndScannerClosed_SQLExceptionThrownByConnectionCommit_shouldThrowIOException()
          throws Exception {
    // Arrange
    when(jdbcCrudService.scan(any(), any(), anyInt()))
        .thenReturn(createResults(SCAN_FETCH_SIZE + 1));
    when(jdbcCrudService.getScanner(any(), any()))
        .thenReturn(
            new ScannerImpl(resultInterpreter, connection, preparedStatement, resultSet, true));
    doThrow(sqlException).when(connection).commit();

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    Scanner scanner = jdbcDatabase.scan(scan);
    assertThatThrownBy(scanner::close).isInstanceOf(IOException.class).hasCause(sqlException);

    // Assert
    verify(connection).setAutoCommit(false);
    verify(connection).setReadOnly(true);
    verify(jdbcCrudService).getScanner(any(), any());
    verify(connection).commit();
    verify(connection).rollback();
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationWithLimitAtMostScanFetchSizeExecutedAndScannerClosed_shouldReadInAutocommit()
          throws Exception {
    // Arrange
    when(connection.getAutoCommit()).thenReturn(true);
    when(jdbcCrudService.getScanner(any(), any()))
        .thenReturn(
            new ScannerImpl(resultInterpreter, connection, preparedStatement, resultSet, true));

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .limit(SCAN_FETCH_SIZE)
            .build();
    Scanner scanner = jdbcDatabase.scan(scan);
    scanner.close();

    // Assert
    verify(connection, never()).setAutoCommit(anyBoolean());
    verify(connection).setReadOnly(true);
    verify(jdbcCrudService, never()).scan(any(), any(), anyInt());
    verify(jdbcCrudService).getScanner(any(), any());
    verify(connection, never()).commit();
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationWithLimitGreaterThanScanFetchSizeExecutedAndScannerClosed_shouldReadInTransaction()
          throws Exception {
    // Arrange
    when(jdbcCrudService.scan(any(), any(), anyInt()))
        .thenReturn(createResults(SCAN_FETCH_SIZE + 1));
    when(jdbcCrudService.getScanner(any(), any()))
        .thenReturn(
            new ScannerImpl(resultInterpreter, connection, preparedStatement, resultSet, true));

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .limit(SCAN_FETCH_SIZE + 1)
            .build();
    Scanner scanner = jdbcDatabase.scan(scan);
    scanner.close();

    // Assert
    verify(connection).setAutoCommit(false);
    verify(connection).setReadOnly(true);
    verify(jdbcCrudService).scan(any(), any(), eq(SCAN_FETCH_SIZE + 1));
    verify(jdbcCrudService).getScanner(any(), any());
    verify(connection).commit();
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationWithLimitAtMostScanFetchSizeExecutedAndScannerClosed_ExplicitCommitRequired_shouldReadInTransaction()
          throws Exception {
    // Arrange
    jdbcDatabase = createJdbcDatabaseWithExplicitCommit();
    when(jdbcCrudService.getScanner(any(), any()))
        .thenReturn(
            new ScannerImpl(resultInterpreter, connection, preparedStatement, resultSet, true));

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .limit(1)
            .build();
    Scanner scanner = jdbcDatabase.scan(scan);
    scanner.close();

    // Assert
    verify(connection).setAutoCommit(false);
    verify(connection).setReadOnly(true);
    verify(jdbcCrudService, never()).scan(any(), any(), anyInt());
    verify(jdbcCrudService).getScanner(any(), any());
    verify(connection).commit();
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationWithoutLimitExecutedAndScannerClosed_DriverFetchingIncrementallyInAutocommit_shouldReadInAutocommit()
          throws Exception {
    // Arrange
    jdbcDatabase = createJdbcDatabase(RdbEngine.MYSQL);
    when(connection.getAutoCommit()).thenReturn(true);
    when(jdbcCrudService.getScanner(any(), any()))
        .thenReturn(
            new ScannerImpl(resultInterpreter, connection, preparedStatement, resultSet, true));

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    Scanner scanner = jdbcDatabase.scan(scan);
    scanner.close();

    // Assert
    verify(connection, never()).setAutoCommit(anyBoolean());
    verify(jdbcCrudService, never()).scan(any(), any(), anyInt());
    verify(jdbcCrudService).getScanner(any(), any());
    verify(connection, never()).commit();
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationExecutedAndFirstReadReturnsAtMostScanFetchSizeRecords_shouldReturnRecordsWithoutTransaction()
          throws Exception {
    // Arrange
    List<Result> results = createResults(SCAN_FETCH_SIZE);
    when(jdbcCrudService.scan(any(), any(), anyInt())).thenReturn(results);

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    Scanner scanner = jdbcDatabase.scan(scan);

    // Assert
    verify(connection, never()).setAutoCommit(anyBoolean());
    verify(connection).setReadOnly(true);
    verify(jdbcCrudService).scan(any(), any(), eq(SCAN_FETCH_SIZE + 1));
    verify(jdbcCrudService, never()).getScanner(any(), any());
    verify(connection).close();
    assertThat(scanner.all()).isEqualTo(results);
  }

  @Test
  public void
      whenScanOperationExecutedAndFirstReadReturnsMoreThanScanFetchSizeRecords_shouldReadScanAgainInTransaction()
          throws Exception {
    // Arrange
    when(jdbcCrudService.scan(any(), any(), anyInt()))
        .thenReturn(createResults(SCAN_FETCH_SIZE + 1));
    when(jdbcCrudService.getScanner(any(), any()))
        .thenReturn(
            new ScannerImpl(resultInterpreter, connection, preparedStatement, resultSet, true));

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    Scanner scanner = jdbcDatabase.scan(scan);
    scanner.close();

    // Assert
    InOrder inOrder = inOrder(connection, jdbcCrudService);
    inOrder.verify(connection).setReadOnly(true);
    inOrder.verify(jdbcCrudService).scan(any(), eq(connection), eq(SCAN_FETCH_SIZE + 1));
    inOrder.verify(connection).setAutoCommit(false);
    inOrder.verify(jdbcCrudService).getScanner(any(), eq(connection));
    inOrder.verify(connection).commit();
    inOrder.verify(connection).close();
    verify(connection).setReadOnly(true);
  }

  @Test
  public void whenScanAllOperationExecutedAndScannerClosed_shouldReadInTransactionWithoutFirstRead()
      throws Exception {
    // Arrange
    when(jdbcCrudService.getScanner(any(), any()))
        .thenReturn(
            new ScannerImpl(resultInterpreter, connection, preparedStatement, resultSet, true));

    // Act
    Scan scan = Scan.newBuilder().namespace(NAMESPACE).table(TABLE).all().build();
    Scanner scanner = jdbcDatabase.scan(scan);
    scanner.close();

    // Assert
    verify(connection).setAutoCommit(false);
    verify(connection).setReadOnly(true);
    verify(jdbcCrudService, never()).scan(any(), any(), anyInt());
    verify(jdbcCrudService).getScanner(any(), any());
    verify(connection).commit();
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationExecutedAndScannerClosed_ScanFetchSizeLessThanOne_shouldReadInTransactionWithoutFirstRead()
          throws Exception {
    // Arrange
    when(databaseConfig.getScanFetchSize()).thenReturn(0);
    jdbcDatabase = createJdbcDatabase(RdbEngine.POSTGRESQL);
    when(jdbcCrudService.getScanner(any(), any()))
        .thenReturn(
            new ScannerImpl(resultInterpreter, connection, preparedStatement, resultSet, true));

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    Scanner scanner = jdbcDatabase.scan(scan);
    scanner.close();

    // Assert
    verify(connection).setAutoCommit(false);
    verify(connection).setReadOnly(true);
    verify(jdbcCrudService, never()).scan(any(), any(), anyInt());
    verify(jdbcCrudService).getScanner(any(), any());
    verify(connection).commit();
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationExecutedAndScannerClosed_ScanFetchSizeIsMaxInt_shouldReadInTransactionWithoutFirstRead()
          throws Exception {
    // Arrange
    when(databaseConfig.getScanFetchSize()).thenReturn(Integer.MAX_VALUE);
    jdbcDatabase = createJdbcDatabase(RdbEngine.POSTGRESQL);
    when(jdbcCrudService.getScanner(any(), any()))
        .thenReturn(
            new ScannerImpl(resultInterpreter, connection, preparedStatement, resultSet, true));

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    Scanner scanner = jdbcDatabase.scan(scan);
    scanner.close();

    // Assert
    verify(connection).setAutoCommit(false);
    verify(connection).setReadOnly(true);
    verify(jdbcCrudService, never()).scan(any(), any(), anyInt());
    verify(jdbcCrudService).getScanner(any(), any());
    verify(connection).commit();
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationExecutedAndFirstReadThrowsSQLException_shouldThrowExecutionExceptionWithoutRollback()
          throws Exception {
    // Arrange
    when(jdbcCrudService.scan(any(), any(), anyInt())).thenThrow(sqlException);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Scan scan =
                  Scan.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val"))
                      .build();
              jdbcDatabase.scan(scan);
            })
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
    verify(connection, never()).setAutoCommit(anyBoolean());
    verify(connection).setReadOnly(true);
    verify(connection, never()).rollback();
    verify(connection).close();
  }

  @Test
  public void
      whenScanOperationWithLimitAtMostScanFetchSizeExecutedAndJdbcCrudServiceThrowsSQLException_shouldThrowExecutionExceptionWithoutRollback()
          throws Exception {
    // Arrange
    when(jdbcCrudService.getScanner(any(), any())).thenThrow(sqlException);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Scan scan =
                  Scan.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val"))
                      .limit(1)
                      .build();
              jdbcDatabase.scan(scan);
            })
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
    verify(connection, never()).setAutoCommit(anyBoolean());
    verify(connection).setReadOnly(true);
    verify(connection, never()).rollback();
    verify(connection).close();
  }

  @Test
  public void whenPutOperationExecuted_shouldCallJdbcCrudService() throws Exception {
    // Arrange
    when(jdbcCrudService.put(any(), any())).thenReturn(true);

    // Act
    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .build();
    jdbcDatabase.put(put);

    // Assert
    verify(jdbcCrudService).put(any(), any());
    verify(connection).close();
  }

  @Test
  public void
      whenPutOperationWithConditionExecutedAndJdbcCrudServiceReturnsFalse_shouldThrowNoMutationException()
          throws Exception {
    // Arrange
    when(jdbcCrudService.put(any(), any())).thenReturn(false);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Put put =
                  Put.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .textValue("v1", "val2")
                      .condition(ConditionBuilder.putIfNotExists())
                      .build();
              jdbcDatabase.put(put);
            })
        .isInstanceOf(NoMutationException.class);
    verify(connection).close();
  }

  @Test
  public void put_WithConflictError_ShouldThrowRetriableExecutionException() throws Exception {
    // Arrange
    when(jdbcCrudService.put(any(), any())).thenThrow(sqlException);
    when(sqlException.getSQLState()).thenReturn("40001");

    // Act Assert
    assertThatThrownBy(
            () -> {
              Put put =
                  Put.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .textValue("v1", "val2")
                      .build();
              jdbcDatabase.put(put);
            })
        .isInstanceOf(RetriableExecutionException.class)
        .hasCause(sqlException);
    verify(connection).close();
  }

  @Test
  public void
      whenPutOperationExecutedAndJdbcCrudServiceThrowsSQLException_shouldThrowExecutionException()
          throws Exception {
    // Arrange
    when(jdbcCrudService.put(any(), any())).thenThrow(sqlException);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Put put =
                  Put.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .textValue("v1", "val2")
                      .build();
              jdbcDatabase.put(put);
            })
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
    verify(connection).close();
  }

  @Test
  public void whenDeleteOperationExecuted_shouldCallJdbcCrudService() throws Exception {
    // Arrange
    when(jdbcCrudService.delete(any(), any())).thenReturn(true);

    // Act
    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .build();
    jdbcDatabase.delete(delete);

    // Assert
    verify(jdbcCrudService).delete(any(), any());
    verify(connection).close();
  }

  @Test
  public void
      whenDeleteOperationWithConditionExecutedAndJdbcCrudServiceReturnsFalse_shouldThrowNoMutationException()
          throws Exception {
    // Arrange
    when(jdbcCrudService.delete(any(), any())).thenReturn(false);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Delete delete =
                  Delete.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .condition(ConditionBuilder.deleteIfExists())
                      .build();
              jdbcDatabase.delete(delete);
            })
        .isInstanceOf(NoMutationException.class);
    verify(connection).close();
  }

  @Test
  public void delete_WithConflictError_ShouldThrowRetriableExecutionException() throws Exception {
    // Arrange
    when(jdbcCrudService.delete(any(), any())).thenThrow(sqlException);
    when(sqlException.getSQLState()).thenReturn("40001");

    // Act Assert
    assertThatThrownBy(
            () -> {
              Delete delete =
                  Delete.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .build();
              jdbcDatabase.delete(delete);
            })
        .isInstanceOf(RetriableExecutionException.class)
        .hasCause(sqlException);
    verify(connection).close();
  }

  @Test
  public void
      whenDeleteOperationExecutedAndJdbcCrudServiceThrowsSQLException_shouldThrowExecutionException()
          throws Exception {
    // Arrange
    when(jdbcCrudService.delete(any(), any())).thenThrow(sqlException);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Delete delete =
                  Delete.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .build();
              jdbcDatabase.delete(delete);
            })
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
    verify(connection).close();
  }

  @Test
  public void whenMutateOperationExecuted_shouldCallJdbcCrudService() throws Exception {
    // Arrange
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    // Act
    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .build();
    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .build();
    jdbcDatabase.mutate(Arrays.asList(put, delete));

    // Assert
    verify(connection).setAutoCommit(false);
    verify(jdbcCrudService).mutate(any(), any());
    verify(connection).commit();
    verify(connection).close();
  }

  @Test
  public void
      whenMutateOperationWithConditionExecutedAndJdbcCrudServiceReturnsFalse_shouldThrowNoMutationException()
          throws Exception {
    // Arrange
    when(jdbcCrudService.mutate(any(), any())).thenReturn(false);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Put put =
                  Put.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .textValue("v1", "val2")
                      .condition(ConditionBuilder.putIfNotExists())
                      .build();
              Delete delete =
                  Delete.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .condition(ConditionBuilder.deleteIfExists())
                      .build();
              jdbcDatabase.mutate(Arrays.asList(put, delete));
            })
        .isInstanceOf(NoMutationException.class);
    verify(connection).setAutoCommit(false);
    verify(jdbcCrudService).mutate(any(), any());
    verify(connection).rollback();
    verify(connection).close();
  }

  @Test
  public void
      whenMutateOperationExecutedAndJdbcCrudServiceThrowsSQLException_shouldThrowExecutionException()
          throws Exception {
    // Arrange
    when(jdbcCrudService.mutate(any(), any())).thenThrow(sqlException);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Put put =
                  Put.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .textValue("v1", "val2")
                      .build();
              Delete delete =
                  Delete.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .build();
              jdbcDatabase.mutate(Arrays.asList(put, delete));
            })
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
    verify(connection).setAutoCommit(false);
    verify(jdbcCrudService).mutate(any(), any());
    verify(connection).rollback();
    verify(connection).close();
  }

  @Test
  public void mutate_withConflictError_shouldThrowRetriableExecutionException()
      throws SQLException, ExecutionException {
    // Arrange
    when(jdbcCrudService.mutate(any(), any())).thenThrow(sqlException);
    when(sqlException.getSQLState()).thenReturn("40001");

    // Act Assert
    assertThatThrownBy(
            () -> {
              Put put =
                  Put.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .textValue("v1", "val2")
                      .build();
              Delete delete =
                  Delete.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .build();
              jdbcDatabase.mutate(Arrays.asList(put, delete));
            })
        .isInstanceOf(RetriableExecutionException.class)
        .hasCause(sqlException);
    verify(connection).setAutoCommit(false);
    verify(jdbcCrudService).mutate(any(), any());
    verify(connection).rollback();
    verify(connection).close();
  }

  @Test
  public void mutate_WithSingleMutationAndConflictError_ShouldThrowRetriableExecutionException()
      throws Exception {
    // Arrange
    when(jdbcCrudService.put(any(), any())).thenThrow(sqlException);
    when(sqlException.getSQLState()).thenReturn("40001");

    // Act Assert
    assertThatThrownBy(
            () -> {
              Put put =
                  Put.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .textValue("v1", "val2")
                      .build();
              jdbcDatabase.mutate(Collections.singletonList(put));
            })
        .isInstanceOf(RetriableExecutionException.class)
        .hasCause(sqlException);
    verify(connection).close();
  }

  @Test
  public void mutate_WhenSettingAutoCommitFails_ShouldThrowExceptionAndCloseConnection()
      throws SQLException, ExecutionException {
    // Arrange
    Exception exception = new RuntimeException("Failed to set auto-commit");
    doThrow(exception).when(connection).setAutoCommit(anyBoolean());

    // Act Assert
    assertThatThrownBy(
            () -> {
              Put put =
                  Put.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .textValue("v1", "val2")
                      .build();
              Delete delete =
                  Delete.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .build();
              jdbcDatabase.mutate(Arrays.asList(put, delete));
            })
        .isEqualTo(exception);
    verify(connection).setAutoCommit(false);
    verify(jdbcCrudService, never()).mutate(any(), any());
    verify(connection, never()).rollback();
    verify(connection).close();
  }

  @Test
  public void
      put_ForVirtualTableWithInnerJoin_ShouldDivideIntoSourceTablesAndCallJdbcCrudServiceWithBothPuts()
          throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.INNER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .intValue("left_col2", 100)
            .textValue("right_col1", "right_val1")
            .intValue("right_col2", 200)
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    Put expectedLeftPut =
        Put.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .intValue("left_col2", 100)
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Put expectedRightPut =
        Put.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("right_col1", "right_val1")
            .intValue("right_col2", 200)
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftPut);
    assertThat(mutations.get(1)).isEqualTo(expectedRightPut);

    verify(connection).close();
  }

  @Test
  public void
      put_ForVirtualTableWithPutIfExistsAndInnerJoin_ShouldApplyConditionToBothSourceTables()
          throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.INNER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", "right_val1")
            .condition(ConditionBuilder.putIfExists())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    Put expectedLeftPut =
        Put.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .condition(ConditionBuilder.putIfExists())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Put expectedRightPut =
        Put.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("right_col1", "right_val1")
            .condition(ConditionBuilder.putIfExists())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftPut);
    assertThat(mutations.get(1)).isEqualTo(expectedRightPut);

    verify(connection).close();
  }

  @Test
  public void
      put_ForVirtualTableWithPutIfExistsAndLeftOuterJoin_ShouldApplyConditionToLeftSourceTableOnly()
          throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.LEFT_OUTER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", "right_val1")
            .condition(ConditionBuilder.putIfExists())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    Put expectedLeftPut =
        Put.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .condition(ConditionBuilder.putIfExists())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Put expectedRightPut =
        Put.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("right_col1", "right_val1")
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftPut);
    assertThat(mutations.get(1)).isEqualTo(expectedRightPut);

    verify(connection).close();
  }

  @Test
  public void put_ForVirtualTableWithPutIf_ShouldDivideConditionsBasedOnColumns() throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.INNER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", "right_val1")
            .condition(
                ConditionBuilder.putIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .and(ConditionBuilder.column("right_col1").isEqualToText("check_val2"))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    Put expectedLeftPut =
        Put.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .condition(
                ConditionBuilder.putIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Put expectedRightPut =
        Put.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("right_col1", "right_val1")
            .condition(
                ConditionBuilder.putIf(
                        ConditionBuilder.column("right_col1").isEqualToText("check_val2"))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftPut);
    assertThat(mutations.get(1)).isEqualTo(expectedRightPut);

    verify(connection).close();
  }

  @Test
  public void
      put_ForVirtualTableWithLeftOuterJoinAndAllIsNullConditionsOnRightTable_ShouldUsePutIfNotExists()
          throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.LEFT_OUTER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", "right_val1")
            .condition(
                ConditionBuilder.putIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .and(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isNullInt())
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    Put expectedLeftPut =
        Put.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .condition(
                ConditionBuilder.putIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Put expectedRightPut =
        Put.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("right_col1", "right_val1")
            .condition(ConditionBuilder.putIfNotExists())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftPut);
    assertThat(mutations.get(1)).isEqualTo(expectedRightPut);

    verify(connection).close();
  }

  @Test
  public void
      put_ForVirtualTableWithLeftOuterJoinAndMixedConditionsOnRightTable_ShouldUsePutIfWithAllConditions()
          throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.LEFT_OUTER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", "right_val1")
            .condition(
                ConditionBuilder.putIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .and(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isEqualToInt(123))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    Put expectedLeftPut =
        Put.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .condition(
                ConditionBuilder.putIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Put expectedRightPut =
        Put.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("right_col1", "right_val1")
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isEqualToInt(123))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftPut);
    assertThat(mutations.get(1)).isEqualTo(expectedRightPut);

    verify(connection).close();
  }

  @Test
  public void
      put_ForVirtualTableWithLeftOuterJoinAndAllIsNullConditionsOnRightTableWithDisabledConversion_ShouldUsePutIfWithAllConditions()
          throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.LEFT_OUTER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Map<String, String> attributes = new HashMap<>();
    JdbcOperationAttributes.setLeftOuterVirtualTablePutTreatingAllNullRightRecordAsAbsentEnabled(
        attributes, false);

    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", "right_val1")
            .condition(
                ConditionBuilder.putIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .and(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isNullInt())
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .attributes(attributes)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    Put expectedLeftPut =
        Put.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .condition(
                ConditionBuilder.putIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .attributes(attributes)
            .build();

    Put expectedRightPut =
        Put.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("right_col1", "right_val1")
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isNullInt())
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .attributes(attributes)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftPut);
    assertThat(mutations.get(1)).isEqualTo(expectedRightPut);

    verify(connection).close();
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableSettingAllRightColumnsToNull_ShouldDeleteRightSourceRecord()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", null)
            .intValue("right_col2", null)
            .doubleValue("right_col3", null)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().textValue("left_col1", "left_val1").build(),
            rightSourceTableDelete().build());
  }

  @ParameterizedTest
  @MethodSource("conditionsAppliedOnlyToLeftSourceTableInLeftOuterJoin")
  public void
      put_ForLeftOuterVirtualTableSettingAllRightColumnsToNullWithConditionOnlyForLeftSourceTable_ShouldDeleteRightSourceRecordWithoutCondition(
          MutationCondition condition) throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", null)
            .intValue("right_col2", null)
            .doubleValue("right_col3", null)
            .condition(condition)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().textValue("left_col1", "left_val1").condition(condition).build(),
            rightSourceTableDelete().build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableSettingAllRightColumnsToNullWithConditionsOnRightColumns_ShouldDeleteRightSourceRecordWithSameConditions()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("left_col1", "left_val1")
            .intValue("left_col2", 100)
            .textValue("right_col1", null)
            .intValue("right_col2", null)
            .doubleValue("right_col3", null)
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isEqualToText("tx1"))
                    .and(ConditionBuilder.column("right_col2").isEqualToInt(3))
                    .build())
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut()
                .textValue("left_col1", "left_val1")
                .intValue("left_col2", 100)
                .build(),
            rightSourceTableDelete()
                .condition(
                    ConditionBuilder.deleteIf(
                            ConditionBuilder.column("right_col1").isEqualToText("tx1"))
                        .and(ConditionBuilder.column("right_col2").isEqualToInt(3))
                        .build())
                .build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableSettingAllRightColumnsToNullWithIsNullAndOtherConditionsOnRightColumns_ShouldDeleteRightSourceRecordWithAllConditions()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("right_col1", null)
            .intValue("right_col2", null)
            .doubleValue("right_col3", null)
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("left_col1").isEqualToText("val"))
                    .and(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isEqualToInt(3))
                    .build())
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut()
                .condition(
                    ConditionBuilder.putIf(
                            ConditionBuilder.column("left_col1").isEqualToText("val"))
                        .build())
                .build(),
            rightSourceTableDelete()
                .condition(
                    ConditionBuilder.deleteIf(ConditionBuilder.column("right_col1").isNullText())
                        .and(ConditionBuilder.column("right_col2").isEqualToInt(3))
                        .build())
                .build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableSettingAllRightColumnsToNullWithAllIsNullConditionsOnRightColumns_ShouldPutRightSourceRecordWithPutIfNotExists()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", null)
            .intValue("right_col2", null)
            .doubleValue("right_col3", null)
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isNullText()).build())
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut()
                .textValue("left_col1", "left_val1")
                .condition(ConditionBuilder.putIfExists())
                .build(),
            rightSourceTablePut()
                .textValue("right_col1", null)
                .intValue("right_col2", null)
                .doubleValue("right_col3", null)
                .condition(ConditionBuilder.putIfNotExists())
                .build());
  }

  @Test
  public void put_ForLeftOuterVirtualTableSettingSomeRightColumnsToNull_ShouldPutRightSourceRecord()
      throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", null)
            .intValue("right_col2", null)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().textValue("left_col1", "left_val1").build(),
            rightSourceTablePut()
                .textValue("right_col1", null)
                .intValue("right_col2", null)
                .build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableSettingAllRightColumnsWithSomeNonNullValues_ShouldPutRightSourceRecord()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("right_col1", null)
            .intValue("right_col2", 3)
            .doubleValue("right_col3", null)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().build(),
            rightSourceTablePut()
                .textValue("right_col1", null)
                .intValue("right_col2", 3)
                .doubleValue("right_col3", null)
                .build());
  }

  @Test
  public void put_ForLeftOuterVirtualTableWithoutRightColumns_ShouldNotWriteRightSourceTable()
      throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put = virtualTablePut().textValue("left_col1", "left_val1").build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(leftSourceTablePut().textValue("left_col1", "left_val1").build());
  }

  @ParameterizedTest
  @MethodSource("conditionsAppliedOnlyToLeftSourceTableInLeftOuterJoin")
  public void
      put_ForLeftOuterVirtualTableWithoutRightColumnsWithConditionOnlyForLeftSourceTable_ShouldNotWriteRightSourceTable(
          MutationCondition condition) throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put = virtualTablePut().textValue("left_col1", "left_val1").condition(condition).build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().textValue("left_col1", "left_val1").condition(condition).build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableWithRightSourceTableWithOnlyPrimaryKey_ShouldNotWriteRightSourceTable()
          throws Exception {
    // Arrange
    prepareVirtualTable(
        VirtualTableJoinType.LEFT_OUTER,
        createLeftSourceTableMetadata(),
        createSourceTableMetadataWithOnlyPrimaryKey());
    Put put = virtualTablePut().textValue("left_col1", "left_val1").build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(leftSourceTablePut().textValue("left_col1", "left_val1").build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableWithoutRightColumnsWithConditionsOnRightColumns_ShouldPutRightSourceRecordWithoutValuesToCheckConditions()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("left_col1", "left_val1")
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isEqualToText("tx1"))
                    .build())
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().textValue("left_col1", "left_val1").build(),
            rightSourceTablePut()
                .condition(
                    ConditionBuilder.putIf(
                            ConditionBuilder.column("right_col1").isEqualToText("tx1"))
                        .build())
                .build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableWithAllIsNullConditionsOnRightColumnsOnly_ShouldCheckLeftSourceRecordExists()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", "right_val1")
            .intValue("right_col2", 1)
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isNullInt())
                    .build())
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut()
                .textValue("left_col1", "left_val1")
                .condition(ConditionBuilder.putIfExists())
                .build(),
            rightSourceTablePut()
                .textValue("right_col1", "right_val1")
                .intValue("right_col2", 1)
                .condition(ConditionBuilder.putIfNotExists())
                .build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableWithoutLeftColumnsWithAllIsNullConditionsOnRightColumnsOnly_ShouldCheckLeftSourceRecordExistsWithoutValues()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("right_col1", "right_val1")
            .intValue("right_col2", 1)
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isNullText()).build())
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().condition(ConditionBuilder.putIfExists()).build(),
            rightSourceTablePut()
                .textValue("right_col1", "right_val1")
                .intValue("right_col2", 1)
                .condition(ConditionBuilder.putIfNotExists())
                .build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableWithAllIsNullConditionsOnRightColumnsOnlyAndLeftSourceTableWithOnlyPrimaryKey_ShouldCheckLeftSourceRecordExists()
          throws Exception {
    // Arrange
    prepareVirtualTable(
        VirtualTableJoinType.LEFT_OUTER,
        createSourceTableMetadataWithOnlyPrimaryKey(),
        createRightSourceTableMetadata());
    Put put =
        virtualTablePut()
            .textValue("right_col1", "right_val1")
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isNullText()).build())
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().condition(ConditionBuilder.putIfExists()).build(),
            rightSourceTablePut()
                .textValue("right_col1", "right_val1")
                .condition(ConditionBuilder.putIfNotExists())
                .build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableWithAllIsNullConditionsOnRightColumnsOnlyInSpanner_ShouldCheckLeftSourceRecordExists()
          throws Exception {
    // Arrange
    jdbcDatabase = createJdbcDatabase(RdbEngine.SPANNER);
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("right_col1", "right_val1")
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isNullText()).build())
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().condition(ConditionBuilder.putIfExists()).build(),
            rightSourceTablePut()
                .textValue("right_col1", "right_val1")
                .condition(ConditionBuilder.putIfNotExists())
                .build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableWithAllIsNullConditionsOnRightColumnsOnlyAndLeftSourceTableWithOnlyPrimaryKeyInSpanner_ShouldNotCheckLeftSourceRecordExists()
          throws Exception {
    // Arrange
    jdbcDatabase = createJdbcDatabase(RdbEngine.SPANNER);
    prepareVirtualTable(
        VirtualTableJoinType.LEFT_OUTER,
        createSourceTableMetadataWithOnlyPrimaryKey(),
        createRightSourceTableMetadata());
    Put put =
        virtualTablePut()
            .textValue("right_col1", "right_val1")
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isNullText()).build())
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().build(),
            rightSourceTablePut()
                .textValue("right_col1", "right_val1")
                .condition(ConditionBuilder.putIfNotExists())
                .build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableWithConditionsOnRightColumns_ShouldPutRightSourceRecordWithSameConditions()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put put =
        virtualTablePut()
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", "tx1")
            .intValue("right_col2", 2)
            .doubleValue("right_col3", null)
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isEqualToText("tx1"))
                    .build())
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().textValue("left_col1", "left_val1").build(),
            rightSourceTablePut()
                .textValue("right_col1", "tx1")
                .intValue("right_col2", 2)
                .doubleValue("right_col3", null)
                .condition(
                    ConditionBuilder.putIf(
                            ConditionBuilder.column("right_col1").isEqualToText("tx1"))
                        .build())
                .build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableSettingAllRightColumnsToNullWhenAllNullRightRecordIsNotTreatedAsAbsent_ShouldPutRightSourceRecord()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Map<String, String> attributes = createAttributesNotTreatingAllNullRightRecordAsAbsent();
    Put put =
        virtualTablePut()
            .textValue("right_col1", null)
            .intValue("right_col2", null)
            .doubleValue("right_col3", null)
            .attributes(attributes)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().attributes(attributes).build(),
            rightSourceTablePut()
                .textValue("right_col1", null)
                .intValue("right_col2", null)
                .doubleValue("right_col3", null)
                .attributes(attributes)
                .build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableWithoutRightColumnsWhenAllNullRightRecordIsNotTreatedAsAbsent_ShouldPutRightSourceRecord()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Map<String, String> attributes = createAttributesNotTreatingAllNullRightRecordAsAbsent();
    Put put = virtualTablePut().textValue("left_col1", "left_val1").attributes(attributes).build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().textValue("left_col1", "left_val1").attributes(attributes).build(),
            rightSourceTablePut().attributes(attributes).build());
  }

  @Test
  public void
      put_ForLeftOuterVirtualTableWithAllIsNullConditionsOnRightColumnsOnlyWhenAllNullRightRecordIsNotTreatedAsAbsent_ShouldNotCheckLeftSourceRecordExists()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Map<String, String> attributes = createAttributesNotTreatingAllNullRightRecordAsAbsent();
    Put put =
        virtualTablePut()
            .textValue("right_col1", "right_val1")
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isNullText()).build())
            .attributes(attributes)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().attributes(attributes).build(),
            rightSourceTablePut()
                .textValue("right_col1", "right_val1")
                .condition(
                    ConditionBuilder.putIf(ConditionBuilder.column("right_col1").isNullText())
                        .build())
                .attributes(attributes)
                .build());
  }

  @Test
  public void put_ForInnerVirtualTableSettingAllRightColumnsToNull_ShouldPutRightSourceRecord()
      throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.INNER);
    Put put =
        virtualTablePut()
            .textValue("right_col1", null)
            .intValue("right_col2", null)
            .doubleValue("right_col3", null)
            .build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().build(),
            rightSourceTablePut()
                .textValue("right_col1", null)
                .intValue("right_col2", null)
                .doubleValue("right_col3", null)
                .build());
  }

  @Test
  public void put_ForInnerVirtualTableWithoutRightColumns_ShouldPutRightSourceRecord()
      throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.INNER);
    Put put = virtualTablePut().textValue("left_col1", "left_val1").build();

    // Act
    jdbcDatabase.put(put);

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            leftSourceTablePut().textValue("left_col1", "left_val1").build(),
            rightSourceTablePut().build());
  }

  @Test
  public void
      mutate_ForLeftOuterVirtualTableSettingAllRightColumnsToNull_ShouldDeleteRightSourceRecordWithOtherMutations()
          throws Exception {
    // Arrange
    prepareVirtualTable(VirtualTableJoinType.LEFT_OUTER);
    Put regularPut =
        Put.newBuilder()
            .namespace("regular_ns")
            .table("regular_table")
            .partitionKey(Key.ofText("pk1", "regular_val"))
            .textValue("col1", "value1")
            .consistency(Consistency.LINEARIZABLE)
            .build();
    Put virtualPut =
        virtualTablePut()
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", null)
            .intValue("right_col2", null)
            .doubleValue("right_col3", null)
            .build();

    // Act
    jdbcDatabase.mutate(Arrays.asList(regularPut, virtualPut));

    // Assert
    assertThat(captureMutations())
        .containsExactly(
            regularPut,
            leftSourceTablePut().textValue("left_col1", "left_val1").build(),
            rightSourceTableDelete().build());
  }

  @Test
  public void
      delete_ForVirtualTableWithDeleteIfExistsAndInnerJoin_ShouldApplyConditionToBothSourceTables()
          throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.INNER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(ConditionBuilder.deleteIfExists())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.delete(delete);

    // Assert
    Delete expectedLeftDelete =
        Delete.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(ConditionBuilder.deleteIfExists())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Delete expectedRightDelete =
        Delete.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(ConditionBuilder.deleteIfExists())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftDelete);
    assertThat(mutations.get(1)).isEqualTo(expectedRightDelete);

    verify(connection).close();
  }

  @Test
  public void
      delete_ForVirtualTableWithDeleteIfExistsAndLeftOuterJoin_ShouldApplyConditionToLeftSourceTableOnly()
          throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.LEFT_OUTER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(ConditionBuilder.deleteIfExists())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.delete(delete);

    // Assert
    Delete expectedLeftDelete =
        Delete.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(ConditionBuilder.deleteIfExists())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Delete expectedRightDelete =
        Delete.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftDelete);
    assertThat(mutations.get(1)).isEqualTo(expectedRightDelete);

    verify(connection).close();
  }

  @Test
  public void delete_ForVirtualTableWithDeleteIf_ShouldDivideConditionsBasedOnColumns()
      throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.INNER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(
                ConditionBuilder.deleteIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .and(ConditionBuilder.column("right_col1").isEqualToText("check_val2"))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.delete(delete);

    // Assert
    Delete expectedLeftDelete =
        Delete.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(
                ConditionBuilder.deleteIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Delete expectedRightDelete =
        Delete.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(
                ConditionBuilder.deleteIf(
                        ConditionBuilder.column("right_col1").isEqualToText("check_val2"))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftDelete);
    assertThat(mutations.get(1)).isEqualTo(expectedRightDelete);

    verify(connection).close();
  }

  @Test
  public void
      delete_ForVirtualTableWithLeftOuterJoinAndAllIsNullConditionsOnRightTable_ShouldThrowException()
          throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.LEFT_OUTER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());

    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(
                ConditionBuilder.deleteIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .and(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isNullInt())
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act & Assert
    assertThatThrownBy(() -> jdbcDatabase.delete(delete))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      delete_ForVirtualTableWithLeftOuterJoinAndMixedConditionsOnRightTable_ShouldUseDeleteIfWithAllConditions()
          throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.LEFT_OUTER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(
                ConditionBuilder.deleteIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .and(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isEqualToInt(123))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.delete(delete);

    // Assert
    Delete expectedLeftDelete =
        Delete.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(
                ConditionBuilder.deleteIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Delete expectedRightDelete =
        Delete.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(
                ConditionBuilder.deleteIf(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isEqualToInt(123))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftDelete);
    assertThat(mutations.get(1)).isEqualTo(expectedRightDelete);

    verify(connection).close();
  }

  @Test
  public void
      delete_ForVirtualTableWithLeftOuterJoinAndAllIsNullConditionsOnRightTableWithAllowedAttribute_ShouldDeleteProperly()
          throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.LEFT_OUTER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Map<String, String> attributes = new HashMap<>();
    JdbcOperationAttributes.setLeftOuterVirtualTableDeleteIfIsNullOnRightColumnsAllowed(
        attributes, true);

    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(
                ConditionBuilder.deleteIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .and(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isNullInt())
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .attributes(attributes)
            .build();

    // Act
    jdbcDatabase.delete(delete);

    // Assert
    Delete expectedLeftDelete =
        Delete.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(
                ConditionBuilder.deleteIf(
                        ConditionBuilder.column("left_col1").isEqualToText("check_val"))
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .attributes(attributes)
            .build();

    Delete expectedRightDelete =
        Delete.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .condition(
                ConditionBuilder.deleteIf(ConditionBuilder.column("right_col1").isNullText())
                    .and(ConditionBuilder.column("right_col2").isNullInt())
                    .build())
            .consistency(Consistency.LINEARIZABLE)
            .attributes(attributes)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    // For LEFT_OUTER join with IS_NULL conditions allowed, both deletes should be created
    assertThat(mutations).hasSize(2);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftDelete);
    assertThat(mutations.get(1)).isEqualTo(expectedRightDelete);

    verify(connection).close();
  }

  @Test
  public void mutate_ForVirtualTableWithPutAndDelete_ShouldDivideIntoSourceTables()
      throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.INNER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", "right_val1")
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val2"))
            .clusteringKey(Key.ofText("ck1", "ck_val2"))
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.mutate(Arrays.asList(put, delete));

    // Assert
    Put expectedLeftPut =
        Put.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Put expectedRightPut =
        Put.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("right_col1", "right_val1")
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Delete expectedLeftDelete =
        Delete.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val2"))
            .clusteringKey(Key.ofText("ck1", "ck_val2"))
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Delete expectedRightDelete =
        Delete.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val2"))
            .clusteringKey(Key.ofText("ck1", "ck_val2"))
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    // 2 Puts (from Put divided) + 2 Deletes (from Delete divided) = 4 mutations
    assertThat(mutations).hasSize(4);
    assertThat(mutations.get(0)).isEqualTo(expectedLeftPut);
    assertThat(mutations.get(1)).isEqualTo(expectedRightPut);
    assertThat(mutations.get(2)).isEqualTo(expectedLeftDelete);
    assertThat(mutations.get(3)).isEqualTo(expectedRightDelete);

    verify(connection).close();
  }

  @Test
  public void mutate_ForMixOfRegularTableAndVirtualTable_ShouldHandleBothCorrectly()
      throws Exception {
    // Arrange
    VirtualTableInfo virtualTableInfo = createVirtualTableInfo(VirtualTableJoinType.INNER);
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(virtualTableInfo);
    when(virtualTableInfoManager.getVirtualTableInfo("regular_ns", "regular_table"))
        .thenReturn(null);
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(createLeftSourceTableMetadata());
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(createRightSourceTableMetadata());
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);

    // Regular table put
    Put regularPut =
        Put.newBuilder()
            .namespace("regular_ns")
            .table("regular_table")
            .partitionKey(Key.ofText("pk1", "regular_val"))
            .clusteringKey(Key.ofText("ck1", "regular_ck"))
            .textValue("col1", "value1")
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Virtual table put
    Put virtualPut =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .textValue("right_col1", "right_val1")
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // Act
    jdbcDatabase.mutate(Arrays.asList(regularPut, virtualPut));

    // Assert
    Put expectedRegularPut =
        Put.newBuilder()
            .namespace("regular_ns")
            .table("regular_table")
            .partitionKey(Key.ofText("pk1", "regular_val"))
            .clusteringKey(Key.ofText("ck1", "regular_ck"))
            .textValue("col1", "value1")
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Put expectedLeftPut =
        Put.newBuilder()
            .namespace("left_ns")
            .table("left_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("left_col1", "left_val1")
            .consistency(Consistency.LINEARIZABLE)
            .build();

    Put expectedRightPut =
        Put.newBuilder()
            .namespace("right_ns")
            .table("right_table")
            .partitionKey(Key.ofText("pk1", "val1"))
            .clusteringKey(Key.ofText("ck1", "ck_val1"))
            .textValue("right_col1", "right_val1")
            .consistency(Consistency.LINEARIZABLE)
            .build();

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());

    List<Mutation> mutations = mutationsCaptor.getValue();
    // 1 regular Put + 2 virtual Puts (from virtual Put divided) = 3 mutations
    assertThat(mutations).hasSize(3);
    assertThat(mutations.get(0)).isEqualTo(expectedRegularPut);
    assertThat(mutations.get(1)).isEqualTo(expectedLeftPut);
    assertThat(mutations.get(2)).isEqualTo(expectedRightPut);

    verify(connection).close();
  }

  @Test
  public void get_WhenRequiresExplicitCommitIsTrue_ShouldSetAutoCommitFalseAndCommitAfterExecution()
      throws Exception {
    // Arrange
    JdbcDatabase database = createJdbcDatabaseWithExplicitCommit();

    // Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    database.get(get);

    // Assert
    verify(connection).setAutoCommit(false);
    verify(connection).setReadOnly(true);
    verify(jdbcCrudService).get(any(), any());
    verify(connection).commit();
    verify(connection, never()).rollback();
    verify(connection).close();
  }

  @Test
  public void
      get_WhenRequiresExplicitCommitIsTrueAndJdbcCrudServiceThrowsSQLException_ShouldRollbackAndThrowExecutionException()
          throws Exception {
    // Arrange
    JdbcDatabase database = createJdbcDatabaseWithExplicitCommit();
    when(jdbcCrudService.get(any(), any())).thenThrow(sqlException);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Get get =
                  Get.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val"))
                      .build();
              database.get(get);
            })
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
    verify(connection).setAutoCommit(false);
    verify(connection).rollback();
    verify(connection, never()).commit();
    verify(connection).close();
  }

  @Test
  public void put_WhenRequiresExplicitCommitIsTrue_ShouldSetAutoCommitFalseAndCommitAfterExecution()
      throws Exception {
    // Arrange
    JdbcDatabase database = createJdbcDatabaseWithExplicitCommit();
    when(jdbcCrudService.put(any(), any())).thenReturn(true);

    // Act
    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .build();
    database.put(put);

    // Assert
    verify(connection).setAutoCommit(false);
    verify(jdbcCrudService).put(any(), any());
    verify(connection).commit();
    verify(connection, never()).rollback();
    verify(connection).close();
  }

  @Test
  public void
      put_WhenRequiresExplicitCommitIsTrueAndJdbcCrudServiceThrowsSQLException_ShouldRollbackAndThrowExecutionException()
          throws Exception {
    // Arrange
    JdbcDatabase database = createJdbcDatabaseWithExplicitCommit();
    when(jdbcCrudService.put(any(), any())).thenThrow(sqlException);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Put put =
                  Put.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .textValue("v1", "val2")
                      .build();
              database.put(put);
            })
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
    verify(connection).setAutoCommit(false);
    verify(connection).rollback();
    verify(connection, never()).commit();
    verify(connection).close();
  }

  @Test
  public void
      delete_WhenRequiresExplicitCommitIsTrue_ShouldSetAutoCommitFalseAndCommitAfterExecution()
          throws Exception {
    // Arrange
    JdbcDatabase database = createJdbcDatabaseWithExplicitCommit();
    when(jdbcCrudService.delete(any(), any())).thenReturn(true);

    // Act
    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .build();
    database.delete(delete);

    // Assert
    verify(connection).setAutoCommit(false);
    verify(jdbcCrudService).delete(any(), any());
    verify(connection).commit();
    verify(connection, never()).rollback();
    verify(connection).close();
  }

  @Test
  public void
      delete_WhenRequiresExplicitCommitIsTrueAndJdbcCrudServiceThrowsSQLException_ShouldRollbackAndThrowExecutionException()
          throws Exception {
    // Arrange
    JdbcDatabase database = createJdbcDatabaseWithExplicitCommit();
    when(jdbcCrudService.delete(any(), any())).thenThrow(sqlException);

    // Act Assert
    assertThatThrownBy(
            () -> {
              Delete delete =
                  Delete.newBuilder()
                      .namespace(NAMESPACE)
                      .table(TABLE)
                      .partitionKey(Key.ofText("p1", "val1"))
                      .build();
              database.delete(delete);
            })
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
    verify(connection).setAutoCommit(false);
    verify(connection).rollback();
    verify(connection, never()).commit();
    verify(connection).close();
  }

  private VirtualTableInfo createVirtualTableInfo(VirtualTableJoinType joinType) {
    return new VirtualTableInfo() {
      @Override
      public String getNamespaceName() {
        return NAMESPACE;
      }

      @Override
      public String getTableName() {
        return TABLE;
      }

      @Override
      public String getLeftSourceNamespaceName() {
        return "left_ns";
      }

      @Override
      public String getLeftSourceTableName() {
        return "left_table";
      }

      @Override
      public String getRightSourceNamespaceName() {
        return "right_ns";
      }

      @Override
      public String getRightSourceTableName() {
        return "right_table";
      }

      @Override
      public VirtualTableJoinType getJoinType() {
        return joinType;
      }
    };
  }

  private TableMetadata createLeftSourceTableMetadata() {
    return TableMetadata.newBuilder()
        .addColumn("pk1", DataType.TEXT)
        .addColumn("ck1", DataType.TEXT)
        .addColumn("ck2", DataType.INT)
        .addColumn("left_col1", DataType.TEXT)
        .addColumn("left_col2", DataType.INT)
        .addColumn("left_col3", DataType.BIGINT)
        .addPartitionKey("pk1")
        .addClusteringKey("ck1")
        .addClusteringKey("ck2")
        .build();
  }

  private TableMetadata createRightSourceTableMetadata() {
    return TableMetadata.newBuilder()
        .addColumn("pk1", DataType.TEXT)
        .addColumn("ck1", DataType.TEXT)
        .addColumn("ck2", DataType.INT)
        .addColumn("right_col1", DataType.TEXT)
        .addColumn("right_col2", DataType.INT)
        .addColumn("right_col3", DataType.DOUBLE)
        .addPartitionKey("pk1")
        .addClusteringKey("ck1")
        .addClusteringKey("ck2")
        .build();
  }

  private static Stream<MutationCondition> conditionsAppliedOnlyToLeftSourceTableInLeftOuterJoin() {
    return Stream.of(
        ConditionBuilder.putIfExists(),
        ConditionBuilder.putIfNotExists(),
        ConditionBuilder.putIf(ConditionBuilder.column("left_col1").isEqualToText("val")).build());
  }

  private void prepareVirtualTable(VirtualTableJoinType joinType) throws Exception {
    prepareVirtualTable(
        joinType, createLeftSourceTableMetadata(), createRightSourceTableMetadata());
  }

  private void prepareVirtualTable(
      VirtualTableJoinType joinType,
      TableMetadata leftSourceTableMetadata,
      TableMetadata rightSourceTableMetadata)
      throws Exception {
    when(virtualTableInfoManager.getVirtualTableInfo(NAMESPACE, TABLE))
        .thenReturn(createVirtualTableInfo(joinType));
    when(tableMetadataManager.getTableMetadata("left_ns", "left_table"))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataManager.getTableMetadata("right_ns", "right_table"))
        .thenReturn(rightSourceTableMetadata);
    when(jdbcCrudService.mutate(any(), any())).thenReturn(true);
  }

  private List<Mutation> captureMutations() throws Exception {
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Mutation>> mutationsCaptor = ArgumentCaptor.forClass(List.class);
    verify(jdbcCrudService).mutate(mutationsCaptor.capture(), any());
    return mutationsCaptor.getValue();
  }

  private PutBuilder.Buildable virtualTablePut() {
    return Put.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("pk1", "val1"))
        .clusteringKey(Key.ofText("ck1", "ck_val1"))
        .consistency(Consistency.LINEARIZABLE);
  }

  private PutBuilder.Buildable leftSourceTablePut() {
    return Put.newBuilder()
        .namespace("left_ns")
        .table("left_table")
        .partitionKey(Key.ofText("pk1", "val1"))
        .clusteringKey(Key.ofText("ck1", "ck_val1"))
        .consistency(Consistency.LINEARIZABLE);
  }

  private PutBuilder.Buildable rightSourceTablePut() {
    return Put.newBuilder()
        .namespace("right_ns")
        .table("right_table")
        .partitionKey(Key.ofText("pk1", "val1"))
        .clusteringKey(Key.ofText("ck1", "ck_val1"))
        .consistency(Consistency.LINEARIZABLE);
  }

  private DeleteBuilder.Buildable rightSourceTableDelete() {
    return Delete.newBuilder()
        .namespace("right_ns")
        .table("right_table")
        .partitionKey(Key.ofText("pk1", "val1"))
        .clusteringKey(Key.ofText("ck1", "ck_val1"))
        .consistency(Consistency.LINEARIZABLE);
  }

  private Map<String, String> createAttributesNotTreatingAllNullRightRecordAsAbsent() {
    Map<String, String> attributes = new HashMap<>();
    JdbcOperationAttributes.setLeftOuterVirtualTablePutTreatingAllNullRightRecordAsAbsentEnabled(
        attributes, false);
    return attributes;
  }

  private TableMetadata createSourceTableMetadataWithOnlyPrimaryKey() {
    return TableMetadata.newBuilder()
        .addColumn("pk1", DataType.TEXT)
        .addColumn("ck1", DataType.TEXT)
        .addColumn("ck2", DataType.INT)
        .addPartitionKey("pk1")
        .addClusteringKey("ck1")
        .addClusteringKey("ck2")
        .build();
  }

  private List<Result> createResults(int count) {
    List<Result> results = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      results.add(mock(Result.class));
    }
    return results;
  }

  private JdbcDatabase createJdbcDatabase(RdbEngine rdbEngine) {
    return new JdbcDatabase(
        databaseConfig,
        RdbEngine.createRdbEngineStrategy(rdbEngine),
        dataSource,
        tableMetadataDataSource,
        tableMetadataManager,
        virtualTableInfoManager,
        jdbcCrudService,
        false);
  }

  private JdbcDatabase createJdbcDatabaseWithExplicitCommit() {
    return new JdbcDatabase(
        databaseConfig,
        RdbEngine.createRdbEngineStrategy(RdbEngine.POSTGRESQL),
        dataSource,
        tableMetadataDataSource,
        tableMetadataManager,
        virtualTableInfoManager,
        jdbcCrudService,
        true);
  }
}

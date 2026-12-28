package com.scalar.db.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.scalar.db.api.ConditionBuilder;
import com.scalar.db.api.Delete;
import com.scalar.db.api.Get;
import com.scalar.db.api.Operation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Scan;
import com.scalar.db.api.ScanAll;
import com.scalar.db.api.Scanner;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.common.TableMetadataManager;
import com.scalar.db.common.checker.OperationChecker;
import com.scalar.db.io.DataType;
import com.scalar.db.io.Key;
import com.scalar.db.storage.jdbc.query.DeleteQuery;
import com.scalar.db.storage.jdbc.query.InsertQuery;
import com.scalar.db.storage.jdbc.query.QueryBuilder;
import com.scalar.db.storage.jdbc.query.SelectQuery;
import com.scalar.db.storage.jdbc.query.UpdateQuery;
import com.scalar.db.storage.jdbc.query.UpsertQuery;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class JdbcCrudServiceTest {

  private static final int SCAN_FETCH_SIZE = 10;
  private static final String NAMESPACE = "ns";
  private static final String TABLE = "tbl";
  private static final String PLANNER_SETTINGS =
      "SET LOCAL enable_hashjoin=off;SET LOCAL enable_mergejoin=off;SET LOCAL enable_seqscan=off;";

  @Mock private QueryBuilder queryBuilder;
  @Mock private OperationChecker operationChecker;
  @Mock private TableMetadataManager tableMetadataManager;
  @Mock private RdbEngineStrategy rdbEngine;

  @Mock private SelectQuery.Builder selectQueryBuilder;
  @Mock private SelectQuery selectQuery;
  @Mock private UpsertQuery.Builder upsertQueryBuilder;
  @Mock private UpsertQuery upsertQuery;
  @Mock private DeleteQuery.Builder deleteQueryBuilder;
  @Mock private DeleteQuery deleteQuery;
  @Mock private UpdateQuery.Builder updateQueryBuilder;
  @Mock private UpdateQuery updateQuery;
  @Mock private InsertQuery.Builder insertQueryBuilder;
  @Mock private InsertQuery insertQuery;

  @Mock(answer = Answers.RETURNS_DEEP_STUBS)
  private Connection connection;

  @Mock private PreparedStatement preparedStatement;
  @Mock private ResultSet resultSet;
  @Mock private SQLException sqlException;

  private JdbcCrudService jdbcCrudService;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
    jdbcCrudService =
        new JdbcCrudService(
            tableMetadataManager, operationChecker, rdbEngine, queryBuilder, SCAN_FETCH_SIZE);

    // Arrange
    when(tableMetadataManager.getTableMetadata(any(Operation.class)))
        .thenReturn(
            TableMetadata.newBuilder()
                .addColumn("p1", DataType.TEXT)
                .addColumn("v1", DataType.TEXT)
                .addPartitionKey("p1")
                .build());
    when(connection.getMetaData().getURL()).thenReturn("jdbc:mysql://localhost:3306/");
  }

  @Test
  public void whenGetOperationExecuted_shouldCallQueryBuilder() throws Exception {
    // Arrange
    when(queryBuilder.select(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.from(any(), any(), any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.where(any(), any(), anySet())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.build()).thenReturn(selectQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(false);

    // Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    jdbcCrudService.get(get, connection);

    // Assert
    verify(operationChecker).check(any(Get.class));
    verify(queryBuilder).select(any());
  }

  @Test
  public void whenGetScannerExecuted_withScan_shouldCallQueryBuilder() throws Exception {
    // Arrange
    when(queryBuilder.select(any())).thenReturn(selectQueryBuilder);

    when(selectQueryBuilder.from(any(), any(), any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.where(any(), any(), anyBoolean(), any(), anyBoolean(), anySet()))
        .thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.orderBy(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.limit(anyInt())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.build()).thenReturn(selectQuery);

    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(false);

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    Scanner scanner = jdbcCrudService.getScanner(scan, connection);

    // Assert
    verify(operationChecker).check(any(Scan.class));
    verify(queryBuilder).select(any());
    verify(preparedStatement).setFetchSize(SCAN_FETCH_SIZE);

    assertThat(scanner).isNotNull();
    assertThat(scanner).isInstanceOf(ScannerImpl.class);
  }

  @Test
  public void whenGetScannerExecuted_withScanAll_shouldCallQueryBuilder() throws Exception {
    // Arrange
    when(queryBuilder.select(any())).thenReturn(selectQueryBuilder);

    when(selectQueryBuilder.from(any(), any(), any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.where(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.orderBy(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.limit(anyInt())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.build()).thenReturn(selectQuery);

    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(false);

    // Act
    Scan scan = Scan.newBuilder().namespace(NAMESPACE).table(TABLE).all().build();
    Scanner scanner = jdbcCrudService.getScanner(scan, connection);

    // Assert
    verify(operationChecker).check(any(ScanAll.class));
    verify(queryBuilder).select(any());
    verify(preparedStatement).setFetchSize(SCAN_FETCH_SIZE);

    assertThat(scanner).isNotNull();
    assertThat(scanner).isInstanceOf(ScannerImpl.class);
  }

  @Test
  public void whenGetScannerExecuted_withCrossPartitionScan_shouldCallQueryBuilder()
      throws Exception {
    // Arrange
    when(queryBuilder.select(any())).thenReturn(selectQueryBuilder);

    when(selectQueryBuilder.from(any(), any(), any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.where(anySet())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.orderBy(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.limit(anyInt())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.build()).thenReturn(selectQuery);

    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(false);

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .all()
            .where(ConditionBuilder.column("column").isEqualToInt(10))
            .build();
    Scanner scanner = jdbcCrudService.getScanner(scan, connection);

    // Assert
    verify(operationChecker).check(any(ScanAll.class));
    verify(queryBuilder).select(any());
    verify(queryBuilder.select(any())).from(any(), any(), any());
    verify(queryBuilder.select(any())).where(anySet());
    verify(queryBuilder.select(any())).orderBy(anyList());
    verify(queryBuilder.select(any())).limit(anyInt());
    verify(preparedStatement).setFetchSize(SCAN_FETCH_SIZE);

    assertThat(scanner).isNotNull();
    assertThat(scanner).isInstanceOf(ScannerImpl.class);
  }

  @Test
  public void whenScanExecuted_withScan_shouldCallQueryBuilder() throws Exception {
    // Arrange
    when(queryBuilder.select(any())).thenReturn(selectQueryBuilder);

    when(selectQueryBuilder.from(any(), any(), any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.where(any(), any(), anyBoolean(), any(), anyBoolean(), anySet()))
        .thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.orderBy(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.limit(anyInt())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.build()).thenReturn(selectQuery);

    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(false);

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .build();
    jdbcCrudService.scan(scan, connection);

    // Assert
    verify(operationChecker).check(any(Scan.class));
    verify(queryBuilder).select(any());
  }

  @Test
  public void whenScanExecuted_withMaxRowsGiven_shouldBuildQueryWithLimitOfScanAndSetMaxRows()
      throws Exception {
    // Arrange
    when(queryBuilder.select(any())).thenReturn(selectQueryBuilder);

    when(selectQueryBuilder.from(any(), any(), any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.where(any(), any(), anyBoolean(), any(), anyBoolean(), anySet()))
        .thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.orderBy(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.limit(anyInt())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.build()).thenReturn(selectQuery);

    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(false);

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val"))
            .limit(5)
            .build();
    jdbcCrudService.scan(scan, connection, 11);

    // Assert
    verify(operationChecker).check(any(Scan.class));
    verify(selectQueryBuilder).limit(5);
    InOrder inOrder = inOrder(preparedStatement);
    inOrder.verify(preparedStatement).setMaxRows(11);
    inOrder.verify(preparedStatement).executeQuery();
  }

  @Test
  public void whenScanExecuted_withScanAll_shouldCallQueryBuilder() throws Exception {
    // Arrange
    when(queryBuilder.select(any())).thenReturn(selectQueryBuilder);

    when(selectQueryBuilder.from(any(), any(), any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.where(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.orderBy(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.limit(anyInt())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.build()).thenReturn(selectQuery);

    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(false);

    // Act
    Scan scanAll = Scan.newBuilder().namespace(NAMESPACE).table(TABLE).all().build();
    jdbcCrudService.scan(scanAll, connection);

    // Assert
    verify(operationChecker).check(any(ScanAll.class));
    verify(queryBuilder).select(any());
  }

  @Test
  public void whenScanExecuted_withCrossPartitionScan_shouldCallQueryBuilder() throws Exception {
    // Arrange
    when(queryBuilder.select(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.from(any(), any(), any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.where(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.orderBy(any())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.limit(anyInt())).thenReturn(selectQueryBuilder);
    when(selectQueryBuilder.build()).thenReturn(selectQuery);

    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeQuery()).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(false);

    // Act
    Scan scan =
        Scan.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .all()
            .where(ConditionBuilder.column("p1").isLessThanText("val"))
            .build();
    jdbcCrudService.scan(scan, connection);

    // Assert
    verify(operationChecker).check(any(ScanAll.class));
    verify(queryBuilder).select(any());
    verify(selectQueryBuilder).from(any(), any(), any());
    verify(selectQueryBuilder).where(any());
    verify(selectQueryBuilder).orderBy(any());
    verify(selectQueryBuilder).limit(anyInt());
  }

  @Test
  public void whenPutOperationExecuted_shouldReturnTrueAndCallQueryBuilder() throws Exception {
    // Arrange
    when(queryBuilder.upsertInto(any(), any(), any())).thenReturn(upsertQueryBuilder);
    when(upsertQueryBuilder.values(any(), any(), any())).thenReturn(upsertQueryBuilder);
    when(upsertQueryBuilder.build()).thenReturn(upsertQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);

    // Act
    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .build();
    boolean ret = jdbcCrudService.put(put, connection);

    // Assert
    assertThat(ret).isTrue();
    verify(operationChecker).check(any(Put.class));
    verify(queryBuilder).upsertInto(any(), any(), any());
  }

  @Test
  public void whenPutOperationWithPutIfConditionExecuted_shouldReturnTrueAndCallQueryBuilder()
      throws Exception {
    // Arrange
    when(queryBuilder.update(any(), any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.set(any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.where(any(), any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.build()).thenReturn(updateQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(1);

    // Act
    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("v1").isEqualToText("val2")).build())
            .build();
    boolean ret = jdbcCrudService.put(put, connection);

    // Assert
    assertThat(ret).isTrue();
    verify(operationChecker).check(any(Put.class));
    verify(queryBuilder).update(any(), any(), any());
  }

  @Test
  public void whenPutOperationWithPutIfConditionFails_shouldReturnFalseAndCallQueryBuilder()
      throws Exception {
    // Arrange
    when(queryBuilder.update(any(), any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.set(any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.where(any(), any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.build()).thenReturn(updateQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(0);

    // Act
    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .condition(
                ConditionBuilder.putIf(ConditionBuilder.column("v1").isEqualToText("val2")).build())
            .build();
    boolean ret = jdbcCrudService.put(put, connection);

    // Assert
    assertThat(ret).isFalse();
    verify(operationChecker).check(any(Put.class));
    verify(queryBuilder).update(any(), any(), any());
  }

  @Test
  public void whenPutOperationWithPutIfExistsConditionExecuted_shouldReturnTrueAndCallQueryBuilder()
      throws Exception {
    // Arrange
    when(queryBuilder.update(any(), any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.set(any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.where(any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.build()).thenReturn(updateQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(1);

    // Act
    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .condition(ConditionBuilder.putIfExists())
            .build();
    boolean ret = jdbcCrudService.put(put, connection);

    // Assert
    assertThat(ret).isTrue();
    verify(operationChecker).check(any(Put.class));
    verify(queryBuilder).update(any(), any(), any());
  }

  @Test
  public void whenPutOperationWithPutIfExistsConditionFails_shouldReturnFalseAndCallQueryBuilder()
      throws Exception {
    // Arrange
    when(queryBuilder.update(any(), any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.set(any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.where(any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.build()).thenReturn(updateQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(0);

    // Act
    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .condition(ConditionBuilder.putIfExists())
            .build();
    boolean ret = jdbcCrudService.put(put, connection);

    // Assert
    assertThat(ret).isFalse();
    verify(operationChecker).check(any(Put.class));
    verify(queryBuilder).update(any(), any(), any());
  }

  @Test
  public void
      whenPutOperationWithPutIfNotExistsConditionExecuted_shouldReturnTrueAndCallQueryBuilder()
          throws Exception {
    // Arrange
    when(queryBuilder.insertInto(any(), any(), any())).thenReturn(insertQueryBuilder);
    when(insertQueryBuilder.values(any(), any(), any())).thenReturn(insertQueryBuilder);
    when(insertQueryBuilder.build()).thenReturn(insertQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(1);

    // Act
    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .condition(ConditionBuilder.putIfNotExists())
            .build();
    boolean ret = jdbcCrudService.put(put, connection);

    // Assert
    assertThat(ret).isTrue();
    verify(operationChecker).check(any(Put.class));
    verify(queryBuilder).insertInto(any(), any(), any());
  }

  @Test
  public void
      whenPutOperationWithPutIfNotExistsConditionFails_shouldReturnFalseAndCallQueryBuilder()
          throws Exception {
    // Arrange
    when(queryBuilder.insertInto(any(), any(), any())).thenReturn(insertQueryBuilder);
    when(insertQueryBuilder.values(any(), any(), any())).thenReturn(insertQueryBuilder);
    when(insertQueryBuilder.build()).thenReturn(insertQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenThrow(sqlException);
    when(rdbEngine.isDuplicateKeyError(sqlException)).thenReturn(true);

    // Act
    Put put =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .condition(ConditionBuilder.putIfNotExists())
            .build();
    boolean ret = jdbcCrudService.put(put, connection);

    // Assert
    assertThat(ret).isFalse();
    verify(operationChecker).check(any(Put.class));
    verify(queryBuilder).insertInto(any(), any(), any());
  }

  @Test
  public void whenDeleteOperationExecuted_shouldReturnTrueAndCallQueryBuilder() throws Exception {
    // Arrange
    when(queryBuilder.deleteFrom(any(), any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.where(any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.build()).thenReturn(deleteQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);

    // Act
    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .build();
    boolean ret = jdbcCrudService.delete(delete, connection);

    // Assert
    assertThat(ret).isTrue();
    verify(operationChecker).check(any(Delete.class));
    verify(queryBuilder).deleteFrom(any(), any(), any());
  }

  @Test
  public void whenDeleteOperationWithDeleteIfConditionExecuted_shouldReturnTrueAndCallQueryBuilder()
      throws Exception {
    // Arrange
    when(queryBuilder.deleteFrom(any(), any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.where(any(), any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.build()).thenReturn(deleteQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(1);

    // Act
    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .condition(
                ConditionBuilder.deleteIf(ConditionBuilder.column("v1").isEqualToText("val2"))
                    .build())
            .build();
    boolean ret = jdbcCrudService.delete(delete, connection);

    // Assert
    assertThat(ret).isTrue();
    verify(operationChecker).check(any(Delete.class));
    verify(queryBuilder).deleteFrom(any(), any(), any());
  }

  @Test
  public void whenDeleteOperationWithDeleteIfConditionFails_shouldReturnFalseAndCallQueryBuilder()
      throws Exception {
    // Arrange
    when(queryBuilder.deleteFrom(any(), any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.where(any(), any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.build()).thenReturn(deleteQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(0);

    // Act
    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .condition(
                ConditionBuilder.deleteIf(ConditionBuilder.column("v1").isEqualToText("val2"))
                    .build())
            .build();
    boolean ret = jdbcCrudService.delete(delete, connection);

    // Assert
    assertThat(ret).isFalse();
    verify(operationChecker).check(any(Delete.class));
    verify(queryBuilder).deleteFrom(any(), any(), any());
  }

  @Test
  public void
      whenDeleteOperationWithDeleteIfExistsConditionExecuted_shouldReturnTrueAndCallQueryBuilder()
          throws Exception {
    // Arrange
    when(queryBuilder.deleteFrom(any(), any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.where(any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.build()).thenReturn(deleteQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(1);

    // Act
    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .condition(ConditionBuilder.deleteIfExists())
            .build();
    boolean ret = jdbcCrudService.delete(delete, connection);

    // Assert
    assertThat(ret).isTrue();
    verify(operationChecker).check(any(Delete.class));
    verify(queryBuilder).deleteFrom(any(), any(), any());
  }

  @Test
  public void
      whenDeleteOperationWithDeleteIfExistsConditionFails_shouldReturnFalseAndCallQueryBuilder()
          throws Exception {
    // Arrange
    when(queryBuilder.deleteFrom(any(), any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.where(any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.build()).thenReturn(deleteQuery);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(0);

    // Act
    Delete delete =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .condition(ConditionBuilder.deleteIfExists())
            .build();
    boolean ret = jdbcCrudService.delete(delete, connection);

    // Assert
    assertThat(ret).isFalse();
    verify(operationChecker).check(any(Delete.class));
    verify(queryBuilder).deleteFrom(any(), any(), any());
  }

  @Test
  public void whenMutateOperationExecuted_shouldReturnTrueAndCallQueryBuilder() throws Exception {
    // Arrange
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);

    when(queryBuilder.upsertInto(any(), any(), any())).thenReturn(upsertQueryBuilder);
    when(upsertQueryBuilder.values(any(), any(), any())).thenReturn(upsertQueryBuilder);
    when(upsertQueryBuilder.build()).thenReturn(upsertQuery);
    when(upsertQuery.sql()).thenReturn("UPSERT_SQL");

    when(queryBuilder.deleteFrom(any(), any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.where(any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.build()).thenReturn(deleteQuery);
    when(deleteQuery.sql()).thenReturn("DELETE_SQL");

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
    boolean ret = jdbcCrudService.mutate(Arrays.asList(put, delete), connection);

    // Assert
    assertThat(ret).isTrue();
    verify(operationChecker).check(anyList());
    verify(queryBuilder).upsertInto(any(), any(), any());
    verify(queryBuilder).deleteFrom(any(), any(), any());
  }

  @Test
  public void mutate_withMultiplePutsHavingSameSql_shouldExecuteBatch() throws Exception {
    // Arrange
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1, 1});

    when(queryBuilder.upsertInto(any(), any(), any())).thenReturn(upsertQueryBuilder);
    when(upsertQueryBuilder.values(any(), any(), any())).thenReturn(upsertQueryBuilder);
    when(upsertQueryBuilder.build()).thenReturn(upsertQuery);
    when(upsertQuery.sql()).thenReturn("UPSERT_SQL");

    // Act
    Put put1 =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .build();
    Put put2 =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val3"))
            .textValue("v1", "val4")
            .build();
    Put put3 =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val5"))
            .textValue("v1", "val6")
            .build();
    boolean ret = jdbcCrudService.mutate(Arrays.asList(put1, put2, put3), connection);

    // Assert
    assertThat(ret).isTrue();
    verify(preparedStatement, times(3)).addBatch();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement, never()).executeUpdate();
  }

  @Test
  public void mutate_withMultipleDeletesHavingSameSql_shouldExecuteBatch() throws Exception {
    // Arrange
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    when(queryBuilder.deleteFrom(any(), any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.where(any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.build()).thenReturn(deleteQuery);
    when(deleteQuery.sql()).thenReturn("DELETE_SQL");

    // Act
    Delete delete1 =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .build();
    Delete delete2 =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val2"))
            .build();
    boolean ret = jdbcCrudService.mutate(Arrays.asList(delete1, delete2), connection);

    // Assert
    assertThat(ret).isTrue();
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement, never()).executeUpdate();
  }

  @Test
  public void mutate_withMultiplePutIfNotExistsHavingSameSql_shouldExecuteBatch() throws Exception {
    // Arrange
    prepareInsertBatch();
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    // Act
    boolean ret =
        jdbcCrudService.mutate(
            Arrays.asList(preparePutIfNotExists("val1"), preparePutIfNotExists("val2")),
            connection);

    // Assert
    assertThat(ret).isTrue();
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement, never()).executeUpdate();
  }

  @Test
  public void mutate_withPutIfNotExistsBatch_whenUpdateCountsAreUnknown_shouldReturnTrue()
      throws Exception {
    // Arrange
    prepareInsertBatch();
    when(preparedStatement.executeBatch())
        .thenReturn(new int[] {Statement.SUCCESS_NO_INFO, Statement.SUCCESS_NO_INFO});

    // Act
    boolean ret =
        jdbcCrudService.mutate(
            Arrays.asList(preparePutIfNotExists("val1"), preparePutIfNotExists("val2")),
            connection);

    // Assert
    assertThat(ret).isTrue();
  }

  @Test
  public void mutate_withPutIfNotExistsBatch_whenRecordIsSkipped_shouldReturnFalse()
      throws Exception {
    // Arrange
    prepareInsertBatch();
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 0});

    // Act
    boolean ret =
        jdbcCrudService.mutate(
            Arrays.asList(preparePutIfNotExists("val1"), preparePutIfNotExists("val2")),
            connection);

    // Assert
    assertThat(ret).isFalse();
    verify(preparedStatement).executeBatch();
  }

  @Test
  public void mutate_withOnePutIfNotExists_whenRecordIsSkipped_shouldReturnFalse()
      throws Exception {
    // Arrange
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(0);

    // Act
    boolean ret =
        createJdbcCrudService(new RdbEngineMysql())
            .mutate(Arrays.asList(preparePutIfNotExists("val1"), preparePut("val2")), connection);

    // Assert
    assertThat(ret).isFalse();
    verify(preparedStatement).executeUpdate();
  }

  @Test
  public void mutate_withPutIfNotExistsBatch_whenDuplicateKeyErrorOccurs_shouldReturnFalse()
      throws Exception {
    // Arrange
    prepareInsertBatch();
    BatchUpdateException batchUpdateException = mock(BatchUpdateException.class);
    when(preparedStatement.executeBatch()).thenThrow(batchUpdateException);
    when(rdbEngine.isDuplicateKeyError(batchUpdateException)).thenReturn(true);

    // Act
    boolean ret =
        jdbcCrudService.mutate(
            Arrays.asList(preparePutIfNotExists("val1"), preparePutIfNotExists("val2")),
            connection);

    // Assert
    assertThat(ret).isFalse();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement).close();
  }

  @Test
  public void mutate_withPutIfNotExistsBatch_whenOtherErrorOccurs_shouldThrowSQLException()
      throws Exception {
    // Arrange
    prepareInsertBatch();
    BatchUpdateException batchUpdateException = mock(BatchUpdateException.class);
    when(preparedStatement.executeBatch()).thenThrow(batchUpdateException);
    when(rdbEngine.isDuplicateKeyError(batchUpdateException)).thenReturn(false);

    // Act Assert
    assertThatThrownBy(
            () ->
                jdbcCrudService.mutate(
                    Arrays.asList(preparePutIfNotExists("val1"), preparePutIfNotExists("val2")),
                    connection))
        .isSameAs(batchUpdateException);
  }

  @Test
  public void mutate_withOnePutIfNotExists_whenDuplicateKeyErrorOccurs_shouldReturnFalse()
      throws Exception {
    // Arrange
    prepareInsertBatch();
    SQLException sqlException = new SQLException("duplicate key");
    when(preparedStatement.executeUpdate()).thenThrow(sqlException);
    when(rdbEngine.isDuplicateKeyError(sqlException)).thenReturn(true);
    when(queryBuilder.update(any(), any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.set(any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.where(any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.build()).thenReturn(updateQuery);
    when(updateQuery.sql()).thenReturn("UPDATE_SQL");
    Put putIfExists =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val2"))
            .textValue("v1", "val")
            .condition(ConditionBuilder.putIfExists())
            .build();

    // Act
    boolean ret =
        jdbcCrudService.mutate(
            Arrays.asList(preparePutIfNotExists("val1"), putIfExists), connection);

    // Assert
    assertThat(ret).isFalse();
    verify(preparedStatement).executeUpdate();
    verify(preparedStatement, never()).executeBatch();
  }

  private void prepareInsertBatch() throws Exception {
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(queryBuilder.insertInto(any(), any(), any())).thenReturn(insertQueryBuilder);
    when(insertQueryBuilder.values(any(), any(), any())).thenReturn(insertQueryBuilder);
    when(insertQueryBuilder.build()).thenReturn(insertQuery);
    when(insertQuery.sql()).thenReturn("INSERT_SQL");
  }

  @Test
  public void mutate_withMultiplePutIfNotExists_whenInsertWithArraysSupported_shouldInsertAllInOne()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEnginePostgresql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(preparedStatement.executeUpdate()).thenReturn(3);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(
                    preparePutIfNotExists("val1"),
                    preparePutIfNotExists("val2"),
                    preparePutIfNotExists("val3")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection)
        .prepareStatement("INSERT INTO \"ns\".\"tbl\" (\"p1\",\"v1\") SELECT * FROM unnest(?,?)");
    verify(preparedStatement, times(2)).setArray(anyInt(), any());
    verify(preparedStatement).executeUpdate();
    verify(preparedStatement, never()).executeBatch();
  }

  @Test
  public void
      mutate_withMultiplePutIfNotExists_whenArraysNotSupported_shouldInsertWithStatementsOfMaxRows()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    doReturn(2).when(engine).getMaxRowsOfMultiRowInsert(2);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {2, 2});
    when(preparedStatement.executeUpdate()).thenReturn(1);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(
                    preparePutIfNotExists("val1"),
                    preparePutIfNotExists("val2"),
                    preparePutIfNotExists("val3"),
                    preparePutIfNotExists("val4"),
                    preparePutIfNotExists("val5")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    // The statements with two rows are executed in a batch
    InOrder inOrder = inOrder(connection, preparedStatement);
    inOrder
        .verify(connection)
        .prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?),(?,?)");
    inOrder.verify(preparedStatement).setString(1, "val1");
    inOrder.verify(preparedStatement).setString(3, "val2");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).setString(1, "val3");
    inOrder.verify(preparedStatement).setString(3, "val4");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).executeBatch();
    inOrder.verify(connection).prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?)");
    inOrder.verify(preparedStatement).setString(1, "val5");
    inOrder.verify(preparedStatement).executeUpdate();
  }

  @Test
  public void mutate_withMultiplePutIfNotExists_whenMaxRowsIsZero_shouldInsertWithSingleRows()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    // A record has more values than the parameters that a statement with multiple rows can have
    doReturn(0).when(engine).getMaxRowsOfMultiRowInsert(2);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIfNotExists("val1"), preparePutIfNotExists("val2")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection).prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?)");
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
  }

  @Test
  public void mutate_withMultiplePutIfNotExists_whenTextsExceedMaxLength_shouldSplitStatements()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    // Each record has "valN" and "val", which are 7 characters in total
    doReturn(15).when(engine).getMaxTextAndBlobLengthOfMultiRowInsert();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(2, 1);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(
                    preparePutIfNotExists("val1"),
                    preparePutIfNotExists("val2"),
                    preparePutIfNotExists("val3")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    InOrder inOrder = inOrder(connection);
    inOrder
        .verify(connection)
        .prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?),(?,?)");
    inOrder.verify(connection).prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?)");
    verify(preparedStatement, times(2)).executeUpdate();
    verify(preparedStatement, never()).executeBatch();
  }

  @Test
  public void mutate_withMultiplePutIfNotExists_whenBlobsExceedMaxLength_shouldSplitStatements()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    // Each record has "valN" and 3 bytes, which are 7 in total
    doReturn(15).when(engine).getMaxTextAndBlobLengthOfMultiRowInsert();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    List<Put> puts = new ArrayList<>();
    for (String partitionKey : Arrays.asList("val1", "val2", "val3")) {
      puts.add(
          Put.newBuilder()
              .namespace(NAMESPACE)
              .table(TABLE)
              .partitionKey(Key.ofText("p1", partitionKey))
              .blobValue("v1", new byte[] {1, 2, 3})
              .condition(ConditionBuilder.putIfNotExists())
              .build());
    }
    when(preparedStatement.executeUpdate()).thenReturn(2, 1);

    // Act
    boolean ret = createJdbcCrudService(engine).mutate(puts, connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection).prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?),(?,?)");
    verify(connection).prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?)");
  }

  @Test
  public void
      mutate_withMultiplePutIfNotExists_whenRowCountsDiffer_shouldBatchOnlyConsecutiveStatements()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    // A record with "val1longer" has 13 characters in total, and one with "val3" has 7, so the
    // statements have 1, 1, 2, and 1 rows
    doReturn(15).when(engine).getMaxTextAndBlobLengthOfMultiRowInsert();
    PreparedStatement oneRow = mock(PreparedStatement.class);
    PreparedStatement twoRows = mock(PreparedStatement.class);
    when(connection.prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?)"))
        .thenReturn(oneRow);
    when(connection.prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?),(?,?)"))
        .thenReturn(twoRows);
    when(oneRow.executeBatch()).thenReturn(new int[] {1, 1});
    when(oneRow.executeUpdate()).thenReturn(1);
    when(twoRows.executeUpdate()).thenReturn(2);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(
                    preparePutIfNotExists("val1longer"),
                    preparePutIfNotExists("val2longer"),
                    preparePutIfNotExists("val3"),
                    preparePutIfNotExists("val4"),
                    preparePutIfNotExists("val5longer")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    // The records are inserted in the order of their keys
    InOrder inOrder = inOrder(oneRow, twoRows);
    inOrder.verify(oneRow).setString(1, "val1longer");
    inOrder.verify(oneRow).addBatch();
    inOrder.verify(oneRow).setString(1, "val2longer");
    inOrder.verify(oneRow).addBatch();
    inOrder.verify(oneRow).executeBatch();
    inOrder.verify(twoRows).setString(1, "val3");
    inOrder.verify(twoRows).setString(3, "val4");
    inOrder.verify(twoRows).executeUpdate();
    inOrder.verify(oneRow).setString(1, "val5longer");
    inOrder.verify(oneRow).executeUpdate();
  }

  @Test
  public void mutate_withInsertWithArrays_whenSomeRecordsAreSkipped_shouldReturnFalse()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEnginePostgresql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(preparedStatement.executeUpdate()).thenReturn(2);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(
                    preparePutIfNotExists("val1"),
                    preparePutIfNotExists("val2"),
                    preparePutIfNotExists("val3")),
                connection);

    // Assert
    assertThat(ret).isFalse();
    verify(preparedStatement).executeUpdate();
  }

  @Test
  public void mutate_withMultiRowInsert_whenSomeRecordsAreSkipped_shouldReturnFalse()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEngineMysql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(1);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIfNotExists("val1"), preparePutIfNotExists("val2")),
                connection);

    // Assert
    assertThat(ret).isFalse();
    verify(preparedStatement).executeUpdate();
  }

  @Test
  public void mutate_withMultiRowInsertBatch_whenSomeRecordsAreSkipped_shouldReturnFalse()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    doReturn(2).when(engine).getMaxRowsOfMultiRowInsert(2);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {2, 1});

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(
                    preparePutIfNotExists("val1"),
                    preparePutIfNotExists("val2"),
                    preparePutIfNotExists("val3"),
                    preparePutIfNotExists("val4")),
                connection);

    // Assert
    assertThat(ret).isFalse();
    verify(preparedStatement).executeBatch();
  }

  @Test
  @SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION_EXCEPTION_EDGE")
  public void mutate_withMultiRowInsert_whenDuplicateKeyErrorOccurs_shouldReturnFalse()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenThrow(sqlException);
    doReturn(true).when(engine).isDuplicateKeyError(sqlException);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIfNotExists("val1"), preparePutIfNotExists("val2")),
                connection);

    // Assert
    assertThat(ret).isFalse();
    verify(preparedStatement).close();
  }

  @Test
  public void mutate_withMultiRowInsert_whenOtherErrorOccurs_shouldThrowSQLException()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenThrow(sqlException);
    doReturn(false).when(engine).isDuplicateKeyError(sqlException);

    // Act Assert
    assertThatThrownBy(
            () ->
                createJdbcCrudService(engine)
                    .mutate(
                        Arrays.asList(preparePutIfNotExists("val1"), preparePutIfNotExists("val2")),
                        connection))
        .isSameAs(sqlException);
  }

  @Test
  public void
      mutate_withMultiplePutIfNotExists_whenColumnsDiffer_shouldInsertRecordsOfEachColumnSetSeparately()
          throws Exception {
    // Arrange
    PreparedStatement withValue = mock(PreparedStatement.class);
    PreparedStatement withoutValue = mock(PreparedStatement.class);
    when(connection.prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?),(?,?)"))
        .thenReturn(withValue);
    when(connection.prepareStatement("INSERT INTO `ns`.`tbl` (`p1`) VALUES (?),(?)"))
        .thenReturn(withoutValue);
    when(withValue.executeUpdate()).thenReturn(2);
    when(withoutValue.executeUpdate()).thenReturn(2);

    // Act
    boolean ret =
        createJdbcCrudService(new RdbEngineMysql())
            .mutate(
                Arrays.asList(
                    preparePutIfNotExists("val1"),
                    preparePutIfNotExistsWithoutValue("val3"),
                    preparePutIfNotExists("val2"),
                    preparePutIfNotExistsWithoutValue("val4")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection, times(2)).prepareStatement(any());
    verify(withValue).setString(1, "val1");
    verify(withValue).setString(3, "val2");
    verify(withValue).executeUpdate();
    verify(withoutValue).setString(1, "val3");
    verify(withoutValue).setString(2, "val4");
    verify(withoutValue).executeUpdate();
  }

  private Put preparePutIfNotExistsWithoutValue(String partitionKey) {
    return Put.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("p1", partitionKey))
        .condition(ConditionBuilder.putIfNotExists())
        .build();
  }

  @Test
  public void mutate_withConditionalMutationsBatch_whenConditionNotMet_shouldReturnFalse()
      throws Exception {
    // Arrange
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 0}); // Second mutation fails

    when(queryBuilder.update(any(), any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.set(any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.where(any(), any())).thenReturn(updateQueryBuilder);
    when(updateQueryBuilder.build()).thenReturn(updateQuery);
    when(updateQuery.sql()).thenReturn("UPDATE_SQL");

    // Act
    Put put1 =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .condition(ConditionBuilder.putIfExists())
            .build();
    Put put2 =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val3"))
            .textValue("v1", "val4")
            .condition(ConditionBuilder.putIfExists())
            .build();
    boolean ret = jdbcCrudService.mutate(Arrays.asList(put1, put2), connection);

    // Assert
    assertThat(ret).isFalse();
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
  }

  @Test
  public void mutate_withDifferentSqls_shouldExecuteInSeparateBatches() throws Exception {
    // Arrange
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    when(queryBuilder.upsertInto(any(), any(), any())).thenReturn(upsertQueryBuilder);
    when(upsertQueryBuilder.values(any(), any(), any())).thenReturn(upsertQueryBuilder);
    when(upsertQueryBuilder.build()).thenReturn(upsertQuery);
    when(upsertQuery.sql()).thenReturn("UPSERT_SQL");

    when(queryBuilder.deleteFrom(any(), any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.where(any(), any())).thenReturn(deleteQueryBuilder);
    when(deleteQueryBuilder.build()).thenReturn(deleteQuery);
    when(deleteQuery.sql()).thenReturn("DELETE_SQL");

    // Act
    Put put1 =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val1"))
            .textValue("v1", "val2")
            .build();
    Put put2 =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val3"))
            .textValue("v1", "val4")
            .build();
    Delete delete1 =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val5"))
            .build();
    Delete delete2 =
        Delete.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val6"))
            .build();
    boolean ret = jdbcCrudService.mutate(Arrays.asList(put1, put2, delete1, delete2), connection);

    // Assert
    assertThat(ret).isTrue();
    verify(preparedStatement, times(4)).addBatch();
    verify(preparedStatement, times(2)).executeBatch(); // Two separate batches
  }

  @Test
  public void mutate_withMutationsHavingSameSql_shouldExecuteThemInOrderOfKeys() throws Exception {
    // Arrange
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1, 1});

    // Act
    boolean ret =
        createJdbcCrudService(new RdbEngineMysql())
            .mutate(
                Arrays.asList(preparePut("val3"), preparePut("val1"), preparePut("val2")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    InOrder inOrder = inOrder(preparedStatement);
    inOrder.verify(preparedStatement).setString(1, "val1");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).setString(1, "val2");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).setString(1, "val3");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).executeBatch();
  }

  @Test
  public void
      mutate_withMutationsHavingSameSqlAndClusteringKeys_shouldExecuteThemInOrderOfPartitionKeysAndThenClusteringKeys()
          throws Exception {
    // Arrange
    when(tableMetadataManager.getTableMetadata(any(Operation.class)))
        .thenReturn(
            TableMetadata.newBuilder()
                .addColumn("p1", DataType.TEXT)
                .addColumn("c1", DataType.TEXT)
                .addColumn("v1", DataType.TEXT)
                .addPartitionKey("p1")
                .addClusteringKey("c1")
                .build());
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1, 1});

    // Act
    boolean ret =
        createJdbcCrudService(new RdbEngineMysql())
            .mutate(
                Arrays.asList(
                    prepareDelete("p-b", "c-a"),
                    prepareDelete("p-a", "c-b"),
                    prepareDelete("p-a", "c-a")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection).prepareStatement("DELETE FROM `ns`.`tbl` WHERE `p1`=? AND `c1`=?");
    InOrder inOrder = inOrder(preparedStatement);
    inOrder.verify(preparedStatement).setString(1, "p-a");
    inOrder.verify(preparedStatement).setString(2, "c-a");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).setString(1, "p-a");
    inOrder.verify(preparedStatement).setString(2, "c-b");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).setString(1, "p-b");
    inOrder.verify(preparedStatement).setString(2, "c-a");
    inOrder.verify(preparedStatement).addBatch();
    inOrder.verify(preparedStatement).executeBatch();
  }

  @Test
  public void mutate_withMutationsHavingDifferentSqls_shouldExecuteThemInOrderOfKeys()
      throws Exception {
    // Arrange
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(1);

    // Act
    boolean ret =
        createJdbcCrudService(new RdbEngineMysql())
            .mutate(
                Arrays.asList(preparePut("val3"), prepareDelete("val2"), preparePut("val1")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    InOrder inOrder = inOrder(connection, preparedStatement);
    inOrder.verify(connection).prepareStatement(startsWith("INSERT INTO `ns`.`tbl`"));
    inOrder.verify(preparedStatement).setString(1, "val1");
    inOrder.verify(preparedStatement).executeUpdate();
    inOrder.verify(connection).prepareStatement("DELETE FROM `ns`.`tbl` WHERE `p1`=?");
    inOrder.verify(preparedStatement).setString(1, "val2");
    inOrder.verify(preparedStatement).executeUpdate();
    inOrder.verify(connection).prepareStatement(startsWith("INSERT INTO `ns`.`tbl`"));
    inOrder.verify(preparedStatement).setString(1, "val3");
    inOrder.verify(preparedStatement).executeUpdate();
    verify(preparedStatement, never()).executeBatch();
  }

  @Test
  public void mutate_withMutationsForDifferentTables_shouldExecuteThemInOrderOfTables()
      throws Exception {
    // Arrange
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(1);

    // Act
    boolean ret =
        createJdbcCrudService(new RdbEngineMysql())
            .mutate(
                Arrays.asList(
                    prepareDeleteFor("ns2", "tbl1", "val1"),
                    prepareDeleteFor("ns1", "tbl2", "val1"),
                    prepareDeleteFor("ns1", "tbl1", "val2")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    InOrder inOrder = inOrder(connection);
    inOrder.verify(connection).prepareStatement("DELETE FROM `ns1`.`tbl1` WHERE `p1`=?");
    inOrder.verify(connection).prepareStatement("DELETE FROM `ns1`.`tbl2` WHERE `p1`=?");
    inOrder.verify(connection).prepareStatement("DELETE FROM `ns2`.`tbl1` WHERE `p1`=?");
  }

  @Test
  public void mutate_withPutIfNotExistsAndPutIfExists_shouldExecuteThemInOrderOfKeys()
      throws Exception {
    // Arrange
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(1);
    Put putIfExists =
        Put.newBuilder()
            .namespace(NAMESPACE)
            .table(TABLE)
            .partitionKey(Key.ofText("p1", "val2"))
            .textValue("v1", "val")
            .condition(ConditionBuilder.putIfExists())
            .build();

    // Act
    boolean ret =
        createJdbcCrudService(new RdbEngineMysql())
            .mutate(Arrays.asList(putIfExists, preparePutIfNotExists("val1")), connection);

    // Assert
    assertThat(ret).isTrue();
    InOrder inOrder = inOrder(connection);
    inOrder.verify(connection).prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?)");
    inOrder.verify(connection).prepareStatement(startsWith("UPDATE `ns`.`tbl`"));
  }

  @Test
  public void mutate_withMultiplePutIfNotExists_shouldInsertThemInOrderOfKeys() throws Exception {
    // Arrange
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(3);

    // Act
    boolean ret =
        createJdbcCrudService(new RdbEngineMysql())
            .mutate(
                Arrays.asList(
                    preparePutIfNotExists("val3"),
                    preparePutIfNotExists("val1"),
                    preparePutIfNotExists("val2")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection)
        .prepareStatement("INSERT INTO `ns`.`tbl` (`p1`,`v1`) VALUES (?,?),(?,?),(?,?)");
    InOrder inOrder = inOrder(preparedStatement);
    inOrder.verify(preparedStatement).setString(1, "val1");
    inOrder.verify(preparedStatement).setString(3, "val2");
    inOrder.verify(preparedStatement).setString(5, "val3");
    inOrder.verify(preparedStatement).executeUpdate();
  }

  @Test
  public void
      mutate_withMultipleConditionalPuts_whenUpdateAndDeleteWithArraysSupported_shouldUpdateAllInOne()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEnginePostgresql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(preparedStatement.getUpdateCount()).thenReturn(2);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIfExists("val1"), preparePutIfExists("val2")), connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection)
        .prepareStatement(
            PLANNER_SETTINGS
                + "UPDATE \"ns\".\"tbl\" t1 SET \"v1\"=t2.\"p1\" FROM unnest(?,?) AS t2(\"p1\",\"p2\")"
                + " WHERE t1.\"p1\"=t2.\"p2\"");
    verify(preparedStatement, times(2)).setArray(anyInt(), any());
    verify(preparedStatement).execute();
    verify(preparedStatement, never()).executeBatch();
  }

  @Test
  public void
      mutate_withMultipleConditionalDeletes_whenUpdateAndDeleteWithArraysSupported_shouldDeleteAllInOne()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEnginePostgresql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(preparedStatement.getUpdateCount()).thenReturn(2);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(prepareDeleteIfExists("val1"), prepareDeleteIfExists("val2")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection)
        .prepareStatement(
            PLANNER_SETTINGS
                + "DELETE FROM \"ns\".\"tbl\" t1 USING unnest(?) AS t2(\"p1\") WHERE t1.\"p1\"=t2.\"p1\"");
    verify(preparedStatement).setArray(anyInt(), any());
    verify(preparedStatement).execute();
    verify(preparedStatement, never()).executeBatch();
  }

  @Test
  public void mutate_withMutationsWithArrays_whenSomeRecordsAreNotUpdated_shouldReturnFalse()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEnginePostgresql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(preparedStatement.getUpdateCount()).thenReturn(1);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIfExists("val1"), preparePutIfExists("val2")), connection);

    // Assert
    assertThat(ret).isFalse();
    verify(preparedStatement).execute();
  }

  @Test
  public void
      mutate_withMultipleConditionalPuts_whenUpdateAndDeleteWithArraysNotSupported_shouldExecuteBatch()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEngineYugabyte();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIfExists("val1"), preparePutIfExists("val2")), connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection).prepareStatement("UPDATE \"ns\".\"tbl\" SET \"v1\"=? WHERE \"p1\"=?");
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
  }

  @Test
  public void
      mutate_withMultipleConditionalPuts_whenMultiRowUpdateAndDeleteSupported_shouldUpdateAllInOne()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEngineMysql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(2);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIfExists("val1"), preparePutIfExists("val2")), connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection)
        .prepareStatement(
            "/*client prepare*/UPDATE (SELECT ? AS `p1`,? AS `p2` UNION ALL SELECT ?,?) t2"
                + " STRAIGHT_JOIN `ns`.`tbl` t1 FORCE INDEX (PRIMARY)"
                + " ON t1.`p1`=t2.`p2` SET t1.`v1`=t2.`p1`");
    InOrder inOrder = inOrder(preparedStatement);
    inOrder.verify(preparedStatement).setString(1, "val");
    inOrder.verify(preparedStatement).setString(2, "val1");
    inOrder.verify(preparedStatement).setString(3, "val");
    inOrder.verify(preparedStatement).setString(4, "val2");
    inOrder.verify(preparedStatement).executeUpdate();
    verify(preparedStatement, never()).executeBatch();
  }

  @Test
  public void
      mutate_withMultipleConditionalDeletes_whenMultiRowUpdateAndDeleteSupported_shouldDeleteAllInOne()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEngineMysql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(2);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(prepareDeleteIfExists("val1"), prepareDeleteIfExists("val2")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection)
        .prepareStatement(
            "/*client prepare*/DELETE `ns`.`tbl` FROM (SELECT ? AS `p1` UNION ALL SELECT ?) t2"
                + " STRAIGHT_JOIN `ns`.`tbl` FORCE INDEX (PRIMARY)"
                + " ON `ns`.`tbl`.`p1`=t2.`p1`");
    verify(preparedStatement).executeUpdate();
    verify(preparedStatement, never()).executeBatch();
  }

  @Test
  public void mutate_withMultiRowUpdateAndDelete_whenRecordsExceedMaxRows_shouldSplitStatements()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    doReturn(2).when(engine).getMaxRowsOfMultiRowUpdateAndDelete(2);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(2, 1);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(
                    preparePutIfExists("val1"),
                    preparePutIfExists("val2"),
                    preparePutIfExists("val3")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    InOrder inOrder = inOrder(connection);
    inOrder
        .verify(connection)
        .prepareStatement(
            "/*client prepare*/UPDATE (SELECT ? AS `p1`,? AS `p2` UNION ALL SELECT ?,?) t2"
                + " STRAIGHT_JOIN `ns`.`tbl` t1 FORCE INDEX (PRIMARY)"
                + " ON t1.`p1`=t2.`p2` SET t1.`v1`=t2.`p1`");
    inOrder
        .verify(connection)
        .prepareStatement(
            "/*client prepare*/UPDATE (SELECT ? AS `p1`,? AS `p2`) t2"
                + " STRAIGHT_JOIN `ns`.`tbl` t1 FORCE INDEX (PRIMARY)"
                + " ON t1.`p1`=t2.`p2` SET t1.`v1`=t2.`p1`");
    verify(preparedStatement, times(2)).executeUpdate();
  }

  @Test
  public void mutate_withMultiRowUpdateAndDelete_whenTextsExceedMaxLength_shouldSplitStatements()
      throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    // Each record has "val" and "valN", which are 7 characters in total
    doReturn(15).when(engine).getMaxTextAndBlobLengthOfMultiRowUpdateAndDelete();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(2, 1);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(
                    preparePutIfExists("val1"),
                    preparePutIfExists("val2"),
                    preparePutIfExists("val3")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    InOrder inOrder = inOrder(connection);
    inOrder
        .verify(connection)
        .prepareStatement(
            "/*client prepare*/UPDATE (SELECT ? AS `p1`,? AS `p2` UNION ALL SELECT ?,?) t2"
                + " STRAIGHT_JOIN `ns`.`tbl` t1 FORCE INDEX (PRIMARY)"
                + " ON t1.`p1`=t2.`p2` SET t1.`v1`=t2.`p1`");
    inOrder
        .verify(connection)
        .prepareStatement(
            "/*client prepare*/UPDATE (SELECT ? AS `p1`,? AS `p2`) t2"
                + " STRAIGHT_JOIN `ns`.`tbl` t1 FORCE INDEX (PRIMARY)"
                + " ON t1.`p1`=t2.`p2` SET t1.`v1`=t2.`p1`");
    verify(preparedStatement, times(2)).executeUpdate();
  }

  @Test
  public void
      mutate_withSplitMultiRowUpdateAndDelete_whenFirstStatementUpdatesFewerRecords_shouldReturnFalse()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    doReturn(2).when(engine).getMaxRowsOfMultiRowUpdateAndDelete(2);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(1);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(
                    preparePutIfExists("val1"),
                    preparePutIfExists("val2"),
                    preparePutIfExists("val3")),
                connection);

    // Assert
    assertThat(ret).isFalse();
    verify(preparedStatement).executeUpdate();
  }

  @Test
  public void
      mutate_withMultipleConditionalPuts_whenMaxRowsOfMultiRowUpdateAndDeleteIsOne_shouldExecuteBatch()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = spy(new RdbEngineMysql());
    doReturn(1).when(engine).getMaxRowsOfMultiRowUpdateAndDelete(2);
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIfExists("val1"), preparePutIfExists("val2")), connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection).prepareStatement("UPDATE `ns`.`tbl` SET `v1`=? WHERE `p1`=?");
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement, never()).executeUpdate();
  }

  @Test
  public void
      mutate_withMultipleConditionalPuts_whenComparisonWithKeyInSubqueryNotSupported_shouldExecuteBatch()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEngineMariaDB();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIfExists("val1"), preparePutIfExists("val\u00e9")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection).prepareStatement("UPDATE `ns`.`tbl` SET `v1`=? WHERE `p1`=?");
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement, never()).executeUpdate();
  }

  @Test
  public void
      mutate_withMultipleConditionalPuts_whenComparisonWithConditionValueInSubqueryNotSupported_shouldExecuteBatch()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEngineMariaDB();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIf("val1", "a"), preparePutIf("val2", "\u00e9")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection).prepareStatement("UPDATE `ns`.`tbl` SET `v1`=? WHERE `p1`=? AND `v1`=?");
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement, never()).executeUpdate();
  }

  @Test
  public void
      mutate_withConditionalPutsForSameRecord_whenUpdateAndDeleteWithArraysSupported_shouldExecuteBatch()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEnginePostgresql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1, 1});

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(
                    preparePutIfExists("val1"),
                    preparePutIfExists("val2"),
                    preparePutIfExists("val2")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection).prepareStatement("UPDATE \"ns\".\"tbl\" SET \"v1\"=? WHERE \"p1\"=?");
    verify(preparedStatement, times(3)).addBatch();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement, never()).execute();
  }

  @Test
  public void
      mutate_withConditionalPutsForSamePartition_whenUpdateAndDeleteWithArraysSupported_shouldUpdateAllInOne()
          throws Exception {
    // Arrange
    when(tableMetadataManager.getTableMetadata(any(Operation.class)))
        .thenReturn(
            TableMetadata.newBuilder()
                .addColumn("p1", DataType.TEXT)
                .addColumn("c1", DataType.TEXT)
                .addColumn("v1", DataType.TEXT)
                .addPartitionKey("p1")
                .addClusteringKey("c1")
                .build());
    RdbEngineStrategy engine = new RdbEnginePostgresql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(preparedStatement.getUpdateCount()).thenReturn(2);
    List<Put> puts = new ArrayList<>();
    for (String clusteringKey : Arrays.asList("val1", "val2")) {
      puts.add(
          Put.newBuilder()
              .namespace(NAMESPACE)
              .table(TABLE)
              .partitionKey(Key.ofText("p1", "val"))
              .clusteringKey(Key.ofText("c1", clusteringKey))
              .textValue("v1", "val")
              .condition(ConditionBuilder.putIfExists())
              .build());
    }

    // Act
    boolean ret = createJdbcCrudService(engine).mutate(puts, connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection)
        .prepareStatement(
            PLANNER_SETTINGS
                + "UPDATE \"ns\".\"tbl\" t1 SET \"v1\"=t2.\"p1\""
                + " FROM unnest(?,?,?) AS t2(\"p1\",\"p2\",\"p3\")"
                + " WHERE t1.\"p1\"=t2.\"p2\" AND t1.\"c1\"=t2.\"p3\"");
    verify(preparedStatement).execute();
    verify(preparedStatement, never()).executeBatch();
  }

  @Test
  public void
      mutate_withConditionalPutsWithIsNullCondition_whenUpdateAndDeleteWithArraysSupported_shouldExecuteBatch()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEnginePostgresql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});
    List<Put> puts = new ArrayList<>();
    for (String partitionKey : Arrays.asList("val1", "val2")) {
      puts.add(
          Put.newBuilder()
              .namespace(NAMESPACE)
              .table(TABLE)
              .partitionKey(Key.ofText("p1", partitionKey))
              .textValue("v1", "val")
              .condition(ConditionBuilder.putIf(ConditionBuilder.column("v1").isNullText()).build())
              .build());
    }

    // Act
    boolean ret = createJdbcCrudService(engine).mutate(puts, connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection)
        .prepareStatement("UPDATE \"ns\".\"tbl\" SET \"v1\"=? WHERE \"p1\"=? AND \"v1\" IS NULL");
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement, never()).execute();
  }

  @Test
  public void
      mutate_withConditionalDeletesWithIsNotNullCondition_whenUpdateAndDeleteWithArraysSupported_shouldExecuteBatch()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEnginePostgresql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});
    List<Delete> deletes = new ArrayList<>();
    for (String partitionKey : Arrays.asList("val1", "val2")) {
      deletes.add(
          Delete.newBuilder()
              .namespace(NAMESPACE)
              .table(TABLE)
              .partitionKey(Key.ofText("p1", partitionKey))
              .condition(
                  ConditionBuilder.deleteIf(ConditionBuilder.column("v1").isNotNullText()).build())
              .build());
    }

    // Act
    boolean ret = createJdbcCrudService(engine).mutate(deletes, connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection)
        .prepareStatement("DELETE FROM \"ns\".\"tbl\" WHERE \"p1\"=? AND \"v1\" IS NOT NULL");
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement, never()).execute();
  }

  @Test
  public void
      mutate_withDeleteIfExistsAndUnconditionalDelete_whenUpdateAndDeleteWithArraysSupported_shouldExecuteBatch()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEnginePostgresql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(prepareDeleteIfExists("val1"), prepareDelete("val2")), connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection).prepareStatement("DELETE FROM \"ns\".\"tbl\" WHERE \"p1\"=?");
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement, never()).execute();
  }

  @Test
  public void
      mutate_withOneConditionalMutationForEachSql_whenUpdateAndDeleteWithArraysSupported_shouldExecuteEachAlone()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEnginePostgresql();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeUpdate()).thenReturn(1);

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIfExists("val1"), prepareDeleteIfExists("val2")),
                connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection).prepareStatement("UPDATE \"ns\".\"tbl\" SET \"v1\"=? WHERE \"p1\"=?");
    verify(connection).prepareStatement("DELETE FROM \"ns\".\"tbl\" WHERE \"p1\"=?");
    verify(preparedStatement, times(2)).executeUpdate();
    verify(preparedStatement, never()).setArray(anyInt(), any());
  }

  @Test
  public void
      mutate_withMultipleConditionalPuts_whenMultiRowUpdateAndDeleteNotSupported_shouldExecuteBatch()
          throws Exception {
    // Arrange
    RdbEngineStrategy engine = new RdbEngineOracle();
    when(connection.prepareStatement(any())).thenReturn(preparedStatement);
    when(preparedStatement.executeBatch()).thenReturn(new int[] {1, 1});

    // Act
    boolean ret =
        createJdbcCrudService(engine)
            .mutate(
                Arrays.asList(preparePutIfExists("val1"), preparePutIfExists("val2")), connection);

    // Assert
    assertThat(ret).isTrue();
    verify(connection).prepareStatement("UPDATE \"ns\".\"tbl\" SET \"v1\"=? WHERE \"p1\"=?");
    verify(preparedStatement, times(2)).addBatch();
    verify(preparedStatement).executeBatch();
    verify(preparedStatement, never()).executeUpdate();
  }

  private JdbcCrudService createJdbcCrudService(RdbEngineStrategy engine) {
    return new JdbcCrudService(
        tableMetadataManager, operationChecker, engine, new QueryBuilder(engine), SCAN_FETCH_SIZE);
  }

  private Put preparePut(String partitionKey) {
    return Put.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("p1", partitionKey))
        .textValue("v1", "val")
        .build();
  }

  private Put preparePutIfNotExists(String partitionKey) {
    return Put.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("p1", partitionKey))
        .textValue("v1", "val")
        .condition(ConditionBuilder.putIfNotExists())
        .build();
  }

  private Put preparePutIfExists(String partitionKey) {
    return Put.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("p1", partitionKey))
        .textValue("v1", "val")
        .condition(ConditionBuilder.putIfExists())
        .build();
  }

  private Put preparePutIf(String partitionKey, String expectedValue) {
    return Put.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("p1", partitionKey))
        .textValue("v1", "val")
        .condition(
            ConditionBuilder.putIf(ConditionBuilder.column("v1").isEqualToText(expectedValue))
                .build())
        .build();
  }

  private Delete prepareDeleteIfExists(String partitionKey) {
    return Delete.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("p1", partitionKey))
        .condition(ConditionBuilder.deleteIfExists())
        .build();
  }

  private Delete prepareDeleteFor(String namespace, String table, String partitionKey) {
    return Delete.newBuilder()
        .namespace(namespace)
        .table(table)
        .partitionKey(Key.ofText("p1", partitionKey))
        .build();
  }

  private Delete prepareDelete(String partitionKey) {
    return Delete.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("p1", partitionKey))
        .build();
  }

  private Delete prepareDelete(String partitionKey, String clusteringKey) {
    return Delete.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("p1", partitionKey))
        .clusteringKey(Key.ofText("c1", clusteringKey))
        .build();
  }
}

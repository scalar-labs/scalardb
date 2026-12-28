package com.scalar.db.storage.jdbc.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

import com.scalar.db.api.ConditionBuilder;
import com.scalar.db.api.Delete;
import com.scalar.db.api.Put;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.DataType;
import com.scalar.db.io.Key;
import com.scalar.db.storage.jdbc.RdbEngine;
import com.scalar.db.storage.jdbc.RdbEngineStrategy;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

class MutationWithArraysQueryTest {

  private static final String NAMESPACE = "ns";
  private static final String TABLE = "tbl";
  private static final String PLANNER_SETTINGS =
      "SET LOCAL enable_hashjoin=off;SET LOCAL enable_mergejoin=off;SET LOCAL enable_seqscan=off;";
  private static final RdbEngineStrategy RDB_ENGINE =
      RdbEngine.createRdbEngineStrategy(RdbEngine.POSTGRESQL);
  private static final TableMetadata TABLE_METADATA =
      TableMetadata.newBuilder()
          .addColumn("pk", DataType.TEXT)
          .addColumn("ck", DataType.INT)
          .addColumn("v1", DataType.TEXT)
          .addColumn("v2", DataType.BIGINT)
          .addPartitionKey("pk")
          .addClusteringKey("ck")
          .build();
  private static final TableMetadata TABLE_METADATA_WITHOUT_CLUSTERING_KEY =
      TableMetadata.newBuilder()
          .addColumn("pk", DataType.TEXT)
          .addColumn("v1", DataType.TEXT)
          .addColumn("v2", DataType.BIGINT)
          .addPartitionKey("pk")
          .build();

  @Test
  void sql_PutIfGiven_ShouldReturnUpdateStatementTakingArraysOfValuesKeysAndConditions() {
    // Arrange Act
    MutationWithArraysQuery query =
        new MutationWithArraysQuery(
            RDB_ENGINE,
            TABLE_METADATA,
            Arrays.asList(
                preparePutIf("a", 1, "x", 10L, 5L), preparePutIf("b", 2, null, 20L, 15L)));

    // Assert
    assertThat(query.sql())
        .isEqualTo(
            PLANNER_SETTINGS
                + "UPDATE \"ns\".\"tbl\" t1 SET \"v1\"=t2.\"p1\",\"v2\"=t2.\"p2\""
                + " FROM unnest(?,?,?,?,?) AS t2(\"p1\",\"p2\",\"p3\",\"p4\",\"p5\")"
                + " WHERE t1.\"pk\"=t2.\"p3\" AND t1.\"ck\"=t2.\"p4\" AND t1.\"v2\">t2.\"p5\"");
  }

  @Test
  void sql_PutIfExistsWithoutValuesGiven_ShouldReturnUpdateStatementAssigningColumnToItself() {
    // Arrange Act
    MutationWithArraysQuery query =
        new MutationWithArraysQuery(
            RDB_ENGINE,
            TABLE_METADATA,
            Arrays.asList(
                preparePutIfExistsWithoutValues("a", 1), preparePutIfExistsWithoutValues("b", 2)));

    // Assert
    assertThat(query.sql())
        .isEqualTo(
            PLANNER_SETTINGS
                + "UPDATE \"ns\".\"tbl\" t1 SET \"v1\"=t1.\"v1\""
                + " FROM unnest(?,?) AS t2(\"p1\",\"p2\")"
                + " WHERE t1.\"pk\"=t2.\"p1\" AND t1.\"ck\"=t2.\"p2\"");
  }

  @Test
  void sql_DeleteIfGiven_ShouldReturnDeleteStatementTakingArraysOfKeysAndConditions() {
    // Arrange Act
    MutationWithArraysQuery query =
        new MutationWithArraysQuery(
            RDB_ENGINE,
            TABLE_METADATA_WITHOUT_CLUSTERING_KEY,
            Arrays.asList(prepareDeleteIf("a"), prepareDeleteIf("b")));

    // Assert
    assertThat(query.sql())
        .isEqualTo(
            PLANNER_SETTINGS
                + "DELETE FROM \"ns\".\"tbl\" t1"
                + " USING unnest(?,?,?,?,?,?) AS t2(\"p1\",\"p2\",\"p3\",\"p4\",\"p5\",\"p6\")"
                + " WHERE t1.\"pk\"=t2.\"p1\" AND t1.\"v1\"=t2.\"p2\" AND t1.\"v2\"<>t2.\"p3\""
                + " AND t1.\"v2\">=t2.\"p4\" AND t1.\"v2\"<t2.\"p5\" AND t1.\"v2\"<=t2.\"p6\"");
  }

  @Test
  void sql_DeleteIfExistsGiven_ShouldReturnDeleteStatementTakingArraysOfKeys() {
    // Arrange Act
    MutationWithArraysQuery query =
        new MutationWithArraysQuery(
            RDB_ENGINE,
            TABLE_METADATA,
            Arrays.asList(prepareDeleteIfExists("a", 1), prepareDeleteIfExists("b", 2)));

    // Assert
    assertThat(query.sql())
        .isEqualTo(
            PLANNER_SETTINGS
                + "DELETE FROM \"ns\".\"tbl\" t1 USING unnest(?,?) AS t2(\"p1\",\"p2\")"
                + " WHERE t1.\"pk\"=t2.\"p1\" AND t1.\"ck\"=t2.\"p2\"");
  }

  @Test
  void bind_PutIfGiven_ShouldBindArrayOfValuesOfEachParameterInOrderOfParameters()
      throws SQLException {
    // Arrange
    MutationWithArraysQuery query =
        new MutationWithArraysQuery(
            RDB_ENGINE,
            TABLE_METADATA,
            Arrays.asList(
                preparePutIf("a", 1, "x", 10L, 5L), preparePutIf("b", 2, null, 20L, 15L)));
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    Connection connection = mock(Connection.class);
    Array array = mock(Array.class);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(connection.createArrayOf(any(), any())).thenReturn(array);

    // Act
    query.bind(preparedStatement);

    // Assert
    InOrder inOrder = inOrder(connection, preparedStatement);
    inOrder.verify(connection).createArrayOf("varchar", new String[] {"x", null});
    inOrder.verify(preparedStatement).setArray(1, array);
    inOrder.verify(connection).createArrayOf("int8", new Long[] {10L, 20L});
    inOrder.verify(preparedStatement).setArray(2, array);
    inOrder.verify(connection).createArrayOf("varchar", new String[] {"a", "b"});
    inOrder.verify(preparedStatement).setArray(3, array);
    inOrder.verify(connection).createArrayOf("int4", new Integer[] {1, 2});
    inOrder.verify(preparedStatement).setArray(4, array);
    inOrder.verify(connection).createArrayOf("int8", new Long[] {5L, 15L});
    inOrder.verify(preparedStatement).setArray(5, array);
    inOrder.verifyNoMoreInteractions();
  }

  @Test
  void execute_ShouldReturnUpdateCountOfStatementAfterPlannerSettings() throws SQLException {
    // Arrange
    MutationWithArraysQuery query =
        new MutationWithArraysQuery(
            RDB_ENGINE,
            TABLE_METADATA,
            Arrays.asList(prepareDeleteIfExists("a", 1), prepareDeleteIfExists("b", 2)));
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    when(preparedStatement.getUpdateCount()).thenReturn(2);

    // Act
    int actual = query.execute(preparedStatement);

    // Assert
    assertThat(actual).isEqualTo(2);
    InOrder inOrder = inOrder(preparedStatement);
    inOrder.verify(preparedStatement).execute();
    inOrder.verify(preparedStatement, times(3)).getMoreResults();
    inOrder.verify(preparedStatement).getUpdateCount();
  }

  /** Returns a put that sets v1 and v2 if v2 is greater than the given value. */
  private static Put preparePutIf(
      String partitionKey, int clusteringKey, String v1, long v2, long v2Threshold) {
    return Put.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("pk", partitionKey))
        .clusteringKey(Key.ofInt("ck", clusteringKey))
        .textValue("v1", v1)
        .bigIntValue("v2", v2)
        .condition(
            ConditionBuilder.putIf(ConditionBuilder.column("v2").isGreaterThanBigInt(v2Threshold))
                .build())
        .build();
  }

  private static Put preparePutIfExistsWithoutValues(String partitionKey, int clusteringKey) {
    return Put.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("pk", partitionKey))
        .clusteringKey(Key.ofInt("ck", clusteringKey))
        .condition(ConditionBuilder.putIfExists())
        .build();
  }

  /** Returns a delete with a condition with comparison operators. */
  private static Delete prepareDeleteIf(String partitionKey) {
    return Delete.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("pk", partitionKey))
        .condition(
            ConditionBuilder.deleteIf(ConditionBuilder.column("v1").isEqualToText("x"))
                .and(ConditionBuilder.column("v2").isNotEqualToBigInt(1L))
                .and(ConditionBuilder.column("v2").isGreaterThanOrEqualToBigInt(2L))
                .and(ConditionBuilder.column("v2").isLessThanBigInt(3L))
                .and(ConditionBuilder.column("v2").isLessThanOrEqualToBigInt(4L))
                .build())
        .build();
  }

  private static Delete prepareDeleteIfExists(String partitionKey, int clusteringKey) {
    return Delete.newBuilder()
        .namespace(NAMESPACE)
        .table(TABLE)
        .partitionKey(Key.ofText("pk", partitionKey))
        .clusteringKey(Key.ofInt("ck", clusteringKey))
        .condition(ConditionBuilder.deleteIfExists())
        .build();
  }
}

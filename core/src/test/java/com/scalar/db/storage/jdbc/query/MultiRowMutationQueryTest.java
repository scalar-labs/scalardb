package com.scalar.db.storage.jdbc.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.InOrder;

class MultiRowMutationQueryTest {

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
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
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
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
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
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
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
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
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
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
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
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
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

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      names = {"MYSQL", "MARIADB"})
  void sql_PutIfGivenWithoutArrays_ShouldReturnUpdateStatementJoiningRowsOfValuesKeysAndConditions(
      RdbEngine rdbEngineType) {
    // Arrange
    RdbEngineStrategy rdbEngine = RdbEngine.createRdbEngineStrategy(rdbEngineType);

    // Act
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
            rdbEngine,
            TABLE_METADATA,
            Arrays.asList(
                preparePutIf("a", 1, "x", 10L, 5L), preparePutIf("b", 2, null, 20L, 15L)));

    // Assert
    assertThat(query.sql())
        .isEqualTo(
            "/*client prepare*/UPDATE (SELECT ? AS `p1`,? AS `p2`,? AS `p3`,? AS `p4`,? AS `p5`"
                + " UNION ALL SELECT ?,?,?,?,?) t2"
                + " STRAIGHT_JOIN `ns`.`tbl` t1 FORCE INDEX (PRIMARY)"
                + " ON t1.`pk`=t2.`p3` AND t1.`ck`=t2.`p4`"
                + " SET t1.`v1`=t2.`p1`,t1.`v2`=t2.`p2`"
                + " WHERE t1.`v2`>t2.`p5`");
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      names = {"MYSQL", "MARIADB"})
  void
      sql_PutIfExistsWithoutValuesGivenWithoutArrays_ShouldReturnUpdateStatementAssigningColumnToItself(
          RdbEngine rdbEngineType) {
    // Arrange
    RdbEngineStrategy rdbEngine = RdbEngine.createRdbEngineStrategy(rdbEngineType);

    // Act
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
            rdbEngine,
            TABLE_METADATA,
            Arrays.asList(
                preparePutIfExistsWithoutValues("a", 1), preparePutIfExistsWithoutValues("b", 2)));

    // Assert
    assertThat(query.sql())
        .isEqualTo(
            "/*client prepare*/UPDATE (SELECT ? AS `p1`,? AS `p2` UNION ALL SELECT ?,?) t2"
                + " STRAIGHT_JOIN `ns`.`tbl` t1 FORCE INDEX (PRIMARY)"
                + " ON t1.`pk`=t2.`p1` AND t1.`ck`=t2.`p2` SET t1.`v1`=t1.`v1`");
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      names = {"MYSQL", "MARIADB"})
  void
      sql_DeleteIfGivenWithoutArrays_ShouldReturnDeleteStatementJoiningRowsOfKeysAndConditionsByTableName(
          RdbEngine rdbEngineType) {
    // Arrange
    RdbEngineStrategy rdbEngine = RdbEngine.createRdbEngineStrategy(rdbEngineType);

    // Act
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
            rdbEngine,
            TABLE_METADATA_WITHOUT_CLUSTERING_KEY,
            Arrays.asList(prepareDeleteIf("a"), prepareDeleteIf("b")));

    // Assert
    assertThat(query.sql())
        .isEqualTo(
            "/*client prepare*/DELETE `ns`.`tbl` FROM"
                + " (SELECT ? AS `p1`,? AS `p2`,? AS `p3`,? AS `p4`,? AS `p5`,? AS `p6`"
                + " UNION ALL SELECT ?,?,?,?,?,?) t2"
                + " STRAIGHT_JOIN `ns`.`tbl` FORCE INDEX (PRIMARY)"
                + " ON `ns`.`tbl`.`pk`=t2.`p1`"
                + " WHERE `ns`.`tbl`.`v1`=t2.`p2` AND `ns`.`tbl`.`v2`<>t2.`p3`"
                + " AND `ns`.`tbl`.`v2`>=t2.`p4` AND `ns`.`tbl`.`v2`<t2.`p5`"
                + " AND `ns`.`tbl`.`v2`<=t2.`p6`");
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      names = {"MYSQL", "MARIADB"})
  void sql_DeleteIfExistsGivenWithoutArrays_ShouldReturnDeleteStatementWithoutWhereClause(
      RdbEngine rdbEngineType) {
    // Arrange
    RdbEngineStrategy rdbEngine = RdbEngine.createRdbEngineStrategy(rdbEngineType);

    // Act
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
            rdbEngine,
            TABLE_METADATA,
            Arrays.asList(prepareDeleteIfExists("a", 1), prepareDeleteIfExists("b", 2)));

    // Assert
    assertThat(query.sql())
        .isEqualTo(
            "/*client prepare*/DELETE `ns`.`tbl` FROM"
                + " (SELECT ? AS `p1`,? AS `p2` UNION ALL SELECT ?,?) t2"
                + " STRAIGHT_JOIN `ns`.`tbl` FORCE INDEX (PRIMARY)"
                + " ON `ns`.`tbl`.`pk`=t2.`p1` AND `ns`.`tbl`.`ck`=t2.`p2`");
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      names = {"MYSQL", "POSTGRESQL"})
  void sql_MutationsForTableNamedT2Given_ShouldGiveSourceAnotherAlias(RdbEngine rdbEngineType) {
    // Arrange
    RdbEngineStrategy rdbEngine = RdbEngine.createRdbEngineStrategy(rdbEngineType);

    // Act
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
            rdbEngine,
            TABLE_METADATA,
            Arrays.asList(
                prepareDeleteIfExists("T2", "a", 1), prepareDeleteIfExists("T2", "b", 2)));

    // Assert
    assertThat(query.sql()).contains("t3." + rdbEngine.enclose("p1")).doesNotContain("t2.");
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      names = {"MYSQL", "MARIADB"})
  void bind_PutIfGivenWithoutArrays_ShouldBindValuesOfEachRecordInOrderOfRows(
      RdbEngine rdbEngineType) throws SQLException {
    // Arrange
    RdbEngineStrategy rdbEngine = RdbEngine.createRdbEngineStrategy(rdbEngineType);
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
            rdbEngine,
            TABLE_METADATA,
            Arrays.asList(
                preparePutIf("a", 1, "x", 10L, 5L), preparePutIf("b", 2, null, 20L, 15L)));
    PreparedStatement preparedStatement = mock(PreparedStatement.class);

    // Act
    query.bind(preparedStatement);

    // Assert
    InOrder inOrder = inOrder(preparedStatement);
    inOrder.verify(preparedStatement).setString(1, "x");
    inOrder.verify(preparedStatement).setLong(2, 10L);
    inOrder.verify(preparedStatement).setString(3, "a");
    inOrder.verify(preparedStatement).setInt(4, 1);
    inOrder.verify(preparedStatement).setLong(5, 5L);
    inOrder.verify(preparedStatement).setNull(eq(6), anyInt());
    inOrder.verify(preparedStatement).setLong(7, 20L);
    inOrder.verify(preparedStatement).setString(8, "b");
    inOrder.verify(preparedStatement).setInt(9, 2);
    inOrder.verify(preparedStatement).setLong(10, 15L);
    inOrder.verifyNoMoreInteractions();
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      names = {"MYSQL", "MARIADB"})
  void execute_WithoutArrays_ShouldReturnUpdateCountOfStatement(RdbEngine rdbEngineType)
      throws SQLException {
    // Arrange
    RdbEngineStrategy rdbEngine = RdbEngine.createRdbEngineStrategy(rdbEngineType);
    MultiRowMutationQuery query =
        new MultiRowMutationQuery(
            rdbEngine,
            TABLE_METADATA,
            Arrays.asList(prepareDeleteIfExists("a", 1), prepareDeleteIfExists("b", 2)));
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    when(preparedStatement.executeUpdate()).thenReturn(2);

    // Act
    int actual = query.execute(preparedStatement);

    // Assert
    assertThat(actual).isEqualTo(2);
    InOrder inOrder = inOrder(preparedStatement);
    inOrder.verify(preparedStatement).executeUpdate();
    inOrder.verifyNoMoreInteractions();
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
    return prepareDeleteIfExists(TABLE, partitionKey, clusteringKey);
  }

  private static Delete prepareDeleteIfExists(
      String table, String partitionKey, int clusteringKey) {
    return Delete.newBuilder()
        .namespace(NAMESPACE)
        .table(table)
        .partitionKey(Key.ofText("pk", partitionKey))
        .clusteringKey(Key.ofInt("ck", clusteringKey))
        .condition(ConditionBuilder.deleteIfExists())
        .build();
  }
}

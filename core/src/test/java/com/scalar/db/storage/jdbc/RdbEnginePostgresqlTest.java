package com.scalar.db.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.scalar.db.api.Scan.Ordering.Order;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.BigIntColumn;
import com.scalar.db.io.BlobColumn;
import com.scalar.db.io.BooleanColumn;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.DateColumn;
import com.scalar.db.io.DoubleColumn;
import com.scalar.db.io.FloatColumn;
import com.scalar.db.io.IntColumn;
import com.scalar.db.io.TextColumn;
import com.scalar.db.io.TimeColumn;
import com.scalar.db.io.TimestampColumn;
import com.scalar.db.io.TimestampTZColumn;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class RdbEnginePostgresqlTest {

  @Test
  void createTableInternalSqlsAfterCreateTable_GivenSameClusteringOrders_ShouldNotCreateIndex() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addClusteringKey("ck1", Order.ASC)
            .addClusteringKey("ck2", Order.DESC)
            .addColumn("pk", DataType.INT)
            .addColumn("ck1", DataType.INT)
            .addColumn("ck2", DataType.INT)
            .build();

    // Act
    String[] sqls =
        rdbEngine.createTableInternalSqlsAfterCreateTable(
            false, "myschema", "mytable", metadata, false);

    // Assert
    assertThat(sqls).hasSize(0);
  }

  @Test
  void createTableInternalSqlsAfterCreateTable_GivenDifferentClusteringOrders_ShouldCreateIndex() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addClusteringKey("ck1", Order.ASC)
            .addClusteringKey("ck2", Order.DESC)
            .addColumn("pk", DataType.INT)
            .addColumn("ck1", DataType.INT)
            .addColumn("ck2", DataType.INT)
            .build();

    // Act
    String[] sqls =
        rdbEngine.createTableInternalSqlsAfterCreateTable(
            true, "myschema", "mytable", metadata, false);

    // Assert
    assertThat(sqls).hasSize(1);
    assertThat(sqls[0]).startsWith("CREATE UNIQUE INDEX ");
  }

  /**
   * The AWS Advanced JDBC Wrapper reports failover with SQLState 08001, 08S02, and 08007. These
   * must never be treated as conflicts. {@link com.scalar.db.storage.jdbc.JdbcDatabase} converts a
   * conflict into a {@code RetriableExecutionException}, which tells the caller the operation
   * definitely did not apply and is safe to retry. That guarantee does not hold for a failover,
   * where the outcome may be unknown or the write may already have been applied. Adding a failover
   * SQLState here would silently break the storage layer's safety.
   */
  @Test
  void isConflict_GivenFailoverSqlStates_ShouldReturnFalse() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();

    // Act
    // Assert
    assertThat(rdbEngine.isConflict(new SQLException("failover failed", "08001"))).isFalse();
    assertThat(rdbEngine.isConflict(new SQLException("communication link changed", "08S02")))
        .isFalse();
    assertThat(rdbEngine.isConflict(new SQLException("transaction resolution unknown", "08007")))
        .isFalse();
  }

  @Test
  void isConflict_GivenSerializationFailureOrDeadlock_ShouldReturnTrue() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();

    // Act
    // Assert
    assertThat(rdbEngine.isConflict(new SQLException("serialization failure", "40001"))).isTrue();
    assertThat(rdbEngine.isConflict(new SQLException("deadlock detected", "40P01"))).isTrue();
  }

  @Test
  void isConflict_GivenNullSqlState_ShouldReturnFalse() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();

    // Act
    // Assert
    assertThat(rdbEngine.isConflict(new SQLException("no sql state"))).isFalse();
  }

  @Test
  void getBinaryTextCollationClause_ForPostgresql_ShouldReturnCCollation() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();

    // Act
    String clause = rdbEngine.getBinaryTextCollationClause();

    // Assert
    assertThat(clause).isEqualTo("COLLATE \"C\"");
  }

  @Test
  void getBinaryTextCollationClause_ForYugabyte_ShouldReturnCCollation() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEngineYugabyte();

    // Act
    String clause = rdbEngine.getBinaryTextCollationClause();

    // Assert
    assertThat(clause).isEqualTo("COLLATE \"C\"");
  }

  @Test
  void getConnectionInitSql_ForPostgresql_ShouldTurnOffSynchronizedSequentialScans() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();

    // Act
    String sql = rdbEngine.getConnectionInitSql();

    // Assert
    assertThat(sql).isEqualTo("SET synchronize_seqscans = off");
  }

  @Test
  void getConnectionInitSql_ForYugabyte_ShouldTurnOffSynchronizedSequentialScans() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEngineYugabyte();

    // Act
    String sql = rdbEngine.getConnectionInitSql();

    // Assert
    assertThat(sql).isEqualTo("SET synchronize_seqscans = off");
  }

  @Test
  void getCollationClause_Default_ShouldReturnCollateDefault() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();

    // Act
    String clause = rdbEngine.getCollationClause(new TextColumnCollation("default", "UTF8"));

    // Assert
    assertThat(clause).isEqualTo("COLLATE \"default\"");
  }

  @Test
  void getCollationClause_SchemaQualifiedCollation_ShouldReturnItAsIs() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();

    // Act
    String clause =
        rdbEngine.getCollationClause(new TextColumnCollation("\"pg_catalog\".\"en_US\"", null));

    // Assert
    assertThat(clause).isEqualTo("COLLATE \"pg_catalog\".\"en_US\"");
  }

  @Test
  void getTextColumnCollations_ShouldReturnCollationCharsetAndResolvedDefaultByColumnName()
      throws SQLException {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();
    Connection connection = mock(Connection.class);
    PreparedStatement ps = mock(PreparedStatement.class);
    ResultSet rs = mock(ResultSet.class);
    when(connection.prepareStatement(anyString())).thenReturn(ps);
    when(ps.executeQuery()).thenReturn(rs);
    when(rs.next()).thenReturn(true, true, false);
    when(rs.getString(1)).thenReturn("c1", "c2");
    when(rs.getString(2)).thenReturn("default", "\"pg_catalog\".\"C\"");
    when(rs.getString(3)).thenReturn("UTF8", "UTF8");
    when(rs.getString(4)).thenReturn("libc:en_US.UTF-8", (String) null);

    // Act
    Map<String, TextColumnCollation> collations =
        rdbEngine.getTextColumnCollations(connection, "ns", "tbl");

    // Assert
    assertThat(collations)
        .containsOnly(
            entry("c1", new TextColumnCollation("default", "UTF8", "libc:en_US.UTF-8")),
            entry("c2", new TextColumnCollation("\"pg_catalog\".\"C\"", "UTF8", null)));
    verify(ps).setString(1, "ns");
    verify(ps).setString(2, "tbl");
  }

  @ParameterizedTest
  @ValueSource(strings = {"C", "POSIX", "ucs_basic", "pg_c_utf8", "pg_unicode_fast"})
  void classify_BinaryPgCatalogCollation_ShouldReturnCodePointOrder(String name) {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();
    TextColumnCollation collation =
        new TextColumnCollation("\"pg_catalog\".\"" + name + "\"", "UTF8");

    // Act
    TextColumnCollationKind actual = rdbEngine.classify(collation);

    // Assert
    assertThat(actual).isEqualTo(TextColumnCollationKind.CODE_POINT_ORDER);
  }

  @Test
  void classify_CollationNamedCInAnotherSchema_ShouldReturnOtherOrder() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();
    TextColumnCollation collation = new TextColumnCollation("\"app\".\"C\"", "UTF8");

    // Act
    TextColumnCollationKind actual = rdbEngine.classify(collation);

    // Assert
    assertThat(actual).isEqualTo(TextColumnCollationKind.OTHER_ORDER);
  }

  @ParameterizedTest
  @CsvSource({
    "libc:C,CODE_POINT_ORDER",
    "libc:POSIX,CODE_POINT_ORDER",
    "builtin:C,CODE_POINT_ORDER",
    "builtin:C.UTF-8,CODE_POINT_ORDER",
    "builtin:PG_UNICODE_FAST,CODE_POINT_ORDER",
    "libc:C.UTF-8,OTHER_ORDER",
    "libc:en_US.UTF-8,OTHER_ORDER",
    "icu:en-US,OTHER_ORDER"
  })
  void classify_DefaultCollation_ShouldFollowDatabaseCollation(
      String databaseCollation, TextColumnCollationKind expected) {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();
    TextColumnCollation collation = new TextColumnCollation("default", "UTF8", databaseCollation);

    // Act
    TextColumnCollationKind actual = rdbEngine.classify(collation);

    // Assert
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  void classify_Latin1_ShouldReturnPartialCharacterSet() {
    // Arrange
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();

    // Act
    TextColumnCollationKind actual =
        rdbEngine.classify(new TextColumnCollation("default", "LATIN1"));

    // Assert
    assertThat(actual).isEqualTo(TextColumnCollationKind.PARTIAL_CHARACTER_SET);
  }

  @Test
  void getDatabaseTextIssues_Latin1_ShouldReturnPartialCharacterSet() throws SQLException {
    // Arrange
    Connection connection = mock(Connection.class);
    Statement statement = mock(Statement.class);
    ResultSet rs = mock(ResultSet.class);
    when(connection.createStatement()).thenReturn(statement);
    when(statement.executeQuery(anyString())).thenReturn(rs);
    when(rs.next()).thenReturn(true);
    when(rs.getString(1)).thenReturn("LATIN1");
    RdbEngineStrategy rdbEngine = new RdbEnginePostgresql();

    // Act
    List<DatabaseTextIssue> actual = rdbEngine.getDatabaseTextIssues(connection);

    // Assert
    assertThat(actual)
        .containsExactly(
            new DatabaseTextIssue("LATIN1", DatabaseTextIssue.Kind.PARTIAL_CHARACTER_SET));
  }

  @ParameterizedTest
  @MethodSource("provideColumnsAndArrayElementsOfTypesOtherThanText")
  void bindArrayToPreparedStatement_GivenColumnsOfTypeOtherThanText_ShouldBindArrayOfTheType(
      List<Column<?>> columns, String typeName, Object[] elements) throws SQLException {
    // Arrange
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    Connection connection = mock(Connection.class);
    Array array = mock(Array.class);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(connection.createArrayOf(eq(typeName), any())).thenReturn(array);
    ArgumentCaptor<Object[]> elementsCaptor = ArgumentCaptor.forClass(Object[].class);

    // Act
    new RdbEnginePostgresql().bindArrayToPreparedStatement(preparedStatement, 3, columns);

    // Assert
    verify(connection).createArrayOf(eq(typeName), elementsCaptor.capture());
    assertThat(elementsCaptor.getValue()).hasSameClassAs(elements).isEqualTo(elements);
    verify(preparedStatement).setArray(3, array);
  }

  private static Stream<Arguments> provideColumnsAndArrayElementsOfTypesOtherThanText() {
    return Stream.of(
        Arguments.of(
            Arrays.asList(BooleanColumn.of("c", true), BooleanColumn.of("c", false)),
            "bool",
            new Boolean[] {true, false}),
        Arguments.of(
            Arrays.asList(IntColumn.of("c", 1), IntColumn.of("c", 2)),
            "int4",
            new Integer[] {1, 2}),
        Arguments.of(
            Arrays.asList(BigIntColumn.of("c", 1L), BigIntColumn.of("c", 2L)),
            "int8",
            new Long[] {1L, 2L}),
        Arguments.of(
            Arrays.asList(FloatColumn.of("c", -0.0f), FloatColumn.of("c", Float.NaN)),
            "float4",
            new Float[] {-0.0f, Float.NaN}),
        Arguments.of(
            Arrays.asList(DoubleColumn.of("c", -0.0), DoubleColumn.of("c", Double.NaN)),
            "float8",
            new Double[] {-0.0, Double.NaN}),
        Arguments.of(
            Arrays.asList(
                BlobColumn.of("c", new byte[] {0}), BlobColumn.of("c", new byte[] {1, 2})),
            "bytea",
            new byte[][] {{0}, {1, 2}}),
        Arguments.of(
            Arrays.asList(
                DateColumn.of("c", LocalDate.of(1582, 10, 10)),
                DateColumn.of("c", LocalDate.of(2026, 12, 19))),
            "date",
            new Object[] {LocalDate.of(1582, 10, 10), LocalDate.of(2026, 12, 19)}),
        Arguments.of(
            Arrays.asList(
                TimeColumn.of("c", LocalTime.of(0, 0)),
                TimeColumn.of("c", LocalTime.of(12, 34, 56, 123_456_000))),
            "time",
            new Object[] {LocalTime.of(0, 0), LocalTime.of(12, 34, 56, 123_456_000)}),
        Arguments.of(
            Arrays.asList(
                TimestampColumn.of("c", LocalDateTime.of(1000, 1, 1, 0, 0)),
                TimestampColumn.of("c", LocalDateTime.of(2026, 12, 19, 12, 34, 56, 789_000_000))),
            "timestamp",
            new Object[] {
              LocalDateTime.of(1000, 1, 1, 0, 0),
              LocalDateTime.of(2026, 12, 19, 12, 34, 56, 789_000_000)
            }),
        Arguments.of(
            Arrays.asList(
                TimestampTZColumn.of("c", Instant.parse("1000-01-01T00:00:00Z")),
                TimestampTZColumn.of("c", Instant.parse("2026-12-19T12:34:56.789Z"))),
            "timestamptz",
            new Object[] {
              OffsetDateTime.of(1000, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC),
              OffsetDateTime.of(2026, 12, 19, 12, 34, 56, 789_000_000, ZoneOffset.UTC)
            }));
  }

  @Test
  void bindArrayToPreparedStatement_GivenTextColumns_ShouldBindQuotedElementsWithoutType()
      throws SQLException {
    // Arrange
    PreparedStatement preparedStatement = mock(PreparedStatement.class);

    // Act
    new RdbEnginePostgresql()
        .bindArrayToPreparedStatement(
            preparedStatement,
            3,
            Arrays.asList(
                TextColumn.of("c", "a,b"),
                TextColumn.of("c", ""),
                TextColumn.of("c", "NULL"),
                TextColumn.of("c", "\"{\\}")));

    // Assert
    verify(preparedStatement).setObject(3, "{\"a,b\",\"\",\"NULL\",\"\\\"{\\\\}\"}", Types.OTHER);
  }

  @ParameterizedTest
  @CsvSource({
    "jdbc:postgresql://localhost:5432/test, true",
    "jdbc:postgresql://localhost:5432/test?stringtype=varchar, true",
    "jdbc:postgresql://localhost:5432/test?ssl=true, true",
    "jdbc:postgresql://localhost:5432/test?stringtype=unspecified, false",
    "jdbc:postgresql://localhost:5432/test?ssl=true&stringtype=UNSPECIFIED, false",
    "jdbc:postgresql://localhost:5432/test?preferQueryMode=extended, true",
    "jdbc:postgresql://localhost:5432/test?preferQueryMode=simple, false",
    "jdbc:postgresql://localhost:5432/test?preferQueryMode=simple&stringtype=varchar, false",
    "jdbc:yugabytedb://localhost:5433/test?stringtype=unspecified, false",
    "jdbc:yugabytedb://localhost:5433/test?preferQueryMode=simple, false"
  })
  void supportsInsertWithArrays_GivenJdbcUrl_ShouldReturnFalseOnlyIfArraysCannotBeUsed(
      String jdbcUrl, boolean expected) {
    // Arrange
    JdbcConfig config = mock(JdbcConfig.class);
    when(config.getJdbcUrl()).thenReturn(jdbcUrl);

    // Act Assert
    assertThat(new RdbEnginePostgresql(config).supportsInsertWithArrays()).isEqualTo(expected);
    assertThat(new RdbEngineYugabyte(config).supportsInsertWithArrays()).isEqualTo(expected);
  }

  @ParameterizedTest
  @CsvSource({
    "jdbc:postgresql://localhost:5432/test, true",
    "jdbc:postgresql://localhost:5432/test?stringtype=unspecified, false",
    "jdbc:postgresql://localhost:5432/test?preferQueryMode=simple, false"
  })
  void supportsUpdateAndDeleteWithArrays_GivenJdbcUrl_ShouldReturnFalseOnlyIfArraysCannotBeUsed(
      String jdbcUrl, boolean expected) {
    // Arrange
    JdbcConfig config = mock(JdbcConfig.class);
    when(config.getJdbcUrl()).thenReturn(jdbcUrl);

    // Act Assert
    assertThat(new RdbEnginePostgresql(config).supportsUpdateAndDeleteWithArrays())
        .isEqualTo(expected);
  }

  @Test
  void supportsUpdateAndDeleteWithArrays_Yugabyte_ShouldReturnFalse() {
    assertThat(new RdbEngineYugabyte().supportsUpdateAndDeleteWithArrays()).isFalse();
  }

  @ParameterizedTest
  @MethodSource("provideColumnsWithNullAndArrayElements")
  void bindArrayForMutationsToPreparedStatement_GivenColumnsWithNull_ShouldBindArrayWithNullElement(
      List<Column<?>> columns, String typeName, Object[] elements) throws SQLException {
    // Arrange
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    Connection connection = mock(Connection.class);
    Array array = mock(Array.class);
    when(preparedStatement.getConnection()).thenReturn(connection);
    when(connection.createArrayOf(eq(typeName), any())).thenReturn(array);
    ArgumentCaptor<Object[]> elementsCaptor = ArgumentCaptor.forClass(Object[].class);

    // Act
    new RdbEnginePostgresql()
        .bindArrayForMutationsToPreparedStatement(preparedStatement, 3, columns);

    // Assert
    verify(connection).createArrayOf(eq(typeName), elementsCaptor.capture());
    assertThat(elementsCaptor.getValue()).hasSameClassAs(elements).isEqualTo(elements);
    verify(preparedStatement).setArray(3, array);
  }

  private static Stream<Arguments> provideColumnsWithNullAndArrayElements() {
    return Stream.of(
        Arguments.of(
            Arrays.asList(BooleanColumn.of("c", true), BooleanColumn.ofNull("c")),
            "bool",
            new Boolean[] {true, null}),
        Arguments.of(
            Arrays.asList(IntColumn.of("c", 1), IntColumn.ofNull("c")),
            "int4",
            new Integer[] {1, null}),
        Arguments.of(
            Arrays.asList(BigIntColumn.of("c", 1L), BigIntColumn.ofNull("c")),
            "int8",
            new Long[] {1L, null}),
        Arguments.of(
            Arrays.asList(FloatColumn.of("c", 1.0f), FloatColumn.ofNull("c")),
            "float4",
            new Float[] {1.0f, null}),
        Arguments.of(
            Arrays.asList(DoubleColumn.of("c", 1.0), DoubleColumn.ofNull("c")),
            "float8",
            new Double[] {1.0, null}),
        Arguments.of(
            Arrays.asList(TextColumn.of("c", "NULL"), TextColumn.ofNull("c")),
            "varchar",
            new String[] {"NULL", null}),
        Arguments.of(
            Arrays.asList(BlobColumn.of("c", new byte[] {1, 2}), BlobColumn.ofNull("c")),
            "bytea",
            new byte[][] {{1, 2}, null}),
        Arguments.of(
            Arrays.asList(DateColumn.of("c", LocalDate.of(2026, 12, 22)), DateColumn.ofNull("c")),
            "date",
            new Object[] {LocalDate.of(2026, 12, 22), null}),
        Arguments.of(
            Arrays.asList(TimeColumn.of("c", LocalTime.of(12, 34)), TimeColumn.ofNull("c")),
            "time",
            new Object[] {LocalTime.of(12, 34), null}),
        Arguments.of(
            Arrays.asList(
                TimestampColumn.of("c", LocalDateTime.of(2026, 12, 22, 12, 34)),
                TimestampColumn.ofNull("c")),
            "timestamp",
            new Object[] {LocalDateTime.of(2026, 12, 22, 12, 34), null}),
        Arguments.of(
            Arrays.asList(
                TimestampTZColumn.of("c", Instant.parse("2026-12-22T12:34:00Z")),
                TimestampTZColumn.ofNull("c")),
            "timestamptz",
            new Object[] {OffsetDateTime.of(2026, 12, 22, 12, 34, 0, 0, ZoneOffset.UTC), null}));
  }
}

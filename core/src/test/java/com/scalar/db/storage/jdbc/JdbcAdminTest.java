package com.scalar.db.storage.jdbc;

import static com.scalar.db.storage.jdbc.JdbcAdmin.JDBC_COL_COLUMN_NAME;
import static com.scalar.db.storage.jdbc.JdbcAdmin.JDBC_COL_COLUMN_SIZE;
import static com.scalar.db.storage.jdbc.JdbcAdmin.JDBC_COL_DATA_TYPE;
import static com.scalar.db.storage.jdbc.JdbcAdmin.JDBC_COL_DECIMAL_DIGITS;
import static com.scalar.db.storage.jdbc.JdbcAdmin.JDBC_COL_IS_AUTOINCREMENT;
import static com.scalar.db.storage.jdbc.JdbcAdmin.JDBC_COL_IS_GENERATEDCOLUMN;
import static com.scalar.db.storage.jdbc.JdbcAdmin.JDBC_COL_KEY_SEQ;
import static com.scalar.db.storage.jdbc.JdbcAdmin.JDBC_COL_TYPE_NAME;
import static com.scalar.db.storage.jdbc.JdbcAdmin.hasDifferentClusteringOrders;
import static com.scalar.db.util.ScalarDbUtils.getFullTableName;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.description;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.rpc.Code;
import com.scalar.db.api.Scan.Ordering.Order;
import com.scalar.db.api.StorageInfo;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.api.VirtualTableInfo;
import com.scalar.db.api.VirtualTableJoinType;
import com.scalar.db.common.CoreError;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.io.DataType;
import com.zaxxer.hikari.HikariDataSource;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.EnumSource.Mode;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.MockitoAnnotations;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;

public class JdbcAdminTest {

  private static final String METADATA_SCHEMA = "scalardb";
  private static final String NAMESPACE = "namespace";
  private static final String TABLE = "table";
  private static final ImmutableMap<RdbEngine, RdbEngineStrategy> RDB_ENGINES =
      ImmutableMap.<RdbEngine, RdbEngineStrategy>builder()
          .put(RdbEngine.MYSQL, new RdbEngineMysql())
          .put(RdbEngine.ORACLE, new RdbEngineOracle())
          .put(RdbEngine.POSTGRESQL, new RdbEnginePostgresql())
          .put(RdbEngine.SQL_SERVER, new RdbEngineSqlServer())
          .put(RdbEngine.SQLITE, new RdbEngineSqlite())
          .put(RdbEngine.YUGABYTE, new RdbEngineYugabyte())
          .put(RdbEngine.MARIADB, new RdbEngineMariaDB())
          .put(RdbEngine.DB2, new RdbEngineDb2())
          .put(RdbEngine.SPANNER, new RdbEngineSpanner())
          .build();

  @Mock private HikariDataSource dataSource;
  @Mock private Connection connection;
  @Mock private PreparedStatement catalogStatement;
  @Mock private JdbcConfig config;
  @Mock private TableMetadataService tableMetadataService;
  @Mock private NamespaceMetadataService namespaceMetadataService;
  @Mock private VirtualTableMetadataService virtualTableMetadataService;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();

    // Arrange
    when(config.getMetadataSchema()).thenReturn(METADATA_SCHEMA);
    when(config.isColumnCollationEnabled()).thenReturn(true);
  }

  private JdbcAdmin createJdbcAdminFor(RdbEngine rdbEngine) {
    // Arrange
    RdbEngineStrategy st = RdbEngine.createRdbEngineStrategy(rdbEngine);
    try (MockedStatic<RdbEngineFactory> mocked = mockStatic(RdbEngineFactory.class)) {
      mocked.when(() -> RdbEngineFactory.create(any(JdbcConfig.class))).thenReturn(st);
      return new JdbcAdmin(dataSource, config, virtualTableMetadataService, false);
    }
  }

  /**
   * Verifies that the connection was set to read-only, unless the engine overrides {@link
   * RdbEngineStrategy#setConnectionToReadOnly(Connection, boolean)} to do nothing. SQLite does not
   * support read-only mode, and the MySQL family does not benefit from it, cf. {@link
   * RdbEngineMysql#setConnectionToReadOnly(Connection, boolean)}.
   */
  private void verifyConnectionSetToReadOnly(Connection connection, RdbEngine rdbEngine)
      throws SQLException {
    switch (rdbEngine) {
      case SQLITE:
      case MYSQL:
      case MARIADB:
        verify(connection, never()).setReadOnly(anyBoolean());
        break;
      default:
        verify(connection).setReadOnly(true);
    }
  }

  // Only the engines that read the catalog need the stub. The others run their real strategy.
  private JdbcAdmin createJdbcAdminWithoutCatalogCollations(RdbEngine rdbEngine) {
    RdbEngineStrategy strategy = RdbEngine.createRdbEngineStrategy(rdbEngine);
    if (strategy instanceof RdbEngineMysql || strategy instanceof RdbEnginePostgresql) {
      strategy = spy(strategy);
      doReturn(null).when(strategy).textColumnCollationSql();
    }
    return createJdbcAdminFor(strategy);
  }

  private JdbcAdmin createJdbcAdminFor(RdbEngineStrategy rdbEngineStrategy) {
    // Arrange
    try (MockedStatic<RdbEngineFactory> mocked = mockStatic(RdbEngineFactory.class)) {
      mocked
          .when(() -> RdbEngineFactory.create(any(JdbcConfig.class)))
          .thenReturn(rdbEngineStrategy);
      return new JdbcAdmin(dataSource, config, virtualTableMetadataService, false);
    }
  }

  private JdbcAdmin createJdbcAdmin() {
    // Arrange
    RdbEngineStrategy st = RdbEngine.createRdbEngineStrategy(RdbEngine.MYSQL);
    try (MockedStatic<RdbEngineFactory> mocked = mockStatic(RdbEngineFactory.class)) {
      mocked.when(() -> RdbEngineFactory.create(any(JdbcConfig.class))).thenReturn(st);
      return new JdbcAdmin(
          dataSource,
          config,
          tableMetadataService,
          namespaceMetadataService,
          virtualTableMetadataService,
          false);
    }
  }

  private JdbcAdmin createJdbcAdminWithMetadataServicesFor(RdbEngineStrategy rdbEngineStrategy) {
    try (MockedStatic<RdbEngineFactory> mocked = mockStatic(RdbEngineFactory.class)) {
      mocked
          .when(() -> RdbEngineFactory.create(any(JdbcConfig.class)))
          .thenReturn(rdbEngineStrategy);
      return new JdbcAdmin(
          dataSource,
          config,
          tableMetadataService,
          namespaceMetadataService,
          virtualTableMetadataService,
          false);
    }
  }

  private void mockEmptyCatalogQueries() throws SQLException {
    PreparedStatement catalogStatement = mock(PreparedStatement.class);
    when(catalogStatement.executeQuery()).thenReturn(mock(ResultSet.class));
    when(connection.prepareStatement(anyString())).thenReturn(catalogStatement);
  }

  private ResultSet mockResultSet(SelectAllFromMetadataTableResultSetMocker.Row... rows)
      throws SQLException {
    ResultSet resultSet = mock(ResultSet.class);
    // Everytime the ResultSet.next() method will be called, the ResultSet.getXXX methods call be
    // mocked to return the current row data
    doAnswer(new SelectAllFromMetadataTableResultSetMocker(Arrays.asList(rows)))
        .when(resultSet)
        .next();
    return resultSet;
  }

  private ResultSet mockResultSet(SelectFullTableNameFromMetadataTableResultSetMocker.Row... rows)
      throws SQLException {
    ResultSet resultSet = mock(ResultSet.class);
    // Everytime the ResultSet.next() method will be called, the ResultSet.getXXX methods call be
    // mocked to return the current row data
    doAnswer(new SelectFullTableNameFromMetadataTableResultSetMocker(Arrays.asList(rows)))
        .when(resultSet)
        .next();
    return resultSet;
  }

  private ResultSet mockResultSet(SelectNamespaceNameFromNamespaceTableResultSetMocker.Row... rows)
      throws SQLException {
    ResultSet resultSet = mock(ResultSet.class);
    // Everytime the ResultSet.next() method will be called, the ResultSet.getXXX methods call be
    // mocked to return the current row data
    doAnswer(new SelectNamespaceNameFromNamespaceTableResultSetMocker(Arrays.asList(rows)))
        .when(resultSet)
        .next();
    return resultSet;
  }

  @Test
  public void getTableMetadata_forMysql_ShouldReturnTableMetadata()
      throws SQLException, ExecutionException {
    getTableMetadata_forX_ShouldReturnTableMetadata(
        RdbEngine.MYSQL,
        "SELECT `column_name`,`data_type`,`key_type`,`clustering_order`,`indexed` FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name`=? ORDER BY `ordinal_position` ASC");
  }

  @Test
  public void getTableMetadata_forPostgresql_ShouldReturnTableMetadata()
      throws SQLException, ExecutionException {
    getTableMetadata_forX_ShouldReturnTableMetadata(
        RdbEngine.POSTGRESQL,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC");
  }

  @Test
  public void getTableMetadata_forSqlServer_ShouldReturnTableMetadata()
      throws SQLException, ExecutionException {
    getTableMetadata_forX_ShouldReturnTableMetadata(
        RdbEngine.SQL_SERVER,
        "SELECT [column_name],[data_type],[key_type],[clustering_order],[indexed] FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name]=? ORDER BY [ordinal_position] ASC");
  }

  @Test
  public void getTableMetadata_forOracle_ShouldReturnTableMetadata()
      throws SQLException, ExecutionException {
    getTableMetadata_forX_ShouldReturnTableMetadata(
        RdbEngine.ORACLE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC");
  }

  @Test
  public void getTableMetadata_forSqlite_ShouldReturnTableMetadata()
      throws SQLException, ExecutionException {
    getTableMetadata_forX_ShouldReturnTableMetadata(
        RdbEngine.SQLITE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC");
  }

  @Test
  public void getTableMetadata_forDb2_ShouldReturnTableMetadata()
      throws SQLException, ExecutionException {
    getTableMetadata_forX_ShouldReturnTableMetadata(
        RdbEngine.DB2,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC");
  }

  @Test
  public void getTableMetadata_forSpanner_ShouldReturnTableMetadata()
      throws SQLException, ExecutionException {
    getTableMetadata_forX_ShouldReturnTableMetadata(
        RdbEngine.SPANNER,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC");
  }

  private void getTableMetadata_forX_ShouldReturnTableMetadata(
      RdbEngine rdbEngine, String expectedSelectStatements)
      throws ExecutionException, SQLException {
    // Arrange
    String namespace = "ns";
    String table = "table";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c3", DataType.BOOLEAN.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.TEXT.toString(), "CLUSTERING", Order.DESC.toString(), false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c4", DataType.BLOB.toString(), "CLUSTERING", Order.ASC.toString(), true),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c2", DataType.BIGINT.toString(), null, null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c5", DataType.INT.toString(), null, null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c6", DataType.DOUBLE.toString(), null, null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c7", DataType.FLOAT.toString(), null, null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c8", DataType.DATE.toString(), null, null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c9", DataType.TIME.toString(), null, null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c10", DataType.TIMESTAMP.toString(), null, null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c11", DataType.TIMESTAMPTZ.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    when(dataSource.getConnection()).thenReturn(connection);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    TableMetadata actualMetadata = admin.getTableMetadata(namespace, table);

    // Assert
    TableMetadata expectedMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("c3")
            .addClusteringKey("c1", Order.DESC)
            .addClusteringKey("c4", Order.ASC)
            .addColumn("c1", DataType.TEXT)
            .addColumn("c2", DataType.BIGINT)
            .addColumn("c3", DataType.BOOLEAN)
            .addColumn("c4", DataType.BLOB)
            .addColumn("c5", DataType.INT)
            .addColumn("c6", DataType.DOUBLE)
            .addColumn("c7", DataType.FLOAT)
            .addColumn("c8", DataType.DATE)
            .addColumn("c9", DataType.TIME)
            .addColumn("c10", DataType.TIMESTAMP)
            .addColumn("c11", DataType.TIMESTAMPTZ)
            .addSecondaryIndex("c4")
            .build();
    assertThat(actualMetadata).isEqualTo(expectedMetadata);
    verifyConnectionSetToReadOnly(connection, rdbEngine);
    verify(connection).prepareStatement(expectedSelectStatements);
  }

  @Test
  public void getTableMetadata_MetadataSchemaNotExistsForX_ShouldReturnNull()
      throws SQLException, ExecutionException {
    for (RdbEngine rdbEngine : RDB_ENGINES.keySet()) {
      getTableMetadata_MetadataTableNotExistsForX_ShouldReturnNull(rdbEngine);
    }
  }

  private void getTableMetadata_MetadataTableNotExistsForX_ShouldReturnNull(RdbEngine rdbEngine)
      throws SQLException, ExecutionException {
    // Arrange
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    Connection connection = mock(Connection.class);
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);

    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(checkPreparedStatement);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(false);

    // Act
    TableMetadata actual = admin.getTableMetadata("my_ns", "my_tbl");

    // Assert
    assertThat(actual).isNull();
  }

  @Test
  public void getTableMetadata_VirtualTableExists_ShouldReturnMergedTableMetadata()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";

    when(dataSource.getConnection()).thenReturn(connection);

    // Mock tableMetadataService to return null (not a regular table)
    when(tableMetadataService.getTableMetadata(any(Connection.class), eq(namespace), eq(table)))
        .thenReturn(null);

    // Mock virtualTableMetadataService to return virtual table info
    VirtualTableInfo virtualTableInfo = mock(VirtualTableInfo.class);
    when(virtualTableInfo.getNamespaceName()).thenReturn(namespace);
    when(virtualTableInfo.getTableName()).thenReturn(table);
    when(virtualTableInfo.getLeftSourceNamespaceName()).thenReturn(leftSourceNamespace);
    when(virtualTableInfo.getLeftSourceTableName()).thenReturn(leftSourceTable);
    when(virtualTableInfo.getRightSourceNamespaceName()).thenReturn(rightSourceNamespace);
    when(virtualTableInfo.getRightSourceTableName()).thenReturn(rightSourceTable);
    when(virtualTableInfo.getJoinType()).thenReturn(VirtualTableJoinType.INNER);

    when(virtualTableMetadataService.getVirtualTableInfo(
            any(Connection.class), eq(namespace), eq(table)))
        .thenReturn(virtualTableInfo);

    // Mock source table metadata
    TableMetadata leftSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addPartitionKey("pk2")
            .addClusteringKey("ck1", Order.ASC)
            .addClusteringKey("ck2", Order.DESC)
            .addColumn("pk1", DataType.INT)
            .addColumn("pk2", DataType.TEXT)
            .addColumn("ck1", DataType.BIGINT)
            .addColumn("ck2", DataType.TEXT)
            .addColumn("col1", DataType.BOOLEAN)
            .addColumn("col2", DataType.DOUBLE)
            .addColumn("col3", DataType.BLOB)
            .addSecondaryIndex("ck1")
            .addSecondaryIndex("col1")
            .addSecondaryIndex("col2")
            .build();

    TableMetadata rightSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addPartitionKey("pk2")
            .addClusteringKey("ck1", Order.ASC)
            .addClusteringKey("ck2", Order.DESC)
            .addColumn("pk1", DataType.INT)
            .addColumn("pk2", DataType.TEXT)
            .addColumn("ck1", DataType.BIGINT)
            .addColumn("ck2", DataType.TEXT)
            .addColumn("col4", DataType.FLOAT)
            .addColumn("col5", DataType.DATE)
            .addColumn("col6", DataType.TIMESTAMP)
            .addSecondaryIndex("ck2")
            .addSecondaryIndex("col4")
            .build();

    when(tableMetadataService.getTableMetadata(
            any(Connection.class), eq(leftSourceNamespace), eq(leftSourceTable)))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataService.getTableMetadata(
            any(Connection.class), eq(rightSourceNamespace), eq(rightSourceTable)))
        .thenReturn(rightSourceTableMetadata);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    TableMetadata result = admin.getTableMetadata(namespace, table);

    // Assert
    assertThat(result).isNotNull();
    assertThat(result.getPartitionKeyNames()).containsExactly("pk1", "pk2");
    assertThat(result.getClusteringKeyNames()).containsExactly("ck1", "ck2");
    assertThat(result.getClusteringOrder("ck1")).isEqualTo(Order.ASC);
    assertThat(result.getClusteringOrder("ck2")).isEqualTo(Order.DESC);
    assertThat(result.getColumnNames())
        .containsExactlyInAnyOrder(
            "pk1", "pk2", "ck1", "ck2", "col1", "col2", "col3", "col4", "col5", "col6");
    assertThat(result.getColumnDataType("pk1")).isEqualTo(DataType.INT);
    assertThat(result.getColumnDataType("pk2")).isEqualTo(DataType.TEXT);
    assertThat(result.getColumnDataType("ck1")).isEqualTo(DataType.BIGINT);
    assertThat(result.getColumnDataType("ck2")).isEqualTo(DataType.TEXT);
    assertThat(result.getColumnDataType("col1")).isEqualTo(DataType.BOOLEAN);
    assertThat(result.getColumnDataType("col2")).isEqualTo(DataType.DOUBLE);
    assertThat(result.getColumnDataType("col3")).isEqualTo(DataType.BLOB);
    assertThat(result.getColumnDataType("col4")).isEqualTo(DataType.FLOAT);
    assertThat(result.getColumnDataType("col5")).isEqualTo(DataType.DATE);
    assertThat(result.getColumnDataType("col6")).isEqualTo(DataType.TIMESTAMP);
    assertThat(result.getSecondaryIndexNames())
        .containsExactlyInAnyOrder("ck1", "ck2", "col1", "col2", "col4");
  }

  @Test
  public void createNamespace_forMysql_shouldExecuteCreateNamespaceStatement()
      throws ExecutionException, SQLException {
    createNamespace_forX_shouldExecuteCreateNamespaceStatement(
        RdbEngine.MYSQL,
        Collections.singletonList("CREATE SCHEMA `my_ns`"),
        Collections.singletonList("CREATE SCHEMA IF NOT EXISTS `" + METADATA_SCHEMA + "`"),
        "SELECT 1 FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
        "CREATE TABLE IF NOT EXISTS `"
            + METADATA_SCHEMA
            + "`.`namespaces`(`namespace_name` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin, PRIMARY KEY (`namespace_name`))",
        "INSERT INTO `" + METADATA_SCHEMA + "`.`namespaces` VALUES (?)");
  }

  @Test
  public void createNamespace_forPostgresql_shouldExecuteCreateNamespaceStatement()
      throws ExecutionException, SQLException {
    createNamespace_forX_shouldExecuteCreateNamespaceStatement(
        RdbEngine.POSTGRESQL,
        Collections.singletonList("CREATE SCHEMA \"my_ns\""),
        Collections.singletonList("CREATE SCHEMA IF NOT EXISTS \"" + METADATA_SCHEMA + "\""),
        "SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR(128) COLLATE \"C\", PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void createNamespace_forSqlServer_shouldExecuteCreateNamespaceStatement()
      throws ExecutionException, SQLException {
    createNamespace_forX_shouldExecuteCreateNamespaceStatement(
        RdbEngine.SQL_SERVER,
        Collections.singletonList("CREATE SCHEMA [my_ns]"),
        Collections.singletonList("CREATE SCHEMA [" + METADATA_SCHEMA + "]"),
        "SELECT 1 FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
        "CREATE TABLE ["
            + METADATA_SCHEMA
            + "].[namespaces]([namespace_name] VARCHAR(128) COLLATE Latin1_General_100_BIN2_UTF8, PRIMARY KEY ([namespace_name]))",
        "INSERT INTO [" + METADATA_SCHEMA + "].[namespaces] VALUES (?)");
  }

  @Test
  public void createNamespace_forOracle_shouldExecuteCreateNamespaceStatement()
      throws ExecutionException, SQLException {
    createNamespace_forX_shouldExecuteCreateNamespaceStatement(
        RdbEngine.ORACLE,
        Arrays.asList(
            "CREATE USER \"my_ns\" IDENTIFIED BY \"Oracle1234!@#$\"",
            "ALTER USER \"my_ns\" quota unlimited on USERS"),
        Arrays.asList(
            "CREATE USER \"" + METADATA_SCHEMA + "\" IDENTIFIED BY \"Oracle1234!@#$\"",
            "ALTER USER \"" + METADATA_SCHEMA + "\" quota unlimited on USERS"),
        "SELECT 1 FROM ALL_TABLES WHERE OWNER = ? AND TABLE_NAME = ?",
        "CREATE TABLE \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR2(128) COLLATE BINARY, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void createNamespace_forSqlite_shouldExecuteCreateNamespaceStatement()
      throws SQLException, ExecutionException {
    createNamespace_forX_shouldExecuteCreateNamespaceStatement(
        RdbEngine.SQLITE,
        Collections.emptyList(),
        Collections.emptyList(),
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "$namespaces\"(\"namespace_name\" TEXT COLLATE BINARY, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "$namespaces\" VALUES (?)");
  }

  @Test
  public void createNamespace_forDb2_shouldExecuteCreateNamespaceStatement()
      throws ExecutionException, SQLException {
    createNamespace_forX_shouldExecuteCreateNamespaceStatement(
        RdbEngine.DB2,
        Collections.singletonList("CREATE SCHEMA \"my_ns\""),
        Collections.singletonList("CREATE SCHEMA \"" + METADATA_SCHEMA + "\""),
        "SELECT 1 FROM SYSCAT.TABLES WHERE TABSCHEMA = ? AND TABNAME = ? AND TYPE = 'T'",
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR(128) NOT NULL, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void createNamespace_forSpanner_shouldExecuteCreateNamespaceStatement()
      throws ExecutionException, SQLException {
    createNamespace_forX_shouldExecuteCreateNamespaceStatement(
        RdbEngine.SPANNER,
        Collections.singletonList("CREATE SCHEMA \"my_ns\""),
        Collections.singletonList("CREATE SCHEMA IF NOT EXISTS \"" + METADATA_SCHEMA + "\""),
        "SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR(128), PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  private void createNamespace_forX_shouldExecuteCreateNamespaceStatement(
      RdbEngine rdbEngine,
      List<String> createSchemaSqls,
      List<String> createMetadataSchemaSqls,
      String namespacesTableExistsSql,
      String createNamespacesTableSql,
      String insertNamespaceSql)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    List<Statement> mockedCreateSchemaStatements = new ArrayList<>();
    for (int i = 0; i < createSchemaSqls.size(); i++) {
      mockedCreateSchemaStatements.add(mock(Statement.class));
    }

    PreparedStatement mockedNamespacesTableExistsStatement = mock(PreparedStatement.class);
    ResultSet namespacesTableExistsResultSet = mock(ResultSet.class);
    when(mockedNamespacesTableExistsStatement.executeQuery())
        .thenReturn(namespacesTableExistsResultSet);
    when(namespacesTableExistsResultSet.next()).thenReturn(false);

    List<Statement> mockedCreateMetadataSchemaStatements = new ArrayList<>();
    for (int i = 0; i < createMetadataSchemaSqls.size(); i++) {
      mockedCreateMetadataSchemaStatements.add(mock(Statement.class));
    }

    Statement mockedCreateNamespacesTableStatement = mock(Statement.class);

    List<Statement> statementsMock =
        ImmutableList.<Statement>builder()
            .addAll(mockedCreateSchemaStatements)
            .addAll(mockedCreateMetadataSchemaStatements)
            .add(mockedCreateNamespacesTableStatement)
            .build();
    when(connection.createStatement())
        .thenReturn(
            statementsMock.get(0),
            statementsMock.subList(1, statementsMock.size()).toArray(new Statement[0]));

    PreparedStatement mockedInsertNamespaceStatement1 = mock(PreparedStatement.class);
    PreparedStatement mockedInsertNamespaceStatement2 = mock(PreparedStatement.class);
    when(connection.prepareStatement(namespacesTableExistsSql))
        .thenReturn(mockedNamespacesTableExistsStatement);
    when(connection.prepareStatement(insertNamespaceSql))
        .thenReturn(mockedInsertNamespaceStatement1, mockedInsertNamespaceStatement2);

    when(dataSource.getConnection()).thenReturn(connection);

    // Act
    admin.createNamespace(namespace);

    // Assert
    for (int i = 0; i < createSchemaSqls.size(); i++) {
      verify(mockedCreateSchemaStatements.get(i)).execute(createSchemaSqls.get(i));
    }
    for (int i = 0; i < createMetadataSchemaSqls.size(); i++) {
      verify(mockedCreateMetadataSchemaStatements.get(i)).execute(createMetadataSchemaSqls.get(i));
    }
    verify(connection).prepareStatement(namespacesTableExistsSql);
    if (rdbEngine == RdbEngine.SQLITE) {
      verify(mockedNamespacesTableExistsStatement)
          .setString(1, METADATA_SCHEMA + "$" + NamespaceMetadataService.TABLE_NAME);
    } else {
      verify(mockedNamespacesTableExistsStatement).setString(1, METADATA_SCHEMA);
      verify(mockedNamespacesTableExistsStatement)
          .setString(2, NamespaceMetadataService.TABLE_NAME);
    }
    verify(mockedCreateNamespacesTableStatement).execute(createNamespacesTableSql);
    verify(mockedInsertNamespaceStatement1).setString(1, METADATA_SCHEMA);
    verify(mockedInsertNamespaceStatement2).setString(1, namespace);
    verify(mockedInsertNamespaceStatement1).executeUpdate();
    verify(mockedInsertNamespaceStatement2).executeUpdate();
  }

  @Test
  public void createNamespace_ForSqlite_withInvalidNamespaceName_ShouldThrowExecutionException() {
    // Arrange
    String namespace = "my$ns"; // contains namespace separator

    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.SQLITE);

    // Act
    // Assert
    assertThatThrownBy(() -> admin.createNamespace(namespace))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void createTableInternal_ForSqlite_withInvalidTableName_ShouldThrowExecutionException() {
    // Arrange
    String namespace = "my_ns";
    String table = "foo$table"; // contains namespace separator
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("c1").addColumn("c1", DataType.TEXT).build();

    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.SQLITE);

    // Act
    // Assert
    assertThatThrownBy(
            () ->
                admin.createTableInternal(
                    mock(Connection.class), namespace, table, metadata, false))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void createTableInternal_ForMysql_ShouldCreateTableAndIndexes() throws SQLException {
    createTableInternal_ForX_CreateTableAndIndexes(
        RdbEngine.MYSQL,
        "CREATE TABLE `my_ns`.`foo_table`(`c3` BOOLEAN,`c1` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin,`c5` INT,`c2` BIGINT,`c4` LONGBLOB,`c6` DOUBLE,`c7` REAL,`c8` DATE,`c9` TIME(6),`c10` DATETIME(3),`c11` DATETIME(3), PRIMARY KEY (`c3` ASC,`c1` DESC,`c5` ASC))",
        "CREATE INDEX `index_my_ns_foo_table_c5` ON `my_ns`.`foo_table` (`c5`)",
        "CREATE INDEX `index_my_ns_foo_table_c1` ON `my_ns`.`foo_table` (`c1`)");
  }

  @Test
  public void
      createTableInternal_ForMysqlWithModifiedKeyColumnSize_ShouldCreateTableAndIndexesWithModifiedKeyColumnSize()
          throws SQLException {
    when(config.getMysqlVariableKeyColumnSize()).thenReturn(64);
    createTableInternal_ForX_CreateTableAndIndexes(
        new RdbEngineMysql(config),
        "CREATE TABLE `my_ns`.`foo_table`(`c3` BOOLEAN,`c1` VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,`c5` INT,`c2` BIGINT,`c4` LONGBLOB,`c6` DOUBLE,`c7` REAL,`c8` DATE,`c9` TIME(6),`c10` DATETIME(3),`c11` DATETIME(3), PRIMARY KEY (`c3` ASC,`c1` DESC,`c5` ASC))",
        "CREATE INDEX `index_my_ns_foo_table_c5` ON `my_ns`.`foo_table` (`c5`)",
        "CREATE INDEX `index_my_ns_foo_table_c1` ON `my_ns`.`foo_table` (`c1`)");
  }

  @Test
  public void createTableInternal_ForPostgresql_ShouldCreateTableAndIndexes() throws SQLException {
    createTableInternal_ForX_CreateTableAndIndexes(
        RdbEngine.POSTGRESQL,
        "CREATE TABLE \"my_ns\".\"foo_table\"(\"c3\" BOOLEAN,\"c1\" VARCHAR(10485760) COLLATE \"C\",\"c5\" INT,\"c2\" BIGINT,\"c4\" BYTEA,\"c6\" DOUBLE PRECISION,\"c7\" REAL,\"c8\" DATE,\"c9\" TIME,\"c10\" TIMESTAMP,\"c11\" TIMESTAMP WITH TIME ZONE, PRIMARY KEY (\"c3\",\"c1\",\"c5\"))",
        "CREATE UNIQUE INDEX \"index_clustering_order_my_ns_foo_table\" ON \"my_ns\".\"foo_table\" (\"c3\" ASC,\"c1\" DESC,\"c5\" ASC)",
        "CREATE INDEX \"index_my_ns_foo_table_c5\" ON \"my_ns\".\"foo_table\" (\"c5\")",
        "CREATE INDEX \"index_my_ns_foo_table_c1\" ON \"my_ns\".\"foo_table\" (\"c1\")");
  }

  @Test
  public void createTableInternal_ForSqlServer_ShouldCreateTableAndIndexes() throws SQLException {
    createTableInternal_ForX_CreateTableAndIndexes(
        RdbEngine.SQL_SERVER,
        "CREATE TABLE [my_ns].[foo_table]([c3] BIT,[c1] VARCHAR(8000) COLLATE Latin1_General_100_BIN2_UTF8,[c5] INT,[c2] BIGINT,[c4] VARBINARY(8000),[c6] FLOAT,[c7] FLOAT(24),[c8] DATE,[c9] TIME(6),[c10] DATETIME2(3),[c11] DATETIMEOFFSET(3), PRIMARY KEY ([c3] ASC,[c1] DESC,[c5] ASC))",
        "CREATE INDEX [index_my_ns_foo_table_c5] ON [my_ns].[foo_table] ([c5])",
        "CREATE INDEX [index_my_ns_foo_table_c1] ON [my_ns].[foo_table] ([c1])");
  }

  @Test
  public void createTableInternal_ForOracle_ShouldCreateTableAndIndexes() throws SQLException {
    createTableInternal_ForX_CreateTableAndIndexes(
        RdbEngine.ORACLE,
        "CREATE TABLE \"my_ns\".\"foo_table\"(\"c3\" NUMBER(1),\"c1\" VARCHAR2(128) COLLATE BINARY,\"c5\" NUMBER(10),\"c2\" NUMBER(19),\"c4\" BLOB,\"c6\" BINARY_DOUBLE,\"c7\" BINARY_FLOAT,\"c8\" DATE,\"c9\" TIMESTAMP(6),\"c10\" TIMESTAMP(3),\"c11\" TIMESTAMP(3) WITH TIME ZONE, PRIMARY KEY (\"c3\",\"c1\",\"c5\")) ROWDEPENDENCIES",
        "ALTER TABLE \"my_ns\".\"foo_table\" INITRANS 3 MAXTRANS 255",
        "CREATE UNIQUE INDEX \"index_clustering_order_my_ns_foo_table\" ON \"my_ns\".\"foo_table\" (\"c3\" ASC,\"c1\" DESC,\"c5\" ASC)",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c5\" ON \"my_ns\".\"foo_table\" (\"c5\")",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c1\" ON \"my_ns\".\"foo_table\" (\"c1\")");
  }

  @Test
  public void
      createTableInternal_ForOracleWithModifiedKeyColumnSize_ShouldCreateTableAndIndexesWithModifiedKeyColumnSize()
          throws SQLException {
    when(config.getOracleVariableKeyColumnSize()).thenReturn(64);
    createTableInternal_ForX_CreateTableAndIndexes(
        new RdbEngineOracle(config),
        "CREATE TABLE \"my_ns\".\"foo_table\"(\"c3\" NUMBER(1),\"c1\" VARCHAR2(64) COLLATE BINARY,\"c5\" NUMBER(10),\"c2\" NUMBER(19),\"c4\" BLOB,\"c6\" BINARY_DOUBLE,\"c7\" BINARY_FLOAT,\"c8\" DATE,\"c9\" TIMESTAMP(6),\"c10\" TIMESTAMP(3),\"c11\" TIMESTAMP(3) WITH TIME ZONE, PRIMARY KEY (\"c3\",\"c1\",\"c5\")) ROWDEPENDENCIES",
        "ALTER TABLE \"my_ns\".\"foo_table\" INITRANS 3 MAXTRANS 255",
        "CREATE UNIQUE INDEX \"index_clustering_order_my_ns_foo_table\" ON \"my_ns\".\"foo_table\" (\"c3\" ASC,\"c1\" DESC,\"c5\" ASC)",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c5\" ON \"my_ns\".\"foo_table\" (\"c5\")",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c1\" ON \"my_ns\".\"foo_table\" (\"c1\")");
  }

  @Test
  public void createTableInternal_ForSqlite_ShouldCreateTableAndIndexes() throws SQLException {
    createTableInternal_ForX_CreateTableAndIndexes(
        RdbEngine.SQLITE,
        "CREATE TABLE \"my_ns$foo_table\"(\"c3\" BOOLEAN,\"c1\" TEXT COLLATE BINARY,\"c5\" INT,\"c2\" BIGINT,\"c4\" BLOB,\"c6\" DOUBLE,\"c7\" FLOAT,\"c8\" INT,\"c9\" BIGINT,\"c10\" BIGINT,\"c11\" BIGINT, PRIMARY KEY (\"c3\",\"c1\",\"c5\"))",
        "CREATE INDEX \"index_my_ns_foo_table_c5\" ON \"my_ns$foo_table\" (\"c5\")",
        "CREATE INDEX \"index_my_ns_foo_table_c1\" ON \"my_ns$foo_table\" (\"c1\")");
  }

  @Test
  public void createTableInternal_ForDb2_ShouldCreateTableAndIndexes() throws SQLException {
    when(config.getDb2VariableKeyColumnSize()).thenReturn(64);
    createTableInternal_ForX_CreateTableAndIndexes(
        new RdbEngineDb2(config),
        "CREATE TABLE \"my_ns\".\"foo_table\"(\"c3\" BOOLEAN NOT NULL,\"c1\" VARCHAR(64) NOT NULL,\"c5\" INT NOT NULL,\"c2\" BIGINT,\"c4\" BLOB(2G),\"c6\" DOUBLE,\"c7\" REAL,\"c8\" DATE,\"c9\" TIMESTAMP(6),\"c10\" TIMESTAMP(3),\"c11\" TIMESTAMP(3), PRIMARY KEY (\"c3\",\"c1\",\"c5\"))",
        "CREATE UNIQUE INDEX \"index_clustering_order_my_ns_foo_table\" ON \"my_ns\".\"foo_table\" (\"c3\" ASC,\"c1\" DESC,\"c5\" ASC)",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c5\" ON \"my_ns\".\"foo_table\" (\"c5\")",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c1\" ON \"my_ns\".\"foo_table\" (\"c1\")");
  }

  @Test
  public void
      createTableInternal_ForDb2WithModifiedKeyColumnSize_ShouldCreateTableAndIndexesWithModifiedKeyColumnSize()
          throws SQLException {
    createTableInternal_ForX_CreateTableAndIndexes(
        RdbEngine.DB2,
        "CREATE TABLE \"my_ns\".\"foo_table\"(\"c3\" BOOLEAN NOT NULL,\"c1\" VARCHAR(128) NOT NULL,\"c5\" INT NOT NULL,\"c2\" BIGINT,\"c4\" BLOB(2G),\"c6\" DOUBLE,\"c7\" REAL,\"c8\" DATE,\"c9\" TIMESTAMP(6),\"c10\" TIMESTAMP(3),\"c11\" TIMESTAMP(3), PRIMARY KEY (\"c3\",\"c1\",\"c5\"))",
        "CREATE UNIQUE INDEX \"index_clustering_order_my_ns_foo_table\" ON \"my_ns\".\"foo_table\" (\"c3\" ASC,\"c1\" DESC,\"c5\" ASC)",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c5\" ON \"my_ns\".\"foo_table\" (\"c5\")",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c1\" ON \"my_ns\".\"foo_table\" (\"c1\")");
  }

  private void createTableInternal_ForX_CreateTableAndIndexes(
      RdbEngine rdbEngine, String... expectedSqlStatements) throws SQLException {
    RdbEngineStrategy rdbEngineStrategy = RdbEngine.createRdbEngineStrategy(rdbEngine);
    createTableInternal_ForX_CreateTableAndIndexes(rdbEngineStrategy, expectedSqlStatements);
  }

  private void createTableInternal_ForX_CreateTableAndIndexes(
      RdbEngineStrategy rdbEngineStrategy, String... expectedSqlStatements) throws SQLException {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("c3")
            .addClusteringKey("c1", Order.DESC)
            .addClusteringKey("c5", Order.ASC)
            .addColumn("c1", DataType.TEXT)
            .addColumn("c2", DataType.BIGINT)
            .addColumn("c3", DataType.BOOLEAN)
            .addColumn("c4", DataType.BLOB)
            .addColumn("c5", DataType.INT)
            .addColumn("c6", DataType.DOUBLE)
            .addColumn("c7", DataType.FLOAT)
            .addColumn("c8", DataType.DATE)
            .addColumn("c9", DataType.TIME)
            .addColumn("c10", DataType.TIMESTAMP)
            .addColumn("c11", DataType.TIMESTAMPTZ)
            .addSecondaryIndex("c1")
            .addSecondaryIndex("c5")
            .build();

    List<Statement> mockedStatements = new ArrayList<>();
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      mockedStatements.add(mock(Statement.class));
    }
    when(connection.createStatement())
        .thenReturn(
            mockedStatements.get(0),
            mockedStatements.subList(1, mockedStatements.size()).toArray(new Statement[0]));
    when(dataSource.getConnection()).thenReturn(connection);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.createTableInternal(connection, namespace, table, metadata, false);

    // Assert
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      verify(mockedStatements.get(i)).execute(expectedSqlStatements[i]);
    }
  }

  @Test
  public void createTableInternal_IfNotExistsForMysql_ShouldCreateTableAndIndexesIfNotExists()
      throws SQLException {
    createTableInternal_IfNotExistsForX_createTableAndIndexesIfNotExists(
        RdbEngine.MYSQL,
        "CREATE TABLE IF NOT EXISTS `my_ns`.`foo_table`(`c3` BOOLEAN,`c1` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin,`c5` INT,`c2` BIGINT,`c4` LONGBLOB,`c6` DOUBLE,`c7` REAL,`c8` DATE,`c9` TIME(6),`c10` DATETIME(3),`c11` DATETIME(3), PRIMARY KEY (`c3` ASC,`c1` DESC,`c5` ASC))",
        "CREATE INDEX `index_my_ns_foo_table_c5` ON `my_ns`.`foo_table` (`c5`)",
        "CREATE INDEX `index_my_ns_foo_table_c1` ON `my_ns`.`foo_table` (`c1`)");
  }

  @Test
  public void createTableInternal_IfNotExistsForPostgresql_ShouldCreateTableAndIndexesIfNotExists()
      throws SQLException {
    createTableInternal_IfNotExistsForX_createTableAndIndexesIfNotExists(
        RdbEngine.POSTGRESQL,
        "CREATE TABLE IF NOT EXISTS \"my_ns\".\"foo_table\"(\"c3\" BOOLEAN,\"c1\" VARCHAR(10485760) COLLATE \"C\",\"c5\" INT,\"c2\" BIGINT,\"c4\" BYTEA,\"c6\" DOUBLE PRECISION,\"c7\" REAL,\"c8\" DATE,\"c9\" TIME,\"c10\" TIMESTAMP,\"c11\" TIMESTAMP WITH TIME ZONE, PRIMARY KEY (\"c3\",\"c1\",\"c5\"))",
        "CREATE UNIQUE INDEX IF NOT EXISTS \"index_clustering_order_my_ns_foo_table\" ON \"my_ns\".\"foo_table\" (\"c3\" ASC,\"c1\" DESC,\"c5\" ASC)",
        "CREATE INDEX IF NOT EXISTS \"index_my_ns_foo_table_c5\" ON \"my_ns\".\"foo_table\" (\"c5\")",
        "CREATE INDEX IF NOT EXISTS \"index_my_ns_foo_table_c1\" ON \"my_ns\".\"foo_table\" (\"c1\")");
  }

  @Test
  public void createTableInternal_IfNotExistsForSqlServer_ShouldCreateTableAndIndexesIfNotExists()
      throws SQLException {
    createTableInternal_IfNotExistsForX_createTableAndIndexesIfNotExists(
        RdbEngine.SQL_SERVER,
        "CREATE TABLE [my_ns].[foo_table]([c3] BIT,[c1] VARCHAR(8000) COLLATE Latin1_General_100_BIN2_UTF8,[c5] INT,[c2] BIGINT,[c4] VARBINARY(8000),[c6] FLOAT,[c7] FLOAT(24),[c8] DATE,[c9] TIME(6),[c10] DATETIME2(3),[c11] DATETIMEOFFSET(3), PRIMARY KEY ([c3] ASC,[c1] DESC,[c5] ASC))",
        "CREATE INDEX [index_my_ns_foo_table_c5] ON [my_ns].[foo_table] ([c5])",
        "CREATE INDEX [index_my_ns_foo_table_c1] ON [my_ns].[foo_table] ([c1])");
  }

  @Test
  public void createTableInternal_IfNotExistsForOracle_ShouldCreateTableAndIndexesIfNotExists()
      throws SQLException {
    createTableInternal_IfNotExistsForX_createTableAndIndexesIfNotExists(
        RdbEngine.ORACLE,
        "CREATE TABLE \"my_ns\".\"foo_table\"(\"c3\" NUMBER(1),\"c1\" VARCHAR2(128) COLLATE BINARY,\"c5\" NUMBER(10),\"c2\" NUMBER(19),\"c4\" BLOB,\"c6\" BINARY_DOUBLE,\"c7\" BINARY_FLOAT,\"c8\" DATE,\"c9\" TIMESTAMP(6),\"c10\" TIMESTAMP(3),\"c11\" TIMESTAMP(3) WITH TIME ZONE, PRIMARY KEY (\"c3\",\"c1\",\"c5\")) ROWDEPENDENCIES",
        "ALTER TABLE \"my_ns\".\"foo_table\" INITRANS 3 MAXTRANS 255",
        "CREATE UNIQUE INDEX \"index_clustering_order_my_ns_foo_table\" ON \"my_ns\".\"foo_table\" (\"c3\" ASC,\"c1\" DESC,\"c5\" ASC)",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c5\" ON \"my_ns\".\"foo_table\" (\"c5\")",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c1\" ON \"my_ns\".\"foo_table\" (\"c1\")");
  }

  @Test
  public void createTableInternal_IfNotExistsForSqlite_ShouldCreateTableAndIndexesIfNotExists()
      throws SQLException {
    createTableInternal_IfNotExistsForX_createTableAndIndexesIfNotExists(
        RdbEngine.SQLITE,
        "CREATE TABLE IF NOT EXISTS \"my_ns$foo_table\"(\"c3\" BOOLEAN,\"c1\" TEXT COLLATE BINARY,\"c5\" INT,\"c2\" BIGINT,\"c4\" BLOB,\"c6\" DOUBLE,\"c7\" FLOAT,\"c8\" INT,\"c9\" BIGINT,\"c10\" BIGINT,\"c11\" BIGINT, PRIMARY KEY (\"c3\",\"c1\",\"c5\"))",
        "CREATE INDEX IF NOT EXISTS \"index_my_ns_foo_table_c5\" ON \"my_ns$foo_table\" (\"c5\")",
        "CREATE INDEX IF NOT EXISTS \"index_my_ns_foo_table_c1\" ON \"my_ns$foo_table\" (\"c1\")");
  }

  @Test
  public void createTableInternal_IfNotExistsForDb2_ShouldCreateTableAndIndexesIfNotExists()
      throws SQLException {
    createTableInternal_IfNotExistsForX_createTableAndIndexesIfNotExists(
        RdbEngine.DB2,
        "CREATE TABLE IF NOT EXISTS \"my_ns\".\"foo_table\"(\"c3\" BOOLEAN NOT NULL,\"c1\" VARCHAR(128) NOT NULL,\"c5\" INT NOT NULL,\"c2\" BIGINT,\"c4\" BLOB(2G),\"c6\" DOUBLE,\"c7\" REAL,\"c8\" DATE,\"c9\" TIMESTAMP(6),\"c10\" TIMESTAMP(3),\"c11\" TIMESTAMP(3), PRIMARY KEY (\"c3\",\"c1\",\"c5\"))",
        "CREATE UNIQUE INDEX \"index_clustering_order_my_ns_foo_table\" ON \"my_ns\".\"foo_table\" (\"c3\" ASC,\"c1\" DESC,\"c5\" ASC)",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c5\" ON \"my_ns\".\"foo_table\" (\"c5\")",
        "CREATE INDEX \"my_ns\".\"index_my_ns_foo_table_c1\" ON \"my_ns\".\"foo_table\" (\"c1\")");
  }

  private void createTableInternal_IfNotExistsForX_createTableAndIndexesIfNotExists(
      RdbEngine rdbEngine, String... expectedSqlStatements) throws SQLException {
    RdbEngineStrategy strategy = RdbEngine.createRdbEngineStrategy(rdbEngine);
    createTableInternal_IfNotExistsForX_createTableAndIndexesIfNotExists(
        strategy, expectedSqlStatements);
  }

  private void createTableInternal_IfNotExistsForX_createTableAndIndexesIfNotExists(
      RdbEngineStrategy rdbEngineStrategy, String... expectedSqlStatements) throws SQLException {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("c3")
            .addClusteringKey("c1", Order.DESC)
            .addClusteringKey("c5", Order.ASC)
            .addColumn("c1", DataType.TEXT)
            .addColumn("c2", DataType.BIGINT)
            .addColumn("c3", DataType.BOOLEAN)
            .addColumn("c4", DataType.BLOB)
            .addColumn("c5", DataType.INT)
            .addColumn("c6", DataType.DOUBLE)
            .addColumn("c7", DataType.FLOAT)
            .addColumn("c8", DataType.DATE)
            .addColumn("c9", DataType.TIME)
            .addColumn("c10", DataType.TIMESTAMP)
            .addColumn("c11", DataType.TIMESTAMPTZ)
            .addSecondaryIndex("c1")
            .addSecondaryIndex("c5")
            .build();

    List<Statement> mockedStatements = new ArrayList<>();
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      mockedStatements.add(mock(Statement.class));
    }
    when(connection.createStatement())
        .thenReturn(
            mockedStatements.get(0),
            mockedStatements.subList(1, mockedStatements.size()).toArray(new Statement[0]));
    when(dataSource.getConnection()).thenReturn(connection);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.createTableInternal(connection, namespace, table, metadata, true);

    // Assert
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      verify(mockedStatements.get(i)).execute(expectedSqlStatements[i]);
    }
  }

  @Test
  public void addTableMetadata_OverwriteMetadataForMysql_ShouldWorkProperly() throws Exception {
    addTableMetadata_overwriteMetadataForX_ShouldWorkProperly(
        RdbEngine.MYSQL,
        "DELETE FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name` = 'my_ns.foo_table'",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,false,2)");
  }

  @Test
  public void addTableMetadata_OverwriteMetadataForPostgresql_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_overwriteMetadataForX_ShouldWorkProperly(
        RdbEngine.POSTGRESQL,
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,false,2)");
  }

  @Test
  public void addTableMetadata_OverwriteMetadataForSqlServer_ShouldWorkProperly() throws Exception {
    addTableMetadata_overwriteMetadataForX_ShouldWorkProperly(
        RdbEngine.SQL_SERVER,
        "DELETE FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name] = 'my_ns.foo_table'",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,0,2)");
  }

  @Test
  public void addTableMetadata_OverwriteMetadataForOracle_ShouldWorkProperly() throws Exception {
    addTableMetadata_overwriteMetadataForX_ShouldWorkProperly(
        RdbEngine.ORACLE,
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,0,2)");
  }

  @Test
  public void addTableMetadata_OverwriteMetadataForSqlite_ShouldWorkProperly() throws Exception {
    addTableMetadata_overwriteMetadataForX_ShouldWorkProperly(
        RdbEngine.SQLITE,
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,FALSE,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,FALSE,2)");
  }

  @Test
  public void addTableMetadata_OverwriteMetadataForDb2_ShouldWorkProperly() throws Exception {
    addTableMetadata_overwriteMetadataForX_ShouldWorkProperly(
        RdbEngine.DB2,
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,false,2)");
  }

  private void addTableMetadata_overwriteMetadataForX_ShouldWorkProperly(
      RdbEngine rdbEngine, String... expectedSqlStatements) throws Exception {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("c1")
            .addColumn("c1", DataType.TEXT)
            .addColumn("c2", DataType.BIGINT)
            .build();

    List<Statement> mockedStatements = new ArrayList<>();
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      mockedStatements.add(mock(Statement.class));
    }
    when(connection.createStatement())
        .thenReturn(
            mockedStatements.get(0),
            mockedStatements.subList(1, mockedStatements.size()).toArray(new Statement[0]));
    when(dataSource.getConnection()).thenReturn(connection);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.addTableMetadata(connection, namespace, table, metadata, false, true);

    // Assert
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      verify(mockedStatements.get(i)).execute(expectedSqlStatements[i]);
    }
  }

  @Test
  public void addTableMetadata_ifNotExistsAndOverwriteMetadataForMysql_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForXAndOverwriteMetadata_ShouldWorkProperly(
        RdbEngine.MYSQL,
        "CREATE TABLE IF NOT EXISTS `"
            + METADATA_SCHEMA
            + "`.`metadata`("
            + "`full_table_name` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin,"
            + "`column_name` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin,"
            + "`data_type` VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,"
            + "`key_type` VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin,"
            + "`clustering_order` VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin,"
            + "`indexed` BOOLEAN NOT NULL,"
            + "`ordinal_position` INTEGER NOT NULL,"
            + "PRIMARY KEY (`full_table_name`, `column_name`))",
        "DELETE FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name` = 'my_ns.foo_table'",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,false,2)");
  }

  @Test
  public void addTableMetadata_ifNotExistsAndOverwriteMetadataForPostgresql_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForXAndOverwriteMetadata_ShouldWorkProperly(
        RdbEngine.POSTGRESQL,
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"metadata\"("
            + "\"full_table_name\" VARCHAR(128) COLLATE \"C\","
            + "\"column_name\" VARCHAR(128) COLLATE \"C\","
            + "\"data_type\" VARCHAR(20) COLLATE \"C\" NOT NULL,"
            + "\"key_type\" VARCHAR(20) COLLATE \"C\","
            + "\"clustering_order\" VARCHAR(10) COLLATE \"C\","
            + "\"indexed\" BOOLEAN NOT NULL,"
            + "\"ordinal_position\" INTEGER NOT NULL,"
            + "PRIMARY KEY (\"full_table_name\", \"column_name\"))",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,false,2)");
  }

  @Test
  public void addTableMetadata_ifNotExistsAndOverwriteMetadataForSqlServer_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForXAndOverwriteMetadata_ShouldWorkProperly(
        RdbEngine.SQL_SERVER,
        "CREATE TABLE ["
            + METADATA_SCHEMA
            + "].[metadata]("
            + "[full_table_name] VARCHAR(128) COLLATE Latin1_General_100_BIN2_UTF8,"
            + "[column_name] VARCHAR(128) COLLATE Latin1_General_100_BIN2_UTF8,"
            + "[data_type] VARCHAR(20) COLLATE Latin1_General_100_BIN2_UTF8 NOT NULL,"
            + "[key_type] VARCHAR(20) COLLATE Latin1_General_100_BIN2_UTF8,"
            + "[clustering_order] VARCHAR(10) COLLATE Latin1_General_100_BIN2_UTF8,"
            + "[indexed] BIT NOT NULL,"
            + "[ordinal_position] INTEGER NOT NULL,"
            + "PRIMARY KEY ([full_table_name], [column_name]))",
        "DELETE FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name] = 'my_ns.foo_table'",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,0,2)");
  }

  @Test
  public void addTableMetadata_ifNotExistsAndOverwriteMetadataForOracle_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForXAndOverwriteMetadata_ShouldWorkProperly(
        RdbEngine.ORACLE,
        "CREATE TABLE \""
            + METADATA_SCHEMA
            + "\".\"metadata\"(\"full_table_name\" VARCHAR2(128) COLLATE BINARY,\"column_name\" VARCHAR2(128) COLLATE BINARY,\"data_type\" VARCHAR2(20) COLLATE BINARY NOT NULL,\"key_type\" VARCHAR2(20) COLLATE BINARY,\"clustering_order\" VARCHAR2(10) COLLATE BINARY,\"indexed\" NUMBER(1) NOT NULL,\"ordinal_position\" INTEGER NOT NULL,PRIMARY KEY (\"full_table_name\", \"column_name\"))",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,0,2)");
  }

  @Test
  public void addTableMetadata_ifNotExistsAndOverwriteMetadataForSqlite_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForXAndOverwriteMetadata_ShouldWorkProperly(
        RdbEngine.SQLITE,
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "$metadata\"("
            + "\"full_table_name\" TEXT COLLATE BINARY,"
            + "\"column_name\" TEXT COLLATE BINARY,"
            + "\"data_type\" TEXT COLLATE BINARY NOT NULL,"
            + "\"key_type\" TEXT COLLATE BINARY,"
            + "\"clustering_order\" TEXT COLLATE BINARY,"
            + "\"indexed\" BOOLEAN NOT NULL,"
            + "\"ordinal_position\" INTEGER NOT NULL,"
            + "PRIMARY KEY (\"full_table_name\", \"column_name\"))",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,FALSE,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,FALSE,2)");
  }

  @Test
  public void addTableMetadata_ifNotExistsAndOverwriteMetadataForDb2_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForXAndOverwriteMetadata_ShouldWorkProperly(
        RdbEngine.DB2,
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"metadata\"("
            + "\"full_table_name\" VARCHAR(128) NOT NULL,"
            + "\"column_name\" VARCHAR(128) NOT NULL,"
            + "\"data_type\" VARCHAR(20) NOT NULL,"
            + "\"key_type\" VARCHAR(20),"
            + "\"clustering_order\" VARCHAR(10),"
            + "\"indexed\" BOOLEAN NOT NULL,"
            + "\"ordinal_position\" INTEGER NOT NULL,"
            + "PRIMARY KEY (\"full_table_name\", \"column_name\"))",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,false,2)");
  }

  private void
      addTableMetadata_createMetadataTableIfNotExistsForXAndOverwriteMetadata_ShouldWorkProperly(
          RdbEngine rdbEngine, String... expectedSqlStatements) throws Exception {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("c1")
            .addColumn("c1", DataType.TEXT)
            .addColumn("c2", DataType.BIGINT)
            .build();

    List<Statement> mockedStatements = new ArrayList<>();
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      mockedStatements.add(mock(Statement.class));
    }
    when(connection.createStatement())
        .thenReturn(
            mockedStatements.get(0),
            mockedStatements.subList(1, mockedStatements.size()).toArray(new Statement[0]));
    when(dataSource.getConnection()).thenReturn(connection);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.addTableMetadata(connection, namespace, table, metadata, true, true);

    // Assert
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      verify(mockedStatements.get(i)).execute(expectedSqlStatements[i]);
    }
  }

  @Test
  public void addTableMetadata_ifNotExistsAndDoNotOverwriteMetadataForMysql_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForX_ShouldWorkProperly(
        RdbEngine.MYSQL,
        "CREATE TABLE IF NOT EXISTS `"
            + METADATA_SCHEMA
            + "`.`metadata`("
            + "`full_table_name` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin,"
            + "`column_name` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin,"
            + "`data_type` VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,"
            + "`key_type` VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin,"
            + "`clustering_order` VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin,"
            + "`indexed` BOOLEAN NOT NULL,"
            + "`ordinal_position` INTEGER NOT NULL,"
            + "PRIMARY KEY (`full_table_name`, `column_name`))",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('my_ns.foo_table','c3','BOOLEAN','PARTITION',NULL,false,1)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('my_ns.foo_table','c1','TEXT','CLUSTERING','DESC',true,2)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('my_ns.foo_table','c4','BLOB','CLUSTERING','ASC',true,3)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,false,4)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('my_ns.foo_table','c5','INT',NULL,NULL,false,5)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('my_ns.foo_table','c6','DOUBLE',NULL,NULL,false,6)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('my_ns.foo_table','c7','FLOAT',NULL,NULL,false,7)",
        "INSERT INTO `scalardb`.`metadata` VALUES ('my_ns.foo_table','c8','DATE',NULL,NULL,false,8)",
        "INSERT INTO `scalardb`.`metadata` VALUES ('my_ns.foo_table','c9','TIME',NULL,NULL,false,9)",
        "INSERT INTO `scalardb`.`metadata` VALUES ('my_ns.foo_table','c10','TIMESTAMP',NULL,NULL,false,10)",
        "INSERT INTO `scalardb`.`metadata` VALUES ('my_ns.foo_table','c11','TIMESTAMPTZ',NULL,NULL,false,11)");
  }

  @Test
  public void
      addTableMetadata_ifNotExistsAndDoNotOverwriteMetadataForPostgresql_ShouldWorkProperly()
          throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForX_ShouldWorkProperly(
        RdbEngine.POSTGRESQL,
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"metadata\"("
            + "\"full_table_name\" VARCHAR(128) COLLATE \"C\","
            + "\"column_name\" VARCHAR(128) COLLATE \"C\","
            + "\"data_type\" VARCHAR(20) COLLATE \"C\" NOT NULL,"
            + "\"key_type\" VARCHAR(20) COLLATE \"C\","
            + "\"clustering_order\" VARCHAR(10) COLLATE \"C\","
            + "\"indexed\" BOOLEAN NOT NULL,"
            + "\"ordinal_position\" INTEGER NOT NULL,"
            + "PRIMARY KEY (\"full_table_name\", \"column_name\"))",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c3','BOOLEAN','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c1','TEXT','CLUSTERING','DESC',true,2)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c4','BLOB','CLUSTERING','ASC',true,3)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,false,4)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c5','INT',NULL,NULL,false,5)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c6','DOUBLE',NULL,NULL,false,6)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c7','FLOAT',NULL,NULL,false,7)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c8','DATE',NULL,NULL,false,8)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c9','TIME',NULL,NULL,false,9)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c10','TIMESTAMP',NULL,NULL,false,10)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c11','TIMESTAMPTZ',NULL,NULL,false,11)");
  }

  @Test
  public void addTableMetadata_ifNotExistsAndDoNotOverwriteMetadataForSqlServer_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForX_ShouldWorkProperly(
        RdbEngine.SQL_SERVER,
        "CREATE TABLE ["
            + METADATA_SCHEMA
            + "].[metadata]("
            + "[full_table_name] VARCHAR(128) COLLATE Latin1_General_100_BIN2_UTF8,"
            + "[column_name] VARCHAR(128) COLLATE Latin1_General_100_BIN2_UTF8,"
            + "[data_type] VARCHAR(20) COLLATE Latin1_General_100_BIN2_UTF8 NOT NULL,"
            + "[key_type] VARCHAR(20) COLLATE Latin1_General_100_BIN2_UTF8,"
            + "[clustering_order] VARCHAR(10) COLLATE Latin1_General_100_BIN2_UTF8,"
            + "[indexed] BIT NOT NULL,"
            + "[ordinal_position] INTEGER NOT NULL,"
            + "PRIMARY KEY ([full_table_name], [column_name]))",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('my_ns.foo_table','c3','BOOLEAN','PARTITION',NULL,0,1)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('my_ns.foo_table','c1','TEXT','CLUSTERING','DESC',1,2)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('my_ns.foo_table','c4','BLOB','CLUSTERING','ASC',1,3)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,0,4)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('my_ns.foo_table','c5','INT',NULL,NULL,0,5)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('my_ns.foo_table','c6','DOUBLE',NULL,NULL,0,6)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('my_ns.foo_table','c7','FLOAT',NULL,NULL,0,7)",
        "INSERT INTO [scalardb].[metadata] VALUES ('my_ns.foo_table','c8','DATE',NULL,NULL,0,8)",
        "INSERT INTO [scalardb].[metadata] VALUES ('my_ns.foo_table','c9','TIME',NULL,NULL,0,9)",
        "INSERT INTO [scalardb].[metadata] VALUES ('my_ns.foo_table','c10','TIMESTAMP',NULL,NULL,0,10)",
        "INSERT INTO [scalardb].[metadata] VALUES ('my_ns.foo_table','c11','TIMESTAMPTZ',NULL,NULL,0,11)");
  }

  @Test
  public void addTableMetadata_ifNotExistsAndDoNotOverwriteMetadataForOracle_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForX_ShouldWorkProperly(
        RdbEngine.ORACLE,
        "CREATE TABLE \""
            + METADATA_SCHEMA
            + "\".\"metadata\"(\"full_table_name\" VARCHAR2(128) COLLATE BINARY,\"column_name\" VARCHAR2(128) COLLATE BINARY,\"data_type\" VARCHAR2(20) COLLATE BINARY NOT NULL,\"key_type\" VARCHAR2(20) COLLATE BINARY,\"clustering_order\" VARCHAR2(10) COLLATE BINARY,\"indexed\" NUMBER(1) NOT NULL,\"ordinal_position\" INTEGER NOT NULL,PRIMARY KEY (\"full_table_name\", \"column_name\"))",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c3','BOOLEAN','PARTITION',NULL,0,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c1','TEXT','CLUSTERING','DESC',1,2)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c4','BLOB','CLUSTERING','ASC',1,3)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,0,4)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c5','INT',NULL,NULL,0,5)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c6','DOUBLE',NULL,NULL,0,6)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c7','FLOAT',NULL,NULL,0,7)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c8','DATE',NULL,NULL,0,8)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c9','TIME',NULL,NULL,0,9)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c10','TIMESTAMP',NULL,NULL,0,10)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c11','TIMESTAMPTZ',NULL,NULL,0,11)");
  }

  @Test
  public void addTableMetadata_ifNotExistsAndDoNotOverwriteMetadataForSqlite_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForX_ShouldWorkProperly(
        RdbEngine.SQLITE,
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "$metadata\"("
            + "\"full_table_name\" TEXT COLLATE BINARY,"
            + "\"column_name\" TEXT COLLATE BINARY,"
            + "\"data_type\" TEXT COLLATE BINARY NOT NULL,"
            + "\"key_type\" TEXT COLLATE BINARY,"
            + "\"clustering_order\" TEXT COLLATE BINARY,"
            + "\"indexed\" BOOLEAN NOT NULL,"
            + "\"ordinal_position\" INTEGER NOT NULL,"
            + "PRIMARY KEY (\"full_table_name\", \"column_name\"))",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('my_ns.foo_table','c3','BOOLEAN','PARTITION',NULL,FALSE,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('my_ns.foo_table','c1','TEXT','CLUSTERING','DESC',TRUE,2)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('my_ns.foo_table','c4','BLOB','CLUSTERING','ASC',TRUE,3)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,FALSE,4)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('my_ns.foo_table','c5','INT',NULL,NULL,FALSE,5)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('my_ns.foo_table','c6','DOUBLE',NULL,NULL,FALSE,6)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('my_ns.foo_table','c7','FLOAT',NULL,NULL,FALSE,7)",
        "INSERT INTO \"scalardb$metadata\" VALUES ('my_ns.foo_table','c8','DATE',NULL,NULL,FALSE,8)",
        "INSERT INTO \"scalardb$metadata\" VALUES ('my_ns.foo_table','c9','TIME',NULL,NULL,FALSE,9)",
        "INSERT INTO \"scalardb$metadata\" VALUES ('my_ns.foo_table','c10','TIMESTAMP',NULL,NULL,FALSE,10)",
        "INSERT INTO \"scalardb$metadata\" VALUES ('my_ns.foo_table','c11','TIMESTAMPTZ',NULL,NULL,FALSE,11)");
  }

  @Test
  public void addTableMetadata_ifNotExistsAndDoNotOverwriteMetadataForDb2_ShouldWorkProperly()
      throws Exception {
    addTableMetadata_createMetadataTableIfNotExistsForX_ShouldWorkProperly(
        RdbEngine.DB2,
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"metadata\"("
            + "\"full_table_name\" VARCHAR(128) NOT NULL,"
            + "\"column_name\" VARCHAR(128) NOT NULL,"
            + "\"data_type\" VARCHAR(20) NOT NULL,"
            + "\"key_type\" VARCHAR(20),"
            + "\"clustering_order\" VARCHAR(10),"
            + "\"indexed\" BOOLEAN NOT NULL,"
            + "\"ordinal_position\" INTEGER NOT NULL,"
            + "PRIMARY KEY (\"full_table_name\", \"column_name\"))",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c3','BOOLEAN','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c1','TEXT','CLUSTERING','DESC',true,2)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c4','BLOB','CLUSTERING','ASC',true,3)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c2','BIGINT',NULL,NULL,false,4)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c5','INT',NULL,NULL,false,5)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c6','DOUBLE',NULL,NULL,false,6)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('my_ns.foo_table','c7','FLOAT',NULL,NULL,false,7)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c8','DATE',NULL,NULL,false,8)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c9','TIME',NULL,NULL,false,9)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c10','TIMESTAMP',NULL,NULL,false,10)",
        "INSERT INTO \"scalardb\".\"metadata\" VALUES ('my_ns.foo_table','c11','TIMESTAMPTZ',NULL,NULL,false,11)");
  }

  private void addTableMetadata_createMetadataTableIfNotExistsForX_ShouldWorkProperly(
      RdbEngine rdbEngine, String... expectedSqlStatements) throws Exception {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("c3")
            .addClusteringKey("c1", Order.DESC)
            .addClusteringKey("c4", Order.ASC)
            .addColumn("c1", DataType.TEXT)
            .addColumn("c2", DataType.BIGINT)
            .addColumn("c3", DataType.BOOLEAN)
            .addColumn("c4", DataType.BLOB)
            .addColumn("c5", DataType.INT)
            .addColumn("c6", DataType.DOUBLE)
            .addColumn("c7", DataType.FLOAT)
            .addColumn("c8", DataType.DATE)
            .addColumn("c9", DataType.TIME)
            .addColumn("c10", DataType.TIMESTAMP)
            .addColumn("c11", DataType.TIMESTAMPTZ)
            .addSecondaryIndex("c1")
            .addSecondaryIndex("c4")
            .build();

    List<Statement> mockedStatements = new ArrayList<>();
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      mockedStatements.add(mock(Statement.class));
    }
    when(connection.createStatement())
        .thenReturn(
            mockedStatements.get(0),
            mockedStatements.subList(1, mockedStatements.size()).toArray(new Statement[0]));
    when(dataSource.getConnection()).thenReturn(connection);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.addTableMetadata(connection, namespace, table, metadata, true, false);

    // Assert
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      verify(mockedStatements.get(i)).execute(expectedSqlStatements[i]);
    }
  }

  @ParameterizedTest
  @EnumSource(RdbEngine.class)
  public void createTable_ShouldCallCreateTableAndAddTableMetadataCorrectly(RdbEngine rdbEngine)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("c3")
            .addClusteringKey("c1", Order.DESC)
            .addClusteringKey("c5", Order.ASC)
            .addColumn("c1", DataType.TEXT)
            .addColumn("c2", DataType.BIGINT)
            .addColumn("c3", DataType.BOOLEAN)
            .addColumn("c4", DataType.BLOB)
            .addColumn("c5", DataType.INT)
            .addColumn("c6", DataType.DOUBLE)
            .addColumn("c7", DataType.FLOAT)
            .addColumn("c8", DataType.DATE)
            .addColumn("c9", DataType.TIME)
            .addColumn("c10", DataType.TIMESTAMP)
            .addColumn("c11", DataType.TIMESTAMPTZ)
            .addSecondaryIndex("c1")
            .addSecondaryIndex("c5")
            .build();
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);

    RdbEngineStrategy rdbEngineStrategy = spy(RdbEngine.createRdbEngineStrategy(rdbEngine));
    doReturn(Collections.emptyList()).when(rdbEngineStrategy).getDatabaseTextIssues(any());
    JdbcAdmin adminSpy = spy(createJdbcAdminFor(rdbEngineStrategy));

    // Act
    adminSpy.createTable(namespace, table, metadata, Collections.emptyMap());

    // Assert
    verify(adminSpy)
        .createTableInternal(connection, namespace, table, metadata, false, Collections.emptyMap());
    verify(adminSpy).addTableMetadata(connection, namespace, table, metadata, true, false);
  }

  @Test
  public void createTable_WithKeyCollationSourceTable_ShouldUseSourceKeyCollations()
      throws SQLException, ExecutionException {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addColumn("pk", DataType.TEXT)
            .addColumn("col", DataType.TEXT)
            .build();
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    doReturn(Collections.emptyList()).when(rdbEngineStrategy).getDatabaseTextIssues(any());
    doReturn(
            ImmutableMap.of(
                "pk", new TextColumnCollation("utf8mb4_0900_ai_ci", "utf8mb4"),
                "col", new TextColumnCollation("utf8mb4_0900_ai_ci", "utf8mb4")))
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), eq("my_ns"), eq("source_table"));
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.createTable(
        "my_ns",
        "foo_table",
        metadata,
        ImmutableMap.of(JdbcAdmin.COLLATION_SOURCE_TABLE, "source_table"));

    // Assert
    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    verify(statement, atLeastOnce()).execute(sql.capture());
    String createTable =
        sql.getAllValues().stream()
            .filter(s -> s.startsWith("CREATE TABLE `my_ns`.`foo_table`"))
            .findFirst()
            .orElseThrow(AssertionError::new);
    assertThat(createTable)
        .contains("`pk` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
        .doesNotContain("`col` LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
        .contains("`col` LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
  }

  @Test
  public void createTable_WithMissingKeyCollationSourceTable_ShouldUseBinaryCollationOnKeys()
      throws SQLException, ExecutionException {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addColumn("pk", DataType.TEXT)
            .addColumn("col", DataType.TEXT)
            .build();
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    doReturn(Collections.emptyList()).when(rdbEngineStrategy).getDatabaseTextIssues(any());
    doReturn(Collections.emptyMap())
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), eq("my_ns"), eq("missing_table"));
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.createTable(
        "my_ns",
        "foo_table",
        metadata,
        ImmutableMap.of(JdbcAdmin.COLLATION_SOURCE_TABLE, "missing_table"));

    // Assert
    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    verify(statement, atLeastOnce()).execute(sql.capture());
    assertThat(sql.getAllValues())
        .anySatisfy(
            s ->
                assertThat(s)
                    .startsWith("CREATE TABLE `my_ns`.`foo_table`")
                    .contains("`pk` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin"));
  }

  @Test
  public void createTable_WithKeyCollationSourceTableOnDb2_ShouldNotReadCatalogCollations()
      throws SQLException, ExecutionException {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.TEXT).build();
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineDb2());
    doReturn(Collections.emptyList()).when(rdbEngineStrategy).getDatabaseTextIssues(any());
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.createTable(
        "my_ns",
        "foo_table",
        metadata,
        ImmutableMap.of(JdbcAdmin.COLLATION_SOURCE_TABLE, "source_table"));

    // Assert
    verify(rdbEngineStrategy, never()).getTextColumnCollations(any(), anyString(), anyString());
  }

  @Test
  public void createTable_WithNullOptions_ShouldCreateTable()
      throws SQLException, ExecutionException {
    // Arrange
    TableMetadata metadata = textTableMetadata();
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    doReturn(Collections.emptyList()).when(rdbEngineStrategy).getDatabaseTextIssues(any());
    JdbcAdmin adminSpy = spy(createJdbcAdminFor(rdbEngineStrategy));

    // Act
    adminSpy.createTable("ns", "tbl", metadata, null);

    // Assert
    verify(adminSpy)
        .createTableInternal(connection, "ns", "tbl", metadata, false, Collections.emptyMap());
  }

  @ParameterizedTest
  @EnumSource(RdbEngine.class)
  public void repairTable_ShouldCallCreateTableAndAddTableMetadataCorrectly(RdbEngine rdbEngine)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("c3")
            .addClusteringKey("c1", Order.DESC)
            .addClusteringKey("c5", Order.ASC)
            .addColumn("c1", DataType.TEXT)
            .addColumn("c2", DataType.BIGINT)
            .addColumn("c3", DataType.BOOLEAN)
            .addColumn("c4", DataType.BLOB)
            .addColumn("c5", DataType.INT)
            .addColumn("c6", DataType.DOUBLE)
            .addColumn("c7", DataType.FLOAT)
            .addColumn("c8", DataType.DATE)
            .addColumn("c9", DataType.TIME)
            .addColumn("c10", DataType.TIMESTAMP)
            .addColumn("c11", DataType.TIMESTAMPTZ)
            .addSecondaryIndex("c1")
            .addSecondaryIndex("c5")
            .build();
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);

    JdbcAdmin adminSpy = spy(createJdbcAdminFor(rdbEngine));

    // Act
    adminSpy.repairTable(namespace, table, metadata, Collections.emptyMap());

    // Assert
    verify(adminSpy).createTableInternal(connection, namespace, table, metadata, true);
    verify(adminSpy).addTableMetadata(connection, namespace, table, metadata, true, true);
  }

  @ParameterizedTest
  @EnumSource(RdbEngine.class)
  public void repairTable_WhenTableAlreadyExistsWithoutIndex_ShouldCreateIndex(RdbEngine rdbEngine)
      throws ExecutionException, SQLException {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("c1")
            .addClusteringKey("c2")
            .addColumn("c1", DataType.INT)
            .addColumn("c2", DataType.TEXT)
            .addColumn("c3", DataType.BOOLEAN)
            .addColumn("c4", DataType.DATE)
            .addSecondaryIndex("c3")
            .addSecondaryIndex("c4")
            .build();
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin adminSpy = spy(createJdbcAdminFor(rdbEngine));

    // Act
    adminSpy.repairTable(namespace, table, metadata, Collections.emptyMap());

    // Assert
    verify(adminSpy).createIndex(connection, namespace, table, "c3", true);
    verify(adminSpy).createIndex(connection, namespace, table, "c4", true);
  }

  private static TableMetadata sampleTableMetadata() {
    return TableMetadata.newBuilder()
        .addPartitionKey("c1")
        .addColumn("c1", DataType.INT)
        .addColumn("c2", DataType.TEXT)
        .build();
  }

  @Test
  public void repairTable_WhenStoredMetadataEqualsDesired_ShouldNotAddTableMetadata()
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata metadata = sampleTableMetadata();
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
    when(tableMetadataService.getTableMetadata(connection, namespace, table)).thenReturn(metadata);
    JdbcAdmin adminSpy = spy(createJdbcAdmin());

    // Act
    adminSpy.repairTable(namespace, table, metadata, Collections.emptyMap());

    // Assert: physical repair still runs, but the metadata write is skipped
    verify(adminSpy).createTableInternal(connection, namespace, table, metadata, true);
    verify(adminSpy, never()).addTableMetadata(connection, namespace, table, metadata, true, true);
  }

  @Test
  public void repairTable_WhenStoredMetadataDiffersFromDesired_ShouldAddTableMetadata()
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata desired = sampleTableMetadata();
    TableMetadata stored =
        TableMetadata.newBuilder().addPartitionKey("c1").addColumn("c1", DataType.INT).build();
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
    when(tableMetadataService.getTableMetadata(connection, namespace, table)).thenReturn(stored);
    JdbcAdmin adminSpy = spy(createJdbcAdmin());

    // Act
    adminSpy.repairTable(namespace, table, desired, Collections.emptyMap());

    // Assert
    verify(adminSpy).addTableMetadata(connection, namespace, table, desired, true, true);
  }

  @Test
  public void repairTable_WhenStoredMetadataAbsent_ShouldAddTableMetadata()
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata metadata = sampleTableMetadata();
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
    when(tableMetadataService.getTableMetadata(connection, namespace, table)).thenReturn(null);
    JdbcAdmin adminSpy = spy(createJdbcAdmin());

    // Act
    adminSpy.repairTable(namespace, table, metadata, Collections.emptyMap());

    // Assert
    verify(adminSpy).addTableMetadata(connection, namespace, table, metadata, true, true);
  }

  @Test
  public void repairTable_WhenReadingStoredMetadataThrowsRuntimeException_ShouldFailOpenAndWrite()
      throws SQLException, ExecutionException {
    // Arrange: a corrupt metadata row makes the read throw a RuntimeException (not a SQLException),
    // e.g. DataType.valueOf on a corrupted value. The guard must fail open and write.
    String namespace = "my_ns";
    String table = "foo_table";
    TableMetadata metadata = sampleTableMetadata();
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
    when(tableMetadataService.getTableMetadata(connection, namespace, table))
        .thenThrow(new IllegalArgumentException("corrupted"));
    JdbcAdmin adminSpy = spy(createJdbcAdmin());

    // Act
    adminSpy.repairTable(namespace, table, metadata, Collections.emptyMap());

    // Assert: no exception propagates and the metadata is rewritten
    verify(adminSpy).addTableMetadata(connection, namespace, table, metadata, true, true);
  }

  @Test
  public void
      createMetadataTableIfNotExists_WithInternalDbError_forMysql_shouldThrowInternalDbError()
          throws SQLException {
    createTableMetadataTableIfNotExists_WithInternalDbError_forX_shouldThrowInternalDbError(
        RdbEngine.MYSQL, new SQLNonTransientConnectionException(""));
  }

  @Test
  public void
      createMetadataTableIfNotExists_WithInternalDbError_forPostgresql_shouldThrowInternalDbError()
          throws SQLException {
    createTableMetadataTableIfNotExists_WithInternalDbError_forX_shouldThrowInternalDbError(
        RdbEngine.POSTGRESQL, new PSQLException("", PSQLState.CONNECTION_FAILURE));
  }

  @Test
  public void
      createMetadataTableIfNotExists_WithInternalDbError_forSqlite_shouldThrowInternalDbError()
          throws SQLException {
    createTableMetadataTableIfNotExists_WithInternalDbError_forX_shouldThrowInternalDbError(
        RdbEngine.SQLITE, new SQLiteException("", SQLiteErrorCode.SQLITE_IOERR));
  }

  private void
      createTableMetadataTableIfNotExists_WithInternalDbError_forX_shouldThrowInternalDbError(
          RdbEngine rdbEngine, SQLException internalDbError) throws SQLException {
    // Arrange
    when(connection.createStatement()).thenThrow(internalDbError);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    // Assert
    assertThatThrownBy(() -> admin.createTableMetadataTableIfNotExists(connection))
        .isInstanceOf(internalDbError.getClass());
  }

  @Test
  public void truncateTable_forMysql_shouldExecuteTruncateTableStatement()
      throws SQLException, ExecutionException {
    truncateTable_forX_shouldExecuteTruncateTableStatement(
        RdbEngine.MYSQL, "TRUNCATE TABLE `my_ns`.`foo_table`");
  }

  @Test
  public void truncateTable_forPostgresql_shouldExecuteTruncateTableStatement()
      throws SQLException, ExecutionException {
    truncateTable_forX_shouldExecuteTruncateTableStatement(
        RdbEngine.POSTGRESQL, "TRUNCATE TABLE \"my_ns\".\"foo_table\"");
  }

  @Test
  public void truncateTable_forSqlServer_shouldExecuteTruncateTableStatement()
      throws SQLException, ExecutionException {
    truncateTable_forX_shouldExecuteTruncateTableStatement(
        RdbEngine.SQL_SERVER, "TRUNCATE TABLE [my_ns].[foo_table]");
  }

  @Test
  public void truncateTable_forOracle_shouldExecuteTruncateTableStatement()
      throws SQLException, ExecutionException {
    truncateTable_forX_shouldExecuteTruncateTableStatement(
        RdbEngine.ORACLE, "TRUNCATE TABLE \"my_ns\".\"foo_table\"");
  }

  @Test
  public void truncateTable_forSqlite_shouldExecuteTruncateTableStatement()
      throws SQLException, ExecutionException {
    truncateTable_forX_shouldExecuteTruncateTableStatement(
        RdbEngine.SQLITE, "DELETE FROM \"my_ns$foo_table\"");
  }

  @Test
  public void truncateTable_forDb2_shouldExecuteTruncateTableStatement()
      throws SQLException, ExecutionException {
    truncateTable_forX_shouldExecuteTruncateTableStatement(
        RdbEngine.DB2, "TRUNCATE TABLE \"my_ns\".\"foo_table\" IMMEDIATE");
  }

  @Test
  public void truncateTable_forSpanner_shouldExecuteTruncateTableStatement()
      throws SQLException, ExecutionException {
    truncateTable_forX_shouldExecuteTruncateTableStatement(
        RdbEngine.SPANNER, "DELETE FROM \"my_ns\".\"foo_table\" WHERE TRUE");
  }

  private void truncateTable_forX_shouldExecuteTruncateTableStatement(
      RdbEngine rdbEngine, String expectedTruncateTableStatement)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    Statement truncateTableStatement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(truncateTableStatement);
    when(dataSource.getConnection()).thenReturn(connection);

    // Act
    admin.truncateTable(namespace, table);

    // Assert
    verify(truncateTableStatement).execute(expectedTruncateTableStatement);
  }

  @Test
  public void truncateTable_VirtualTableExists_ShouldTruncateSourceTables() throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";

    when(dataSource.getConnection()).thenReturn(connection);

    VirtualTableInfo virtualTableInfo = mock(VirtualTableInfo.class);
    when(virtualTableInfo.getLeftSourceNamespaceName()).thenReturn(leftSourceNamespace);
    when(virtualTableInfo.getLeftSourceTableName()).thenReturn(leftSourceTable);
    when(virtualTableInfo.getRightSourceNamespaceName()).thenReturn(rightSourceNamespace);
    when(virtualTableInfo.getRightSourceTableName()).thenReturn(rightSourceTable);

    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(virtualTableInfo);

    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);

    ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    admin.truncateTable(namespace, table);

    // Assert
    verify(statement, times(2)).execute(sqlCaptor.capture());
    List<String> executedSqls = sqlCaptor.getAllValues();
    assertThat(executedSqls).hasSize(2);
    assertThat(executedSqls.get(0)).isEqualTo("TRUNCATE TABLE `ns`.`left_table`");
    assertThat(executedSqls.get(1)).isEqualTo("TRUNCATE TABLE `ns`.`right_table`");
  }

  @Test
  public void truncateTable_SQLExceptionThrown_ShouldThrowExecutionException() throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";

    when(dataSource.getConnection()).thenReturn(connection);

    VirtualTableInfo virtualTableInfo = mock(VirtualTableInfo.class);
    when(virtualTableInfo.getLeftSourceNamespaceName()).thenReturn(leftSourceNamespace);
    when(virtualTableInfo.getLeftSourceTableName()).thenReturn(leftSourceTable);
    when(virtualTableInfo.getRightSourceNamespaceName()).thenReturn(rightSourceNamespace);
    when(virtualTableInfo.getRightSourceTableName()).thenReturn(rightSourceTable);

    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(virtualTableInfo);

    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);

    SQLException sqlException = new SQLException("SQL error occurred");
    when(statement.execute(anyString())).thenThrow(sqlException);

    JdbcAdmin admin = createJdbcAdmin();

    // Act Assert
    assertThatThrownBy(() -> admin.truncateTable(namespace, table))
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
  }

  @Test
  public void dropTable_forMysqlWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata()
      throws Exception {
    dropTable_forXWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata(
        RdbEngine.MYSQL,
        "DROP TABLE `my_ns`.`foo_table`",
        "DELETE FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name` = 'my_ns.foo_table'",
        "SELECT DISTINCT `full_table_name` FROM `" + METADATA_SCHEMA + "`.`metadata`",
        "DROP TABLE `" + METADATA_SCHEMA + "`.`metadata`");
  }

  @Test
  public void
      dropTable_forPostgresqlWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata()
          throws Exception {
    dropTable_forXWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata(
        RdbEngine.POSTGRESQL,
        "DROP TABLE \"my_ns\".\"foo_table\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "\".\"metadata\"",
        "DROP TABLE \"" + METADATA_SCHEMA + "\".\"metadata\"");
  }

  @Test
  public void
      dropTable_forSqlServerWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata()
          throws Exception {
    dropTable_forXWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata(
        RdbEngine.SQL_SERVER,
        "DROP TABLE [my_ns].[foo_table]",
        "DELETE FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name] = 'my_ns.foo_table'",
        "SELECT DISTINCT [full_table_name] FROM [" + METADATA_SCHEMA + "].[metadata]",
        "DROP TABLE [" + METADATA_SCHEMA + "].[metadata]");
  }

  @Test
  public void dropTable_forOracleWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata()
      throws Exception {
    dropTable_forXWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata(
        RdbEngine.ORACLE,
        "DROP TABLE \"my_ns\".\"foo_table\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "\".\"metadata\"",
        "DROP TABLE \"" + METADATA_SCHEMA + "\".\"metadata\"");
  }

  @Test
  public void dropTable_forSqliteWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata()
      throws Exception {
    dropTable_forXWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata(
        RdbEngine.SQLITE,
        "DROP TABLE \"my_ns$foo_table\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "$metadata\"",
        "DROP TABLE \"" + METADATA_SCHEMA + "$metadata\"");
  }

  @Test
  public void dropTable_forDb2WithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata()
      throws Exception {
    dropTable_forXWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata(
        RdbEngine.DB2,
        "DROP TABLE \"my_ns\".\"foo_table\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "\".\"metadata\"",
        "DROP TABLE \"" + METADATA_SCHEMA + "\".\"metadata\"");
  }

  @Test
  public void dropTable_forSpannerWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata()
      throws Exception {
    dropTable_forXWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata(
        RdbEngine.SPANNER,
        "DROP TABLE \"my_ns\".\"foo_table\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "\".\"metadata\"",
        "DROP TABLE \"" + METADATA_SCHEMA + "\".\"metadata\"");
  }

  private void dropTable_forXWithNoMoreMetadataAfterDeletion_shouldDropTableAndDeleteMetadata(
      RdbEngine rdbEngine, String... expectedSqlStatements) throws Exception {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.next()).thenReturn(false);

    List<Statement> mockedStatements = new ArrayList<>();
    for (String expectedSqlStatement : expectedSqlStatements) {
      Statement mock = mock(Statement.class);
      mockedStatements.add(mock);
      if (expectedSqlStatement.startsWith("SELECT ")) {
        when(mock.executeQuery(any())).thenReturn(resultSet);
      }
    }

    when(connection.createStatement())
        .thenReturn(
            mockedStatements.get(0),
            mockedStatements.subList(1, mockedStatements.size()).toArray(new Statement[0]));
    when(dataSource.getConnection()).thenReturn(connection);

    // Mock the table metadata fetch issued by JdbcAdmin.dropTableInternal before the DROP.
    PreparedStatement metadataSelectStatement = mock(PreparedStatement.class);
    ResultSet metadataResultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.TEXT.toString(), "PARTITION", null, false));
    when(metadataSelectStatement.executeQuery()).thenReturn(metadataResultSet);
    when(connection.prepareStatement(any()))
        .thenReturn(checkPreparedStatement, metadataSelectStatement);

    ResultSet resultSetForSelectAllNamespacesTable =
        mockResultSet(
            new SelectNamespaceNameFromNamespaceTableResultSetMocker.Row(METADATA_SCHEMA),
            new SelectNamespaceNameFromNamespaceTableResultSetMocker.Row(namespace));
    when(mockedStatements.get(mockedStatements.size() - 1).executeQuery(anyString()))
        .thenReturn(resultSetForSelectAllNamespacesTable);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.dropTable(namespace, table);

    // Assert
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      if (expectedSqlStatements[i].startsWith("SELECT ")) {
        verify(mockedStatements.get(i)).executeQuery(expectedSqlStatements[i]);
      } else {
        verify(mockedStatements.get(i)).execute(expectedSqlStatements[i]);
      }
    }
  }

  @Test
  public void
      dropTable_forMysqlWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable()
          throws Exception {
    dropTable_forXWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable(
        RdbEngine.MYSQL,
        "DROP TABLE `my_ns`.`foo_table`",
        "DELETE FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name` = 'my_ns.foo_table'",
        "SELECT DISTINCT `full_table_name` FROM `" + METADATA_SCHEMA + "`.`metadata`");
  }

  @Test
  public void
      dropTable_forPostgresqlWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable()
          throws Exception {
    dropTable_forXWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable(
        RdbEngine.POSTGRESQL,
        "DROP TABLE \"my_ns\".\"foo_table\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "\".\"metadata\"");
  }

  @Test
  public void
      dropTable_forSqlServerWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable()
          throws Exception {
    dropTable_forXWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable(
        RdbEngine.SQL_SERVER,
        "DROP TABLE [my_ns].[foo_table]",
        "DELETE FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name] = 'my_ns.foo_table'",
        "SELECT DISTINCT [full_table_name] FROM [" + METADATA_SCHEMA + "].[metadata]");
  }

  @Test
  public void
      dropTable_forOracleWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable()
          throws Exception {
    dropTable_forXWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable(
        RdbEngine.ORACLE,
        "DROP TABLE \"my_ns\".\"foo_table\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "\".\"metadata\"");
  }

  @Test
  public void
      dropTable_forSqliteWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable()
          throws Exception {
    dropTable_forXWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable(
        RdbEngine.SQLITE,
        "DROP TABLE \"my_ns$foo_table\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "$metadata\"");
  }

  @Test
  public void
      dropTable_forDb2WithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable()
          throws Exception {
    dropTable_forXWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable(
        RdbEngine.DB2,
        "DROP TABLE \"my_ns\".\"foo_table\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "\".\"metadata\"");
  }

  @Test
  public void
      dropTable_forSpannerWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable()
          throws Exception {
    dropTable_forXWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable(
        RdbEngine.SPANNER,
        "DROP TABLE \"my_ns\".\"foo_table\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'my_ns.foo_table'",
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "\".\"metadata\"");
  }

  private void
      dropTable_forXWithOtherMetadataAfterDeletion_ShouldDropTableAndDeleteMetadataButNotMetadataTable(
          RdbEngine rdbEngine, String... expectedSqlStatements) throws Exception {
    // Arrange
    String namespace = "my_ns";
    String table = "foo_table";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.next()).thenReturn(true);

    List<Statement> mockedStatements = new ArrayList<>();
    for (String expectedSqlStatement : expectedSqlStatements) {
      Statement mock = mock(Statement.class);
      mockedStatements.add(mock);
      if (expectedSqlStatement.startsWith("SELECT ")) {
        when(mock.executeQuery(any())).thenReturn(resultSet);
      }
    }

    when(connection.createStatement())
        .thenReturn(
            mockedStatements.get(0),
            mockedStatements.subList(1, mockedStatements.size()).toArray(new Statement[0]));
    when(dataSource.getConnection()).thenReturn(connection);

    // Mock the table metadata fetch issued by JdbcAdmin.dropTableInternal before the DROP.
    PreparedStatement metadataSelectStatement = mock(PreparedStatement.class);
    ResultSet metadataResultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.TEXT.toString(), "PARTITION", null, false));
    when(metadataSelectStatement.executeQuery()).thenReturn(metadataResultSet);
    when(connection.prepareStatement(any()))
        .thenReturn(checkPreparedStatement, metadataSelectStatement);

    ResultSet resultSetForSelectAllNamespacesTable =
        mockResultSet(
            new SelectNamespaceNameFromNamespaceTableResultSetMocker.Row(METADATA_SCHEMA),
            new SelectNamespaceNameFromNamespaceTableResultSetMocker.Row(namespace));
    when(mockedStatements.get(mockedStatements.size() - 1).executeQuery(anyString()))
        .thenReturn(resultSetForSelectAllNamespacesTable);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.dropTable(namespace, table);

    // Assert
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      if (expectedSqlStatements[i].startsWith("SELECT ")) {
        verify(mockedStatements.get(i)).executeQuery(expectedSqlStatements[i]);
      } else {
        verify(mockedStatements.get(i)).execute(expectedSqlStatements[i]);
      }
    }
  }

  @Test
  public void dropTable_VirtualTableExists_ShouldDropViewAndDeleteMetadata() throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";

    when(dataSource.getConnection()).thenReturn(connection);

    VirtualTableInfo virtualTableInfo = mock(VirtualTableInfo.class);
    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(virtualTableInfo);

    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);

    doNothing()
        .when(virtualTableMetadataService)
        .deleteFromVirtualTablesTable(any(Connection.class), eq(namespace), eq(table));
    doNothing()
        .when(virtualTableMetadataService)
        .deleteVirtualTablesTableIfEmpty(any(Connection.class));

    ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    admin.dropTable(namespace, table);

    // Assert
    verify(statement).execute(sqlCaptor.capture());
    String executedSql = sqlCaptor.getValue();
    assertThat(executedSql).isEqualTo("DROP VIEW `ns`.`vtable`");
    verify(virtualTableMetadataService)
        .deleteFromVirtualTablesTable(eq(connection), eq(namespace), eq(table));
    verify(virtualTableMetadataService).deleteVirtualTablesTableIfEmpty(eq(connection));
  }

  @Test
  public void dropTable_SourceTableUsedByVirtualTable_ShouldThrowIllegalArgumentException()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "source_table";

    when(dataSource.getConnection()).thenReturn(connection);

    // Not a virtual table itself
    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(null);

    // But used as a source table
    VirtualTableInfo virtualTableInfo1 = mock(VirtualTableInfo.class);
    when(virtualTableInfo1.getNamespaceName()).thenReturn("ns");
    when(virtualTableInfo1.getTableName()).thenReturn("vtable1");

    VirtualTableInfo virtualTableInfo2 = mock(VirtualTableInfo.class);
    when(virtualTableInfo2.getNamespaceName()).thenReturn("ns");
    when(virtualTableInfo2.getTableName()).thenReturn("vtable2");

    List<VirtualTableInfo> virtualTableInfos = Arrays.asList(virtualTableInfo1, virtualTableInfo2);

    when(virtualTableMetadataService.getVirtualTableInfosBySourceTable(
            connection, namespace, table))
        .thenReturn(virtualTableInfos);

    JdbcAdmin admin = createJdbcAdmin();

    // Act Assert
    assertThatThrownBy(() -> admin.dropTable(namespace, table))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("ns.source_table")
        .hasMessageContaining("ns.vtable1")
        .hasMessageContaining("ns.vtable2");
  }

  @Test
  public void dropTable_SQLExceptionThrown_ShouldThrowExecutionException() throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";

    when(dataSource.getConnection()).thenReturn(connection);

    VirtualTableInfo virtualTableInfo = mock(VirtualTableInfo.class);
    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(virtualTableInfo);

    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);

    SQLException sqlException = new SQLException("SQL error occurred");
    when(statement.execute(anyString())).thenThrow(sqlException);

    JdbcAdmin admin = createJdbcAdmin();

    // Act Assert
    assertThatThrownBy(() -> admin.dropTable(namespace, table))
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
  }

  @Test
  public void dropNamespace_WithOnlyNamespaceSchemaLeftForMysql_shouldDropSchemaAndNamespacesTable()
      throws Exception {
    dropNamespace_WithOnlyNamespaceSchemaLeftForX_shouldDropSchemaAndNamespacesTable(
        RdbEngine.MYSQL,
        "DROP SCHEMA `my_ns`",
        "DELETE FROM `" + METADATA_SCHEMA + "`.`namespaces` WHERE `namespace_name` = ?",
        "SELECT * FROM `" + METADATA_SCHEMA + "`.`namespaces`",
        "DROP TABLE `" + METADATA_SCHEMA + "`.`namespaces`",
        "DROP SCHEMA `" + METADATA_SCHEMA + "`");
  }

  @Test
  public void
      dropNamespace_WithOnlyNamespaceSchemaLeftForPostgresql_shouldDropSchemaAndNamespacesTable()
          throws Exception {
    dropNamespace_WithOnlyNamespaceSchemaLeftForX_shouldDropSchemaAndNamespacesTable(
        RdbEngine.POSTGRESQL,
        "DROP SCHEMA \"my_ns\"",
        "DELETE FROM \"" + METADATA_SCHEMA + "\".\"namespaces\" WHERE \"namespace_name\" = ?",
        "SELECT * FROM \"" + METADATA_SCHEMA + "\".\"namespaces\"",
        "DROP TABLE \"" + METADATA_SCHEMA + "\".\"namespaces\"",
        "DROP SCHEMA \"" + METADATA_SCHEMA + "\"");
  }

  @Test
  public void
      dropNamespace_WithOnlyNamespaceSchemaLeftForSqlServer_shouldDropSchemaAndNamespacesTable()
          throws Exception {
    dropNamespace_WithOnlyNamespaceSchemaLeftForX_shouldDropSchemaAndNamespacesTable(
        RdbEngine.SQL_SERVER,
        "DROP SCHEMA [my_ns]",
        "DELETE FROM [" + METADATA_SCHEMA + "].[namespaces] WHERE [namespace_name] = ?",
        "SELECT * FROM [" + METADATA_SCHEMA + "].[namespaces]",
        "DROP TABLE [" + METADATA_SCHEMA + "].[namespaces]",
        "DROP SCHEMA [" + METADATA_SCHEMA + "]");
  }

  @Test
  public void
      dropNamespace_WithOnlyNamespaceSchemaLeftForOracle_shouldDropSchemaAndNamespacesTable()
          throws Exception {
    dropNamespace_WithOnlyNamespaceSchemaLeftForX_shouldDropSchemaAndNamespacesTable(
        RdbEngine.ORACLE,
        "DROP USER \"my_ns\"",
        "DELETE FROM \"" + METADATA_SCHEMA + "\".\"namespaces\" WHERE \"namespace_name\" = ?",
        "SELECT * FROM \"" + METADATA_SCHEMA + "\".\"namespaces\"",
        "DROP TABLE \"" + METADATA_SCHEMA + "\".\"namespaces\"",
        "DROP USER \"" + METADATA_SCHEMA + "\"");
  }

  @Test
  public void dropNamespace_WithOnlyNamespaceSchemaLeftForDb2_shouldDropSchemaAndNamespacesTable()
      throws Exception {
    dropNamespace_WithOnlyNamespaceSchemaLeftForX_shouldDropSchemaAndNamespacesTable(
        RdbEngine.DB2,
        "DROP SCHEMA \"my_ns\" RESTRICT",
        "DELETE FROM \"" + METADATA_SCHEMA + "\".\"namespaces\" WHERE \"namespace_name\" = ?",
        "SELECT * FROM \"" + METADATA_SCHEMA + "\".\"namespaces\"",
        "DROP TABLE \"" + METADATA_SCHEMA + "\".\"namespaces\"",
        "DROP SCHEMA \"" + METADATA_SCHEMA + "\" RESTRICT");
  }

  @Test
  public void dropNamespace_forSqlite_shouldDropNamespace() throws Exception {
    // Arrange
    String deleteFromNamespaceTableQuery =
        "DELETE FROM \"" + METADATA_SCHEMA + "$namespaces\" WHERE \"namespace_name\" = ?";
    String selectAllFromNamespaceTableQuery =
        "SELECT * FROM \"" + METADATA_SCHEMA + "$namespaces\"";
    String dropNamespaceTableQuery = "DROP TABLE \"" + METADATA_SCHEMA + "$namespaces\"";

    String namespace = "my_ns";
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.SQLITE);

    Connection connection = mock(Connection.class);
    PreparedStatement deleteFromNamespaceTablePrepStmt = mock(PreparedStatement.class);
    Statement selectAllFromNamespaceTablePrepStmt = mock(Statement.class);
    Statement dropNamespaceTableStmt = mock(Statement.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement())
        .thenReturn(selectAllFromNamespaceTablePrepStmt, dropNamespaceTableStmt);
    when(connection.prepareStatement(anyString())).thenReturn(deleteFromNamespaceTablePrepStmt);
    when(dataSource.getConnection()).thenReturn(connection);
    // Only the metadata schema is left
    ResultSet resultSet1 =
        mockResultSet(
            new SelectNamespaceNameFromNamespaceTableResultSetMocker.Row(METADATA_SCHEMA));
    when(selectAllFromNamespaceTablePrepStmt.executeQuery(anyString())).thenReturn(resultSet1);

    // Act
    admin.dropNamespace(namespace);

    // Assert
    verify(deleteFromNamespaceTablePrepStmt).setString(1, namespace);
    verify(connection).prepareStatement(deleteFromNamespaceTableQuery);
    verify(selectAllFromNamespaceTablePrepStmt).executeQuery(selectAllFromNamespaceTableQuery);
    verify(dropNamespaceTableStmt).execute(dropNamespaceTableQuery);
  }

  private void dropNamespace_WithOnlyNamespaceSchemaLeftForX_shouldDropSchemaAndNamespacesTable(
      RdbEngine rdbEngine,
      String dropNamespaceQuery,
      String deleteFromNamespaceTableQuery,
      String selectAllFromNamespaceTableQuery,
      String dropNamespaceTableQuery,
      String dropMetadataSchemaQuery)
      throws Exception {
    // Arrange
    String namespace = "my_ns";
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    Connection connection = mock(Connection.class);
    Statement dropNamespaceStmt = mock(Statement.class);
    PreparedStatement isNamespaceEmptyStatementMock = mock(PreparedStatement.class);
    PreparedStatement deleteFromNamespaceTablePrepStmt = mock(PreparedStatement.class);
    PreparedStatement getInternalTableNamesStatementMock = mock(PreparedStatement.class);
    Statement selectAllFromNamespaceTablePrepStmt = mock(Statement.class);
    Statement dropNamespaceTableStmt = mock(Statement.class);
    Statement dropMetadataSchemaStmt = mock(Statement.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement())
        .thenReturn(
            dropNamespaceStmt,
            selectAllFromNamespaceTablePrepStmt,
            dropNamespaceTableStmt,
            dropMetadataSchemaStmt);
    // Mock for isNamespaceEmpty() check - returns empty ResultSet (namespace is empty)
    ResultSet emptyResultSet = mock(ResultSet.class);
    when(emptyResultSet.next()).thenReturn(false);
    when(isNamespaceEmptyStatementMock.executeQuery()).thenReturn(emptyResultSet);
    // Mock for getInternalTableNames() check - returns empty ResultSet (no tables in metadata
    // schema)
    ResultSet emptyInternalTablesResultSet = mock(ResultSet.class);
    when(emptyInternalTablesResultSet.next()).thenReturn(false);
    when(getInternalTableNamesStatementMock.executeQuery())
        .thenReturn(emptyInternalTablesResultSet);
    when(connection.prepareStatement(anyString()))
        .thenReturn(
            isNamespaceEmptyStatementMock,
            deleteFromNamespaceTablePrepStmt,
            getInternalTableNamesStatementMock);
    when(dataSource.getConnection()).thenReturn(connection);
    // Only the metadata schema is left
    ResultSet resultSet =
        mockResultSet(
            new SelectNamespaceNameFromNamespaceTableResultSetMocker.Row(METADATA_SCHEMA));
    when(selectAllFromNamespaceTablePrepStmt.executeQuery(anyString())).thenReturn(resultSet);

    // Act
    admin.dropNamespace(namespace);

    // Assert
    verify(dropNamespaceStmt).execute(dropNamespaceQuery);
    verify(deleteFromNamespaceTablePrepStmt).setString(1, namespace);
    verify(connection).prepareStatement(deleteFromNamespaceTableQuery);
    verify(deleteFromNamespaceTablePrepStmt).executeUpdate();
    verify(selectAllFromNamespaceTablePrepStmt).executeQuery(selectAllFromNamespaceTableQuery);
    verify(dropNamespaceTableStmt).execute(dropNamespaceTableQuery);
    verify(dropMetadataSchemaStmt).execute(dropMetadataSchemaQuery);
  }

  @Test
  public void dropNamespace_WithOtherNamespaceLeftForMysql_shouldOnlyDropNamespace()
      throws Exception {
    dropNamespace_WithOtherNamespaceLeftForX_shouldOnlyDropNamespace(
        RdbEngine.MYSQL,
        "DROP SCHEMA `my_ns`",
        "DELETE FROM `" + METADATA_SCHEMA + "`.`namespaces` WHERE `namespace_name` = ?",
        "SELECT * FROM `" + METADATA_SCHEMA + "`.`namespaces`");
  }

  @Test
  public void dropNamespace_WithOtherNamespaceLeftForPostgresql_shouldOnlyDropNamespace()
      throws Exception {
    dropNamespace_WithOtherNamespaceLeftForX_shouldOnlyDropNamespace(
        RdbEngine.POSTGRESQL,
        "DROP SCHEMA \"my_ns\"",
        "DELETE FROM \"" + METADATA_SCHEMA + "\".\"namespaces\" WHERE \"namespace_name\" = ?",
        "SELECT * FROM \"" + METADATA_SCHEMA + "\".\"namespaces\"");
  }

  @Test
  public void dropNamespace_WithOtherNamespaceLeftForSqlServer_shouldOnlyDropNamespace()
      throws Exception {
    dropNamespace_WithOtherNamespaceLeftForX_shouldOnlyDropNamespace(
        RdbEngine.SQL_SERVER,
        "DROP SCHEMA [my_ns]",
        "DELETE FROM [" + METADATA_SCHEMA + "].[namespaces] WHERE [namespace_name] = ?",
        "SELECT * FROM [" + METADATA_SCHEMA + "].[namespaces]");
  }

  @Test
  public void dropNamespace_WithOtherNamespaceLeftForOracle_shouldOnlyDropNamespace()
      throws Exception {
    dropNamespace_WithOtherNamespaceLeftForX_shouldOnlyDropNamespace(
        RdbEngine.ORACLE,
        "DROP USER \"my_ns\"",
        "DELETE FROM \"" + METADATA_SCHEMA + "\".\"namespaces\" WHERE \"namespace_name\" = ?",
        "SELECT * FROM \"" + METADATA_SCHEMA + "\".\"namespaces\"");
  }

  @Test
  public void dropNamespace_WithOtherNamespaceLeftForSqlLite_shouldOnlyDropNamespace()
      throws Exception {
    dropNamespace_WithOtherNamespaceLeftForX_shouldOnlyDropNamespace(
        RdbEngine.SQLITE,
        "unused",
        "DELETE FROM \"" + METADATA_SCHEMA + "$namespaces\" WHERE \"namespace_name\" = ?",
        "SELECT * FROM \"" + METADATA_SCHEMA + "$namespaces\"");
  }

  @Test
  public void dropNamespace_WithOtherNamespaceLeftForDb2_shouldOnlyDropNamespace()
      throws Exception {
    dropNamespace_WithOtherNamespaceLeftForX_shouldOnlyDropNamespace(
        RdbEngine.DB2,
        "DROP SCHEMA \"my_ns\" RESTRICT",
        "DELETE FROM \"" + METADATA_SCHEMA + "\".\"namespaces\" WHERE \"namespace_name\" = ?",
        "SELECT * FROM \"" + METADATA_SCHEMA + "\".\"namespaces\"");
  }

  private void dropNamespace_WithOtherNamespaceLeftForX_shouldOnlyDropNamespace(
      RdbEngine rdbEngine,
      String dropNamespaceStatement,
      String deleteFromNamespaceTable,
      String selectNamespaceStatement)
      throws Exception {
    // Arrange
    String namespace = "my_ns";
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    Connection connection = mock(Connection.class);
    Statement dropNamespaceStatementMock = mock(Statement.class);
    PreparedStatement deleteFromNamespaceTableMock = mock(PreparedStatement.class);
    Statement selectNamespaceStatementMock = mock(Statement.class);
    if (rdbEngine != RdbEngine.SQLITE) {
      PreparedStatement getTableNamesPrepStmt = mock(PreparedStatement.class);
      PreparedStatement getInternalTableNamesStatementMock = mock(PreparedStatement.class);
      when(connection.createStatement())
          .thenReturn(dropNamespaceStatementMock, selectNamespaceStatementMock);
      ResultSet emptyResultSet = mock(ResultSet.class);
      when(emptyResultSet.next()).thenReturn(false);
      when(getTableNamesPrepStmt.executeQuery()).thenReturn(emptyResultSet);
      // Mock for getInternalTableNames() check - returns non-empty ResultSet (namespaces table
      // exists)
      ResultSet nonEmptyInternalTablesResultSet = mock(ResultSet.class);
      when(nonEmptyInternalTablesResultSet.next()).thenReturn(true, false);
      when(nonEmptyInternalTablesResultSet.getString(1)).thenReturn("namespaces");
      when(getInternalTableNamesStatementMock.executeQuery())
          .thenReturn(nonEmptyInternalTablesResultSet);
      when(connection.prepareStatement(anyString()))
          .thenReturn(
              getTableNamesPrepStmt,
              deleteFromNamespaceTableMock,
              getInternalTableNamesStatementMock);
    } else {
      when(connection.createStatement()).thenReturn(selectNamespaceStatementMock);
      when(connection.prepareStatement(anyString())).thenReturn(deleteFromNamespaceTableMock);
    }
    when(dataSource.getConnection()).thenReturn(connection);
    // Namespaces table contains other namespaces
    ResultSet resultSet =
        mockResultSet(
            new SelectFullTableNameFromMetadataTableResultSetMocker.Row(namespace + ".tbl1"));
    when(selectNamespaceStatementMock.executeQuery(anyString())).thenReturn(resultSet);

    // Act
    admin.dropNamespace(namespace);

    // Assert
    if (rdbEngine != RdbEngine.SQLITE) {
      verify(dropNamespaceStatementMock).execute(dropNamespaceStatement);
    }
    verify(connection).prepareStatement(deleteFromNamespaceTable);
    verify(deleteFromNamespaceTableMock).setString(1, namespace);
    verify(deleteFromNamespaceTableMock).executeUpdate();
    verify(selectNamespaceStatementMock).executeQuery(selectNamespaceStatement);
  }

  @Test
  public void dropNamespace_WithNonScalarDBTableLeftForMysql_ShouldThrowIllegalArgumentException()
      throws Exception {
    dropNamespace_WithNonScalarDBTableLeftForX_ShouldThrowIllegalArgumentException(RdbEngine.MYSQL);
  }

  @Test
  public void
      dropNamespace_WithNonScalarDBTableLeftForPostgresql_ShouldThrowIllegalArgumentException()
          throws Exception {
    dropNamespace_WithNonScalarDBTableLeftForX_ShouldThrowIllegalArgumentException(
        RdbEngine.POSTGRESQL);
  }

  @Test
  public void
      dropNamespace_WithNonScalarDBTableLeftForSqlServer_ShouldThrowIllegalArgumentException()
          throws Exception {
    dropNamespace_WithNonScalarDBTableLeftForX_ShouldThrowIllegalArgumentException(
        RdbEngine.SQL_SERVER);
  }

  @Test
  public void dropNamespace_WithNonScalarDBTableLeftForOracle_ShouldThrowIllegalArgumentException()
      throws Exception {
    dropNamespace_WithNonScalarDBTableLeftForX_ShouldThrowIllegalArgumentException(
        RdbEngine.ORACLE);
  }

  @Test
  public void
      dropNamespace_WithNonScalarDBTableLeftForSqlite_ShouldThrowIllegalArgumentException() {
    // Do nothing. SQLite does not have a concept of namespaces.
  }

  @Test
  public void dropNamespace_WithNonScalarDBTableLeftForDb2_ShouldThrowIllegalArgumentException()
      throws Exception {
    dropNamespace_WithNonScalarDBTableLeftForX_ShouldThrowIllegalArgumentException(RdbEngine.DB2);
  }

  private void dropNamespace_WithNonScalarDBTableLeftForX_ShouldThrowIllegalArgumentException(
      RdbEngine rdbEngine) throws Exception {
    // Arrange
    String namespace = "my_ns";
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    Connection connection = mock(Connection.class);
    Statement dropNamespaceStatementMock = mock(Statement.class);
    PreparedStatement deleteFromNamespaceTableMock = mock(PreparedStatement.class);
    Statement selectNamespaceStatementMock = mock(Statement.class);
    PreparedStatement getTableNamesPrepStmt = mock(PreparedStatement.class);
    when(connection.createStatement())
        .thenReturn(dropNamespaceStatementMock, selectNamespaceStatementMock);
    ResultSet emptyResultSet = mock(ResultSet.class);
    when(emptyResultSet.next()).thenReturn(true).thenReturn(false);
    when(getTableNamesPrepStmt.executeQuery()).thenReturn(emptyResultSet);
    when(connection.prepareStatement(anyString()))
        .thenReturn(getTableNamesPrepStmt, deleteFromNamespaceTableMock);
    when(dataSource.getConnection()).thenReturn(connection);
    // Namespaces table does not contain other namespaces
    ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.next()).thenReturn(false);
    when(selectNamespaceStatementMock.executeQuery(anyString())).thenReturn(resultSet);

    // Act Assert
    assertThatCode(() -> admin.dropNamespace(namespace))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void getNamespaceTableNames_forMysql_ShouldReturnTableNames() throws Exception {
    getNamespaceTableNames_forX_ShouldReturnTableNames(
        RdbEngine.MYSQL,
        "SELECT DISTINCT `full_table_name` FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name` LIKE ?");
  }

  @Test
  public void getNamespaceTableNames_forPostgresql_ShouldReturnTableNames() throws Exception {
    getNamespaceTableNames_forX_ShouldReturnTableNames(
        RdbEngine.POSTGRESQL,
        "SELECT DISTINCT \"full_table_name\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" LIKE ?");
  }

  @Test
  public void getNamespaceTableNames_forSqlServer_ShouldReturnTableNames() throws Exception {
    getNamespaceTableNames_forX_ShouldReturnTableNames(
        RdbEngine.SQL_SERVER,
        "SELECT DISTINCT [full_table_name] FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name] LIKE ?");
  }

  @Test
  public void getNamespaceTableNames_forOracle_ShouldReturnTableNames() throws Exception {
    getNamespaceTableNames_forX_ShouldReturnTableNames(
        RdbEngine.ORACLE,
        "SELECT DISTINCT \"full_table_name\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" LIKE ?");
  }

  @Test
  public void getNamespaceTableNames_forSqlite_ShouldReturnTableNames() throws Exception {
    getNamespaceTableNames_forX_ShouldReturnTableNames(
        RdbEngine.SQLITE,
        "SELECT DISTINCT \"full_table_name\" FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\" LIKE ?");
  }

  @Test
  public void getNamespaceTableNames_forDb2_ShouldReturnTableNames() throws Exception {
    getNamespaceTableNames_forX_ShouldReturnTableNames(
        RdbEngine.DB2,
        "SELECT DISTINCT \"full_table_name\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" LIKE ?");
  }

  @Test
  public void getNamespaceTableNames_forSpanner_ShouldReturnTableNames() throws Exception {
    getNamespaceTableNames_forX_ShouldReturnTableNames(
        RdbEngine.SPANNER,
        "SELECT DISTINCT \"full_table_name\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" LIKE ?");
  }

  private void getNamespaceTableNames_forX_ShouldReturnTableNames(
      RdbEngine rdbEngine, String expectedSelectStatement) throws Exception {
    // Arrange
    String namespace = "ns1";
    String table1 = "t1";
    String table2 = "t2";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    ResultSet resultSet = mock(ResultSet.class);

    // Everytime the ResultSet.next() method will be called, the ResultSet.getXXX methods call be
    // mocked to return the current row data
    doAnswer(
            new SelectFullTableNameFromMetadataTableResultSetMocker(
                Arrays.asList(
                    new SelectFullTableNameFromMetadataTableResultSetMocker.Row(namespace + ".t1"),
                    new SelectFullTableNameFromMetadataTableResultSetMocker.Row(
                        namespace + ".t2"))))
        .when(resultSet)
        .next();
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    when(preparedStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, preparedStatement);
    when(dataSource.getConnection()).thenReturn(connection);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    Set<String> actualTableNames = admin.getNamespaceTableNames(namespace);

    // Assert
    verifyConnectionSetToReadOnly(connection, rdbEngine);
    verify(connection).prepareStatement(expectedSelectStatement);
    assertThat(actualTableNames).containsExactly(table1, table2);
    verify(preparedStatement).setString(1, namespace + ".%");
  }

  @ParameterizedTest
  @EnumSource(RdbEngine.class)
  public void getNamespaceTableNames_WhenMetadataTableDoesNotExist_ShouldReturnEmptySet(
      RdbEngine rdbEngine) throws Exception {
    // Arrange
    String namespace = "ns1";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(false); // metadata table does not exist

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    when(dataSource.getConnection()).thenReturn(connection);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    Set<String> actualTableNames = admin.getNamespaceTableNames(namespace);

    // Assert
    assertThat(actualTableNames).isEmpty();
    verify(selectStatement, never()).executeQuery();
  }

  @Test
  public void getNamespaceTableNames_RegularAndVirtualTablesExist_ShouldReturnBoth()
      throws Exception {
    // Arrange
    String namespace = "ns";

    when(dataSource.getConnection()).thenReturn(connection);

    Set<String> regularTables = new HashSet<>(Arrays.asList("table1", "table2"));
    Set<String> virtualTables = new HashSet<>(Arrays.asList("vtable1", "vtable2"));

    when(tableMetadataService.getNamespaceTableNames(connection, namespace))
        .thenReturn(regularTables);
    when(virtualTableMetadataService.getNamespaceTableNames(connection, namespace))
        .thenReturn(virtualTables);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    Set<String> result = admin.getNamespaceTableNames(namespace);

    // Assert
    assertThat(result).containsExactlyInAnyOrder("table1", "table2", "vtable1", "vtable2");
    verify(tableMetadataService).getNamespaceTableNames(eq(connection), eq(namespace));
    verify(virtualTableMetadataService).getNamespaceTableNames(eq(connection), eq(namespace));
  }

  @Test
  public void getNamespaceTableNames_OnlyRegularTablesExist_ShouldReturnRegularTablesOnly()
      throws Exception {
    // Arrange
    String namespace = "ns";

    when(dataSource.getConnection()).thenReturn(connection);

    Set<String> regularTables = new HashSet<>(Arrays.asList("table1", "table2"));
    Set<String> virtualTables = Collections.emptySet();

    when(tableMetadataService.getNamespaceTableNames(connection, namespace))
        .thenReturn(regularTables);
    when(virtualTableMetadataService.getNamespaceTableNames(connection, namespace))
        .thenReturn(virtualTables);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    Set<String> result = admin.getNamespaceTableNames(namespace);

    // Assert
    assertThat(result).containsExactlyInAnyOrder("table1", "table2");
    verify(tableMetadataService).getNamespaceTableNames(eq(connection), eq(namespace));
    verify(virtualTableMetadataService).getNamespaceTableNames(eq(connection), eq(namespace));
  }

  @Test
  public void getNamespaceTableNames_OnlyVirtualTablesExist_ShouldReturnVirtualTablesOnly()
      throws Exception {
    // Arrange
    String namespace = "ns";

    when(dataSource.getConnection()).thenReturn(connection);

    Set<String> regularTables = Collections.emptySet();
    Set<String> virtualTables = new HashSet<>(Arrays.asList("vtable1", "vtable2"));

    when(tableMetadataService.getNamespaceTableNames(connection, namespace))
        .thenReturn(regularTables);
    when(virtualTableMetadataService.getNamespaceTableNames(connection, namespace))
        .thenReturn(virtualTables);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    Set<String> result = admin.getNamespaceTableNames(namespace);

    // Assert
    assertThat(result).containsExactlyInAnyOrder("vtable1", "vtable2");
    verify(tableMetadataService).getNamespaceTableNames(eq(connection), eq(namespace));
    verify(virtualTableMetadataService).getNamespaceTableNames(eq(connection), eq(namespace));
  }

  @Test
  public void getNamespaceTableNames_NoTablesExist_ShouldReturnEmptySet() throws Exception {
    // Arrange
    String namespace = "ns";

    when(dataSource.getConnection()).thenReturn(connection);

    Set<String> regularTables = Collections.emptySet();
    Set<String> virtualTables = Collections.emptySet();

    when(tableMetadataService.getNamespaceTableNames(connection, namespace))
        .thenReturn(regularTables);
    when(virtualTableMetadataService.getNamespaceTableNames(connection, namespace))
        .thenReturn(virtualTables);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    Set<String> result = admin.getNamespaceTableNames(namespace);

    // Assert
    assertThat(result).isEmpty();
    verify(tableMetadataService).getNamespaceTableNames(eq(connection), eq(namespace));
    verify(virtualTableMetadataService).getNamespaceTableNames(eq(connection), eq(namespace));
  }

  @Test
  public void getNamespaceTableNames_SQLExceptionThrown_ShouldThrowExecutionException()
      throws Exception {
    // Arrange
    String namespace = "ns";

    when(dataSource.getConnection()).thenReturn(connection);

    SQLException sqlException = new SQLException("SQL error occurred");

    when(tableMetadataService.getNamespaceTableNames(connection, namespace))
        .thenThrow(sqlException);

    JdbcAdmin admin = createJdbcAdmin();

    // Act Assert
    assertThatThrownBy(() -> admin.getNamespaceTableNames(namespace))
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
  }

  @Test
  public void namespaceExists_forMysqlWithExistingNamespace_shouldReturnTrue() throws Exception {
    namespaceExists_forXWithExistingNamespace_ShouldReturnTrue(
        RdbEngine.MYSQL,
        "SELECT 1 FROM `" + METADATA_SCHEMA + "`.`namespaces` WHERE `namespace_name` = ?");
  }

  @Test
  public void namespaceExists_forPostgresqlWithExistingNamespace_shouldReturnTrue()
      throws Exception {
    namespaceExists_forXWithExistingNamespace_ShouldReturnTrue(
        RdbEngine.POSTGRESQL,
        "SELECT 1 FROM \"" + METADATA_SCHEMA + "\".\"namespaces\" WHERE \"namespace_name\" = ?");
  }

  @Test
  public void namespaceExists_forSqlServerWithExistingNamespace_shouldReturnTrue()
      throws Exception {
    namespaceExists_forXWithExistingNamespace_ShouldReturnTrue(
        RdbEngine.SQL_SERVER,
        "SELECT 1 FROM [" + METADATA_SCHEMA + "].[namespaces] WHERE [namespace_name] = ?");
  }

  @Test
  public void namespaceExists_forOracleWithExistingNamespace_shouldReturnTrue() throws Exception {
    namespaceExists_forXWithExistingNamespace_ShouldReturnTrue(
        RdbEngine.ORACLE,
        "SELECT 1 FROM \"" + METADATA_SCHEMA + "\".\"namespaces\" WHERE \"namespace_name\" = ?");
  }

  @Test
  public void namespaceExists_forSqliteWithExistingNamespace_shouldReturnTrue() throws Exception {
    namespaceExists_forXWithExistingNamespace_ShouldReturnTrue(
        RdbEngine.SQLITE,
        "SELECT 1 FROM \"" + METADATA_SCHEMA + "$namespaces\" WHERE \"namespace_name\" = ?");
  }

  @Test
  public void namespaceExists_forDb2WithExistingNamespace_shouldReturnTrue() throws Exception {
    namespaceExists_forXWithExistingNamespace_ShouldReturnTrue(
        RdbEngine.DB2,
        "SELECT 1 FROM \"" + METADATA_SCHEMA + "\".\"namespaces\" WHERE \"namespace_name\" = ?");
  }

  @Test
  public void namespaceExists_forSpannerWithExistingNamespace_shouldReturnTrue() throws Exception {
    namespaceExists_forXWithExistingNamespace_ShouldReturnTrue(
        RdbEngine.SPANNER,
        "SELECT 1 FROM \"" + METADATA_SCHEMA + "\".\"namespaces\" WHERE \"namespace_name\" = ?");
  }

  private void namespaceExists_forXWithExistingNamespace_ShouldReturnTrue(
      RdbEngine rdbEngine, String expectedSelectStatement) throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    Connection connection = mock(Connection.class);
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet results = mock(ResultSet.class);

    when(dataSource.getConnection()).thenReturn(connection);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    when(results.next()).thenReturn(true);
    when(selectStatement.executeQuery()).thenReturn(results);

    // Act
    // Assert
    assertThat(admin.namespaceExists(namespace)).isTrue();

    verifyConnectionSetToReadOnly(connection, rdbEngine);
    verify(selectStatement).executeQuery();
    verify(connection).prepareStatement(expectedSelectStatement);
    verify(selectStatement).setString(1, namespace);
  }

  @ParameterizedTest
  @EnumSource(RdbEngine.class)
  public void namespaceExists_WhenMetadataTableDoesNotExist_ShouldReturnFalse(RdbEngine rdbEngine)
      throws Exception {
    // Arrange
    String namespace = "my_ns";
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    Connection connection = mock(Connection.class);
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    PreparedStatement selectStatement = mock(PreparedStatement.class);

    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(false); // namespaces metadata table does not exist

    // Act
    boolean exists = admin.namespaceExists(namespace);

    // Assert
    assertThat(exists).isFalse();
    verify(selectStatement, never()).executeQuery();
  }

  @Test
  public void createIndex_ForColumnTypeWithoutRequiredAlterationForMysql_ShouldCreateIndexProperly()
      throws Exception {
    createIndex_ForColumnTypeWithoutRequiredAlterationForX_ShouldCreateIndexProperly(
        RdbEngine.MYSQL,
        "SELECT `column_name`,`data_type`,`key_type`,`clustering_order`,`indexed` FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name`=? ORDER BY `ordinal_position` ASC",
        "CREATE INDEX `index_my_ns_my_tbl_my_column` ON `my_ns`.`my_tbl` (`my_column`)",
        "UPDATE `"
            + METADATA_SCHEMA
            + "`.`metadata` SET `indexed`=true WHERE `full_table_name`='my_ns.my_tbl' AND `column_name`='my_column'");
  }

  @Test
  public void
      createIndex_ForColumnTypeWithoutRequiredAlterationForPostgresql_ShouldCreateIndexProperly()
          throws Exception {
    createIndex_ForColumnTypeWithoutRequiredAlterationForX_ShouldCreateIndexProperly(
        RdbEngine.POSTGRESQL,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "CREATE INDEX \"index_my_ns_my_tbl_my_column\" ON \"my_ns\".\"my_tbl\" (\"my_column\")",
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=true WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  @Test
  public void
      createIndex_ForColumnTypeWithoutRequiredAlterationForSqlServer_ShouldCreateIndexProperly()
          throws Exception {
    createIndex_ForColumnTypeWithoutRequiredAlterationForX_ShouldCreateIndexProperly(
        RdbEngine.SQL_SERVER,
        "SELECT [column_name],[data_type],[key_type],[clustering_order],[indexed] FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name]=? ORDER BY [ordinal_position] ASC",
        "CREATE INDEX [index_my_ns_my_tbl_my_column] ON [my_ns].[my_tbl] ([my_column])",
        "UPDATE ["
            + METADATA_SCHEMA
            + "].[metadata] SET [indexed]=1 WHERE [full_table_name]='my_ns.my_tbl' AND [column_name]='my_column'");
  }

  @Test
  public void
      createIndex_ForColumnTypeWithoutRequiredAlterationForOracle_ShouldCreateIndexProperly()
          throws Exception {
    createIndex_ForColumnTypeWithoutRequiredAlterationForX_ShouldCreateIndexProperly(
        RdbEngine.ORACLE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "CREATE INDEX \"my_ns\".\"index_my_ns_my_tbl_my_column\" ON \"my_ns\".\"my_tbl\" (\"my_column\")",
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=1 WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  @Test
  public void
      createIndex_ForColumnTypeWithoutRequiredAlterationForSqlite_ShouldCreateIndexProperly()
          throws Exception {
    createIndex_ForColumnTypeWithoutRequiredAlterationForX_ShouldCreateIndexProperly(
        RdbEngine.SQLITE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "CREATE INDEX \"index_my_ns_my_tbl_my_column\" ON \"my_ns$my_tbl\" (\"my_column\")",
        "UPDATE \""
            + METADATA_SCHEMA
            + "$metadata\" SET \"indexed\"=TRUE WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  @Test
  public void createIndex_ForColumnTypeWithoutRequiredAlterationForDb2_ShouldCreateIndexProperly()
      throws Exception {
    createIndex_ForColumnTypeWithoutRequiredAlterationForX_ShouldCreateIndexProperly(
        RdbEngine.DB2,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "CREATE INDEX \"my_ns\".\"index_my_ns_my_tbl_my_column\" ON \"my_ns\".\"my_tbl\" (\"my_column\")",
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=true WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  private void createIndex_ForColumnTypeWithoutRequiredAlterationForX_ShouldCreateIndexProperly(
      RdbEngine rdbEngine,
      String expectedGetTableMetadataStatement,
      String expectedCreateIndexStatement,
      String expectedUpdateTableMetadataStatement)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    String table = "my_tbl";
    String indexColumn = "my_column";
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.BOOLEAN.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                indexColumn, DataType.BOOLEAN.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    Statement statement = mock(Statement.class);

    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);

    // Act
    admin.createIndex(namespace, table, indexColumn, Collections.emptyMap());

    // Assert
    verify(connection).prepareStatement(expectedGetTableMetadataStatement);
    verify(selectStatement).setString(1, getFullTableName(namespace, table));

    verify(connection, times(2)).createStatement();
    ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(statement, times(2)).execute(captor.capture());
    assertThat(captor.getAllValues().get(0)).isEqualTo(expectedCreateIndexStatement);
    assertThat(captor.getAllValues().get(1)).isEqualTo(expectedUpdateTableMetadataStatement);
  }

  @Test
  public void
      createIndex_forColumnTypeWithRequiredAlterationForMysql_ShouldAlterColumnAndCreateIndexProperly()
          throws Exception {
    createIndex_forColumnTypeWithRequiredAlterationForX_ShouldAlterColumnAndCreateIndexProperly(
        RdbEngine.MYSQL,
        "SELECT `column_name`,`data_type`,`key_type`,`clustering_order`,`indexed` FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name`=? ORDER BY `ordinal_position` ASC",
        new String[] {"ALTER TABLE `my_ns`.`my_tbl` MODIFY `my_column` VARCHAR(128)"},
        "CREATE INDEX `index_my_ns_my_tbl_my_column` ON `my_ns`.`my_tbl` (`my_column`)",
        "UPDATE `"
            + METADATA_SCHEMA
            + "`.`metadata` SET `indexed`=true WHERE `full_table_name`='my_ns.my_tbl' AND `column_name`='my_column'");
  }

  @Test
  public void
      createIndex_forColumnTypeWithRequiredAlterationForPostgresql_ShouldAlterColumnAndCreateIndexProperly()
          throws Exception {
    createIndex_forColumnTypeWithRequiredAlterationForX_ShouldAlterColumnAndCreateIndexProperly(
        RdbEngine.POSTGRESQL,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        new String[] {
          "ALTER TABLE \"my_ns\".\"my_tbl\" ALTER COLUMN \"my_column\" TYPE VARCHAR(10485760)"
        },
        "CREATE INDEX \"index_my_ns_my_tbl_my_column\" ON \"my_ns\".\"my_tbl\" (\"my_column\")",
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=true WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  @Test
  public void
      createIndex_forColumnTypeWithRequiredAlterationForOracle_ShouldAlterColumnAndCreateIndexProperly()
          throws Exception {
    createIndex_forColumnTypeWithRequiredAlterationForX_ShouldAlterColumnAndCreateIndexProperly(
        RdbEngine.ORACLE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        new String[] {"ALTER TABLE \"my_ns\".\"my_tbl\" MODIFY ( \"my_column\" VARCHAR2(128) )"},
        "CREATE INDEX \"my_ns\".\"index_my_ns_my_tbl_my_column\" ON \"my_ns\".\"my_tbl\" (\"my_column\")",
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=1 WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  @Test
  public void
      createIndex_forColumnTypeWithRequiredAlterationForSqlite_ShouldAlterColumnAndCreateIndexProperly() {
    // SQLite does not require column type change on CREATE INDEX.
  }

  @Test
  public void
      createIndex_forColumnTypeWithRequiredAlterationForDb2_ShouldAlterColumnAndCreateIndexProperly()
          throws Exception {
    createIndex_forColumnTypeWithRequiredAlterationForX_ShouldAlterColumnAndCreateIndexProperly(
        RdbEngine.DB2,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        new String[] {
          "ALTER TABLE \"my_ns\".\"my_tbl\" ALTER COLUMN \"my_column\" SET DATA TYPE VARCHAR(128)",
          "CALL SYSPROC.ADMIN_CMD('REORG TABLE \"my_ns\".\"my_tbl\"')"
        },
        "CREATE INDEX \"my_ns\".\"index_my_ns_my_tbl_my_column\" ON \"my_ns\".\"my_tbl\" (\"my_column\")",
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=true WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  private void
      createIndex_forColumnTypeWithRequiredAlterationForX_ShouldAlterColumnAndCreateIndexProperly(
          RdbEngine rdbEngine,
          String expectedGetTableMetadataStatement,
          String[] expectedAlterColumnTypeStatements,
          String expectedCreateIndexStatement,
          String expectedUpdateTableMetadataStatement)
          throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    String table = "my_tbl";
    String indexColumn = "my_column";
    JdbcAdmin admin = createJdbcAdminWithoutCatalogCollations(rdbEngine);

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.BOOLEAN.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                indexColumn, DataType.TEXT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);

    Statement statement = mock(Statement.class);

    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);

    // Act
    admin.createIndex(namespace, table, indexColumn, Collections.emptyMap());

    // Assert
    verify(connection).prepareStatement(expectedGetTableMetadataStatement);
    verify(selectStatement).setString(1, getFullTableName(namespace, table));

    verify(connection, times(2 + expectedAlterColumnTypeStatements.length)).createStatement();
    ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(statement, times(2 + expectedAlterColumnTypeStatements.length))
        .execute(captor.capture());
    for (int i = 0; i < expectedAlterColumnTypeStatements.length; i++) {
      assertThat(captor.getAllValues().get(i)).isEqualTo(expectedAlterColumnTypeStatements[i]);
    }
    assertThat(captor.getAllValues().get(expectedAlterColumnTypeStatements.length))
        .isEqualTo(expectedCreateIndexStatement);
    assertThat(captor.getAllValues().get(expectedAlterColumnTypeStatements.length + 1))
        .isEqualTo(expectedUpdateTableMetadataStatement);
  }

  @Test
  public void
      createIndex_VirtualTableWithColumnInLeftSourceTable_ShouldCreateIndexOnLeftSourceTable()
          throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";
    String columnName = "col1";

    when(dataSource.getConnection()).thenReturn(connection);

    VirtualTableInfo virtualTableInfo = mock(VirtualTableInfo.class);
    when(virtualTableInfo.getLeftSourceNamespaceName()).thenReturn(leftSourceNamespace);
    when(virtualTableInfo.getLeftSourceTableName()).thenReturn(leftSourceTable);
    when(virtualTableInfo.getRightSourceNamespaceName()).thenReturn(rightSourceNamespace);
    when(virtualTableInfo.getRightSourceTableName()).thenReturn(rightSourceTable);

    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(virtualTableInfo);

    TableMetadata leftSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.TEXT)
            .addColumn("col1", DataType.INT)
            .build();

    TableMetadata rightSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.TEXT)
            .addColumn("col2", DataType.INT)
            .build();

    when(tableMetadataService.getTableMetadata(connection, leftSourceNamespace, leftSourceTable))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataService.getTableMetadata(connection, rightSourceNamespace, rightSourceTable))
        .thenReturn(rightSourceTableMetadata);

    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    admin.createIndex(namespace, table, columnName, Collections.emptyMap());

    // Assert
    verify(virtualTableMetadataService)
        .getVirtualTableInfo(eq(connection), eq(namespace), eq(table));
    verify(tableMetadataService)
        .getTableMetadata(eq(connection), eq(leftSourceNamespace), eq(leftSourceTable));

    ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(statement).execute(captor.capture());
    assertThat(captor.getValue())
        .isEqualTo("CREATE INDEX `index_ns_left_table_col1` ON `ns`.`left_table` (`col1`)");
    verify(tableMetadataService)
        .updateTableMetadata(
            eq(connection), eq(leftSourceNamespace), eq(leftSourceTable), eq(columnName), eq(true));
  }

  @Test
  public void
      createIndex_VirtualTableWithColumnInRightSourceTable_ShouldCreateIndexOnRightSourceTable()
          throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";
    String columnName = "col2";

    when(dataSource.getConnection()).thenReturn(connection);

    VirtualTableInfo virtualTableInfo = mock(VirtualTableInfo.class);
    when(virtualTableInfo.getLeftSourceNamespaceName()).thenReturn(leftSourceNamespace);
    when(virtualTableInfo.getLeftSourceTableName()).thenReturn(leftSourceTable);
    when(virtualTableInfo.getRightSourceNamespaceName()).thenReturn(rightSourceNamespace);
    when(virtualTableInfo.getRightSourceTableName()).thenReturn(rightSourceTable);

    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(virtualTableInfo);

    TableMetadata leftSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.TEXT)
            .addColumn("col1", DataType.INT)
            .build();

    TableMetadata rightSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.TEXT)
            .addColumn("col2", DataType.INT)
            .build();

    when(tableMetadataService.getTableMetadata(connection, leftSourceNamespace, leftSourceTable))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataService.getTableMetadata(connection, rightSourceNamespace, rightSourceTable))
        .thenReturn(rightSourceTableMetadata);

    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    admin.createIndex(namespace, table, columnName, Collections.emptyMap());

    // Assert
    verify(virtualTableMetadataService)
        .getVirtualTableInfo(eq(connection), eq(namespace), eq(table));
    verify(tableMetadataService)
        .getTableMetadata(eq(connection), eq(leftSourceNamespace), eq(leftSourceTable));
    verify(tableMetadataService)
        .getTableMetadata(eq(connection), eq(rightSourceNamespace), eq(rightSourceTable));

    ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(statement).execute(captor.capture());
    assertThat(captor.getValue())
        .isEqualTo("CREATE INDEX `index_ns_right_table_col2` ON `ns`.`right_table` (`col2`)");
    verify(tableMetadataService)
        .updateTableMetadata(
            eq(connection),
            eq(rightSourceNamespace),
            eq(rightSourceTable),
            eq(columnName),
            eq(true));
  }

  @Test
  public void createIndex_VirtualTableWithPrimaryKeyColumn_ShouldCreateIndexOnBothSourceTables()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";
    String columnName = "pk1";

    when(dataSource.getConnection()).thenReturn(connection);

    VirtualTableInfo virtualTableInfo = mock(VirtualTableInfo.class);
    when(virtualTableInfo.getLeftSourceNamespaceName()).thenReturn(leftSourceNamespace);
    when(virtualTableInfo.getLeftSourceTableName()).thenReturn(leftSourceTable);
    when(virtualTableInfo.getRightSourceNamespaceName()).thenReturn(rightSourceNamespace);
    when(virtualTableInfo.getRightSourceTableName()).thenReturn(rightSourceTable);

    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(virtualTableInfo);

    TableMetadata leftSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.INT)
            .addColumn("col1", DataType.INT)
            .build();

    TableMetadata rightSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.INT)
            .addColumn("col2", DataType.INT)
            .build();

    when(tableMetadataService.getTableMetadata(connection, leftSourceNamespace, leftSourceTable))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataService.getTableMetadata(connection, rightSourceNamespace, rightSourceTable))
        .thenReturn(rightSourceTableMetadata);

    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    admin.createIndex(namespace, table, columnName, Collections.emptyMap());

    // Assert
    verify(virtualTableMetadataService)
        .getVirtualTableInfo(eq(connection), eq(namespace), eq(table));
    verify(tableMetadataService)
        .getTableMetadata(eq(connection), eq(leftSourceNamespace), eq(leftSourceTable));
    verify(tableMetadataService)
        .getTableMetadata(eq(connection), eq(rightSourceNamespace), eq(rightSourceTable));

    ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(statement, times(2)).execute(captor.capture());
    assertThat(captor.getAllValues())
        .containsExactly(
            "CREATE INDEX `index_ns_left_table_pk1` ON `ns`.`left_table` (`pk1`)",
            "CREATE INDEX `index_ns_right_table_pk1` ON `ns`.`right_table` (`pk1`)");
    verify(tableMetadataService)
        .updateTableMetadata(
            eq(connection), eq(leftSourceNamespace), eq(leftSourceTable), eq(columnName), eq(true));
    verify(tableMetadataService)
        .updateTableMetadata(
            eq(connection),
            eq(rightSourceNamespace),
            eq(rightSourceTable),
            eq(columnName),
            eq(true));
  }

  @Test
  public void createIndex_SQLExceptionThrown_ShouldThrowExecutionException() throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String columnName = "col1";

    when(dataSource.getConnection()).thenReturn(connection);

    SQLException sqlException = new SQLException("SQL error occurred");
    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenThrow(sqlException);

    JdbcAdmin admin = createJdbcAdmin();

    // Act Assert
    assertThatThrownBy(
            () -> admin.createIndex(namespace, table, columnName, Collections.emptyMap()))
        .isInstanceOf(ExecutionException.class)
        .hasMessageContaining("Creating the secondary index")
        .hasMessageContaining(columnName)
        .hasMessageContaining(getFullTableName(namespace, table))
        .hasCause(sqlException);
  }

  @Test
  public void dropIndex_forColumnTypeWithoutRequiredAlterationForMysql_ShouldDropIndexProperly()
      throws Exception {
    dropIndex_forColumnTypeWithoutRequiredAlterationForX_ShouldDropIndexProperly(
        RdbEngine.MYSQL,
        "SELECT `column_name`,`data_type`,`key_type`,`clustering_order`,`indexed` FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name`=? ORDER BY `ordinal_position` ASC",
        "DROP INDEX `index_my_ns_my_tbl_my_column` ON `my_ns`.`my_tbl`",
        "UPDATE `"
            + METADATA_SCHEMA
            + "`.`metadata` SET `indexed`=false WHERE `full_table_name`='my_ns.my_tbl' AND `column_name`='my_column'");
  }

  @Test
  public void
      dropIndex_forColumnTypeWithoutRequiredAlterationForPostgresql_ShouldDropIndexProperly()
          throws Exception {
    dropIndex_forColumnTypeWithoutRequiredAlterationForX_ShouldDropIndexProperly(
        RdbEngine.POSTGRESQL,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "DROP INDEX \"my_ns\".\"index_my_ns_my_tbl_my_column\"",
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=false WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  @Test
  public void dropIndex_forColumnTypeWithoutRequiredAlterationForServer_ShouldDropIndexProperly()
      throws Exception {
    dropIndex_forColumnTypeWithoutRequiredAlterationForX_ShouldDropIndexProperly(
        RdbEngine.SQL_SERVER,
        "SELECT [column_name],[data_type],[key_type],[clustering_order],[indexed] FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name]=? ORDER BY [ordinal_position] ASC",
        "DROP INDEX [index_my_ns_my_tbl_my_column] ON [my_ns].[my_tbl]",
        "UPDATE ["
            + METADATA_SCHEMA
            + "].[metadata] SET [indexed]=0 WHERE [full_table_name]='my_ns.my_tbl' AND [column_name]='my_column'");
  }

  @Test
  public void dropIndex_forColumnTypeWithoutRequiredAlterationForOracle_ShouldDropIndexProperly()
      throws Exception {
    dropIndex_forColumnTypeWithoutRequiredAlterationForX_ShouldDropIndexProperly(
        RdbEngine.ORACLE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "DROP INDEX \"my_ns\".\"index_my_ns_my_tbl_my_column\"",
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=0 WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  @Test
  public void dropIndex_forColumnTypeWithoutRequiredAlterationForSqlite_ShouldDropIndexProperly()
      throws Exception {
    dropIndex_forColumnTypeWithoutRequiredAlterationForX_ShouldDropIndexProperly(
        RdbEngine.SQLITE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "DROP INDEX \"index_my_ns_my_tbl_my_column\"",
        "UPDATE \""
            + METADATA_SCHEMA
            + "$metadata\" SET \"indexed\"=FALSE WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  @Test
  public void dropIndex_forColumnTypeWithoutRequiredAlterationForDb2_ShouldDropIndexProperly()
      throws Exception {
    dropIndex_forColumnTypeWithoutRequiredAlterationForX_ShouldDropIndexProperly(
        RdbEngine.DB2,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "DROP INDEX \"my_ns\".\"index_my_ns_my_tbl_my_column\"",
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=false WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  private void dropIndex_forColumnTypeWithoutRequiredAlterationForX_ShouldDropIndexProperly(
      RdbEngine rdbEngine,
      String expectedGetTableMetadataStatement,
      String expectedDropIndexStatement,
      String expectedUpdateTableMetadataStatement)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    String table = "my_tbl";
    String indexColumn = "my_column";
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.BOOLEAN.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                indexColumn, DataType.BOOLEAN.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);

    Statement statement = mock(Statement.class);

    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);

    // Act
    admin.dropIndex(namespace, table, indexColumn);

    // Assert
    verify(connection).prepareStatement(expectedGetTableMetadataStatement);
    verify(selectStatement).setString(1, getFullTableName(namespace, table));

    verify(connection, times(2)).createStatement();
    ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(statement, times(2)).execute(captor.capture());
    assertThat(captor.getAllValues().get(0)).isEqualTo(expectedDropIndexStatement);
    assertThat(captor.getAllValues().get(1)).isEqualTo(expectedUpdateTableMetadataStatement);
  }

  @Test
  public void dropIndex_forColumnTypeWithRequiredAlterationForMysql_ShouldDropIndexProperly()
      throws Exception {
    dropIndex_forColumnTypeWithRequiredAlterationForX_ShouldDropIndexProperly(
        RdbEngine.MYSQL,
        "SELECT `column_name`,`data_type`,`key_type`,`clustering_order`,`indexed` FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name`=? ORDER BY `ordinal_position` ASC",
        "DROP INDEX `index_my_ns_my_tbl_my_column` ON `my_ns`.`my_tbl`",
        new String[] {"ALTER TABLE `my_ns`.`my_tbl` MODIFY `my_column` LONGTEXT"},
        "UPDATE `"
            + METADATA_SCHEMA
            + "`.`metadata` SET `indexed`=false WHERE `full_table_name`='my_ns.my_tbl' AND `column_name`='my_column'");
  }

  @Test
  public void dropIndex_forColumnTypeWithRequiredAlterationForPostgresql_ShouldDropIndexProperly()
      throws Exception {
    dropIndex_forColumnTypeWithRequiredAlterationForX_ShouldDropIndexProperly(
        RdbEngine.POSTGRESQL,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "DROP INDEX \"my_ns\".\"index_my_ns_my_tbl_my_column\"",
        new String[] {"ALTER TABLE \"my_ns\".\"my_tbl\" ALTER COLUMN \"my_column\" TYPE TEXT"},
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=false WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  @Test
  public void dropIndex_forColumnTypeWithRequiredAlterationForOracle_ShouldDropIndexProperly()
      throws Exception {
    dropIndex_forColumnTypeWithRequiredAlterationForX_ShouldDropIndexProperly(
        RdbEngine.ORACLE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "DROP INDEX \"my_ns\".\"index_my_ns_my_tbl_my_column\"",
        new String[] {"ALTER TABLE \"my_ns\".\"my_tbl\" MODIFY ( \"my_column\" VARCHAR2(4000) )"},
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=0 WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  @Test
  public void dropIndex_forColumnTypeWithRequiredAlterationForSqlite_ShouldDropIndexProperly() {
    // SQLite does not require column type change on CREATE INDEX.
  }

  @Test
  public void dropIndex_forColumnTypeWithRequiredAlterationForDb2_ShouldDropIndexProperly()
      throws Exception {
    dropIndex_forColumnTypeWithRequiredAlterationForX_ShouldDropIndexProperly(
        RdbEngine.DB2,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "DROP INDEX \"my_ns\".\"index_my_ns_my_tbl_my_column\"",
        new String[] {
          "ALTER TABLE \"my_ns\".\"my_tbl\" ALTER COLUMN \"my_column\" SET DATA TYPE VARCHAR(32672)",
          "CALL SYSPROC.ADMIN_CMD('REORG TABLE \"my_ns\".\"my_tbl\"')"
        },
        "UPDATE \""
            + METADATA_SCHEMA
            + "\".\"metadata\" SET \"indexed\"=false WHERE \"full_table_name\"='my_ns.my_tbl' AND \"column_name\"='my_column'");
  }

  private void dropIndex_forColumnTypeWithRequiredAlterationForX_ShouldDropIndexProperly(
      RdbEngine rdbEngine,
      String expectedGetTableMetadataStatement,
      String expectedDropIndexStatement,
      String[] expectedAlterColumnStatements,
      String expectedUpdateTableMetadataStatement)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    String table = "my_tbl";
    String indexColumn = "my_column";
    JdbcAdmin admin = createJdbcAdminWithoutCatalogCollations(rdbEngine);

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.BOOLEAN.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                indexColumn, DataType.TEXT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);

    Statement statement = mock(Statement.class);

    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);

    // Act
    admin.dropIndex(namespace, table, indexColumn);

    // Assert
    verify(connection).prepareStatement(expectedGetTableMetadataStatement);
    verify(selectStatement).setString(1, getFullTableName(namespace, table));

    verify(connection, times(2 + expectedAlterColumnStatements.length)).createStatement();
    ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(statement, times(2 + expectedAlterColumnStatements.length)).execute(captor.capture());
    assertThat(captor.getAllValues().get(0)).isEqualTo(expectedDropIndexStatement);
    for (int i = 0; i < expectedAlterColumnStatements.length; i++) {
      assertThat(captor.getAllValues().get(i + 1)).isEqualTo(expectedAlterColumnStatements[i]);
    }
    assertThat(captor.getAllValues().get(expectedAlterColumnStatements.length + 1))
        .isEqualTo(expectedUpdateTableMetadataStatement);
  }

  @Test
  public void createIndex_PostgresqlTextColumnWithNonBinaryCollation_ShouldKeepCollation()
      throws SQLException, ExecutionException {
    // Arrange
    Statement statement = arrangePostgresqlTextColumnWithUndIcuCollation();
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.POSTGRESQL);

    // Act
    admin.createIndex("my_ns", "foo_table", "c1", Collections.emptyMap());

    // Assert
    verify(statement)
        .execute(
            "ALTER TABLE \"my_ns\".\"foo_table\" ALTER COLUMN \"c1\" TYPE VARCHAR(10485760) COLLATE \"pg_catalog\".\"und-x-icu\"");
  }

  @Test
  public void dropIndex_PostgresqlTextColumnWithNonBinaryCollation_ShouldKeepCollation()
      throws SQLException, ExecutionException {
    // Arrange
    Statement statement = arrangePostgresqlTextColumnWithUndIcuCollation();
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.POSTGRESQL);

    // Act
    admin.dropIndex("my_ns", "foo_table", "c1");

    // Assert
    verify(statement)
        .execute(
            "ALTER TABLE \"my_ns\".\"foo_table\" ALTER COLUMN \"c1\" TYPE TEXT COLLATE \"pg_catalog\".\"und-x-icu\"");
  }

  private Statement arrangePostgresqlTextColumnWithUndIcuCollation() throws SQLException {
    return arrangePostgresqlTextColumnWithCollation("\"pg_catalog\".\"und-x-icu\"");
  }

  private Statement arrangePostgresqlTextColumnWithCollation(String collation) throws SQLException {
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c0", DataType.INT.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.TEXT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);

    ResultSet catalogResultSet = mock(ResultSet.class);
    when(catalogStatement.executeQuery()).thenReturn(catalogResultSet);
    when(catalogResultSet.next()).thenReturn(true, false);
    when(catalogResultSet.getString(1)).thenReturn(collation);

    when(connection.prepareStatement(any()))
        .thenReturn(checkPreparedStatement, selectStatement, catalogStatement);
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    return statement;
  }

  @Test
  public void createIndex_MysqlTextColumnWithNonBinaryCollation_ShouldKeepCollation()
      throws SQLException, ExecutionException {
    // Arrange
    Statement statement = arrangeMysqlTextColumnWithCatalogCollation(true);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.MYSQL);

    // Act
    admin.createIndex("my_ns", "foo_table", "c1", Collections.emptyMap());

    // Assert
    verify(statement)
        .execute(
            "ALTER TABLE `my_ns`.`foo_table` MODIFY `c1` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
  }

  @Test
  public void dropIndex_MysqlTextColumnWithNonBinaryCollation_ShouldKeepCollation()
      throws SQLException, ExecutionException {
    // Arrange
    Statement statement = arrangeMysqlTextColumnWithCatalogCollation(true);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.MYSQL);

    // Act
    admin.dropIndex("my_ns", "foo_table", "c1");

    // Assert
    verify(statement)
        .execute(
            "ALTER TABLE `my_ns`.`foo_table` MODIFY `c1` LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
  }

  @Test
  public void createIndex_MysqlTextColumn_ShouldReadTheCatalogForThatColumnOnly()
      throws SQLException, ExecutionException {
    // Arrange
    arrangeMysqlTextColumnWithCatalogCollation(true);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.MYSQL);

    // Act
    admin.createIndex("my_ns", "foo_table", "c1", Collections.emptyMap());

    // Assert
    verify(catalogStatement).setString(1, "my_ns");
    verify(catalogStatement).setString(2, "foo_table");
    verify(catalogStatement).setString(3, "c1");
  }

  @Test
  public void createIndex_MysqlCatalogReadHitsLockWaitTimeout_ShouldRetryAndKeepCollation()
      throws SQLException, ExecutionException {
    // Arrange
    SQLException lockWaitTimeout = new SQLException("Lock wait timeout exceeded", "HY000", 1205);
    Statement statement = arrangeMysqlTextColumnWithCatalogCollation(true, lockWaitTimeout);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.MYSQL);

    // Act
    admin.createIndex("my_ns", "foo_table", "c1", Collections.emptyMap());

    // Assert
    verify(statement)
        .execute(
            "ALTER TABLE `my_ns`.`foo_table` MODIFY `c1` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
  }

  @Test
  public void createIndex_ForColumnMissingFromCatalog_ShouldRestateBareType()
      throws SQLException, ExecutionException {
    // Arrange
    Statement statement = arrangeMysqlTextColumnWithCatalogCollation(false);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.MYSQL);

    // Act
    admin.createIndex("my_ns", "foo_table", "c1", Collections.emptyMap());

    // Assert
    verify(statement).execute("ALTER TABLE `my_ns`.`foo_table` MODIFY `c1` VARCHAR(128)");
  }

  private Statement arrangeMysqlTextColumnWithCatalogCollation(
      boolean columnInCatalog, SQLException... catalogReadFailures) throws SQLException {
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c0", DataType.INT.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.TEXT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);

    ResultSet catalogResultSet = mock(ResultSet.class);
    if (catalogReadFailures.length == 0) {
      when(catalogStatement.executeQuery()).thenReturn(catalogResultSet);
    } else {
      when(catalogStatement.executeQuery())
          .thenThrow(catalogReadFailures)
          .thenReturn(catalogResultSet);
    }
    when(catalogResultSet.next()).thenReturn(columnInCatalog);
    when(catalogResultSet.getString(1)).thenReturn("utf8mb4_0900_ai_ci");
    when(catalogResultSet.getString(2)).thenReturn("utf8mb4");

    when(connection.prepareStatement(any()))
        .thenReturn(checkPreparedStatement, selectStatement, catalogStatement);
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    return statement;
  }

  @Test
  public void dropIndex_WithLongIndexNameAndUndefinedIndexError_ShouldFallbackToOriginalName()
      throws Exception {
    // Arrange
    String namespace = "my_ns";
    String table = "my_tbl";
    String longColumn = "a_very_long_column_name_that_exceeds_the_maximum_index_name_length";
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.POSTGRESQL);

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.BOOLEAN.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                longColumn, DataType.BOOLEAN.toString(), null, null, true));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);

    Statement statement = mock(Statement.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);

    // The first execute (with shortened index name) throws undefined index error,
    // the second execute (with original long name) and the metadata update succeed
    String shortenedIndexName = JdbcAdmin.getIndexName(namespace, table, longColumn);
    String shortenedDropSql = "DROP INDEX \"" + namespace + "\".\"" + shortenedIndexName + "\"";
    String originalName = String.join("_", "index", namespace, table, longColumn);
    String fallbackDropSql = "DROP INDEX \"" + namespace + "\".\"" + originalName + "\"";
    PSQLException undefinedIndexError = new PSQLException("undefined", PSQLState.UNDEFINED_OBJECT);
    when(statement.execute(shortenedDropSql)).thenThrow(undefinedIndexError);
    when(statement.execute(fallbackDropSql)).thenReturn(false);

    // Act
    admin.dropIndex(namespace, table, longColumn);

    // Assert
    verify(statement).execute(shortenedDropSql);
    verify(statement).execute(fallbackDropSql);
  }

  @Test
  public void dropIndex_VirtualTableWithColumnInLeftSourceTable_ShouldDropIndexOnLeftSourceTable()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";
    String columnName = "col1";

    when(dataSource.getConnection()).thenReturn(connection);

    VirtualTableInfo virtualTableInfo = mock(VirtualTableInfo.class);
    when(virtualTableInfo.getLeftSourceNamespaceName()).thenReturn(leftSourceNamespace);
    when(virtualTableInfo.getLeftSourceTableName()).thenReturn(leftSourceTable);
    when(virtualTableInfo.getRightSourceNamespaceName()).thenReturn(rightSourceNamespace);
    when(virtualTableInfo.getRightSourceTableName()).thenReturn(rightSourceTable);

    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(virtualTableInfo);

    TableMetadata leftSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.TEXT)
            .addColumn("col1", DataType.INT)
            .build();

    TableMetadata rightSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.TEXT)
            .addColumn("col2", DataType.INT)
            .build();

    when(tableMetadataService.getTableMetadata(connection, leftSourceNamespace, leftSourceTable))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataService.getTableMetadata(connection, rightSourceNamespace, rightSourceTable))
        .thenReturn(rightSourceTableMetadata);

    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    admin.dropIndex(namespace, table, columnName);

    // Assert
    verify(virtualTableMetadataService)
        .getVirtualTableInfo(eq(connection), eq(namespace), eq(table));
    verify(tableMetadataService)
        .getTableMetadata(eq(connection), eq(leftSourceNamespace), eq(leftSourceTable));

    ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(statement).execute(captor.capture());
    assertThat(captor.getValue())
        .isEqualTo("DROP INDEX `index_ns_left_table_col1` ON `ns`.`left_table`");
    verify(tableMetadataService)
        .updateTableMetadata(
            eq(connection),
            eq(leftSourceNamespace),
            eq(leftSourceTable),
            eq(columnName),
            eq(false));
  }

  @Test
  public void dropIndex_VirtualTableWithColumnInRightSourceTable_ShouldDropIndexOnRightSourceTable()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";
    String columnName = "col2";

    when(dataSource.getConnection()).thenReturn(connection);

    VirtualTableInfo virtualTableInfo = mock(VirtualTableInfo.class);
    when(virtualTableInfo.getLeftSourceNamespaceName()).thenReturn(leftSourceNamespace);
    when(virtualTableInfo.getLeftSourceTableName()).thenReturn(leftSourceTable);
    when(virtualTableInfo.getRightSourceNamespaceName()).thenReturn(rightSourceNamespace);
    when(virtualTableInfo.getRightSourceTableName()).thenReturn(rightSourceTable);

    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(virtualTableInfo);

    TableMetadata leftSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.TEXT)
            .addColumn("col1", DataType.INT)
            .build();

    TableMetadata rightSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.TEXT)
            .addColumn("col2", DataType.INT)
            .build();

    when(tableMetadataService.getTableMetadata(connection, leftSourceNamespace, leftSourceTable))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataService.getTableMetadata(connection, rightSourceNamespace, rightSourceTable))
        .thenReturn(rightSourceTableMetadata);

    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    admin.dropIndex(namespace, table, columnName);

    // Assert
    verify(virtualTableMetadataService)
        .getVirtualTableInfo(eq(connection), eq(namespace), eq(table));
    verify(tableMetadataService)
        .getTableMetadata(eq(connection), eq(leftSourceNamespace), eq(leftSourceTable));
    verify(tableMetadataService)
        .getTableMetadata(eq(connection), eq(rightSourceNamespace), eq(rightSourceTable));

    ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(statement).execute(captor.capture());
    assertThat(captor.getValue())
        .isEqualTo("DROP INDEX `index_ns_right_table_col2` ON `ns`.`right_table`");
    verify(tableMetadataService)
        .updateTableMetadata(
            eq(connection),
            eq(rightSourceNamespace),
            eq(rightSourceTable),
            eq(columnName),
            eq(false));
  }

  @Test
  public void dropIndex_VirtualTableWithPrimaryKeyColumn_ShouldDropIndexOnBothSourceTables()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";
    String columnName = "pk1";

    when(dataSource.getConnection()).thenReturn(connection);

    VirtualTableInfo virtualTableInfo = mock(VirtualTableInfo.class);
    when(virtualTableInfo.getLeftSourceNamespaceName()).thenReturn(leftSourceNamespace);
    when(virtualTableInfo.getLeftSourceTableName()).thenReturn(leftSourceTable);
    when(virtualTableInfo.getRightSourceNamespaceName()).thenReturn(rightSourceNamespace);
    when(virtualTableInfo.getRightSourceTableName()).thenReturn(rightSourceTable);

    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(virtualTableInfo);

    TableMetadata leftSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.INT)
            .addColumn("col1", DataType.INT)
            .build();

    TableMetadata rightSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addColumn("pk1", DataType.INT)
            .addColumn("col2", DataType.INT)
            .build();

    when(tableMetadataService.getTableMetadata(connection, leftSourceNamespace, leftSourceTable))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataService.getTableMetadata(connection, rightSourceNamespace, rightSourceTable))
        .thenReturn(rightSourceTableMetadata);

    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    admin.dropIndex(namespace, table, columnName);

    // Assert
    verify(virtualTableMetadataService)
        .getVirtualTableInfo(eq(connection), eq(namespace), eq(table));
    verify(tableMetadataService)
        .getTableMetadata(eq(connection), eq(leftSourceNamespace), eq(leftSourceTable));
    verify(tableMetadataService)
        .getTableMetadata(eq(connection), eq(rightSourceNamespace), eq(rightSourceTable));

    ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
    verify(statement, times(2)).execute(captor.capture());
    assertThat(captor.getAllValues())
        .containsExactly(
            "DROP INDEX `index_ns_left_table_pk1` ON `ns`.`left_table`",
            "DROP INDEX `index_ns_right_table_pk1` ON `ns`.`right_table`");
    verify(tableMetadataService)
        .updateTableMetadata(
            eq(connection),
            eq(leftSourceNamespace),
            eq(leftSourceTable),
            eq(columnName),
            eq(false));
    verify(tableMetadataService)
        .updateTableMetadata(
            eq(connection),
            eq(rightSourceNamespace),
            eq(rightSourceTable),
            eq(columnName),
            eq(false));
  }

  @Test
  public void dropIndex_VirtualTableWithSQLException_ShouldThrowExecutionException()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String columnName = "col1";

    when(dataSource.getConnection()).thenReturn(connection);

    SQLException sqlException = new SQLException("SQL error occurred");
    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenThrow(sqlException);

    JdbcAdmin admin = createJdbcAdmin();

    // Act Assert
    assertThatThrownBy(() -> admin.dropIndex(namespace, table, columnName))
        .isInstanceOf(ExecutionException.class)
        .hasMessageContaining("Dropping the secondary index")
        .hasMessageContaining(columnName)
        .hasMessageContaining(getFullTableName(namespace, table))
        .hasCause(sqlException);
  }

  @Test
  public void addNewColumnToTable_ForMysql_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    addNewColumnToTable_ForX_ShouldWorkProperly(
        RdbEngine.MYSQL,
        "SELECT `column_name`,`data_type`,`key_type`,`clustering_order`,`indexed` FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name`=? ORDER BY `ordinal_position` ASC",
        "ALTER TABLE `ns`.`table` ADD `c2` INT",
        "DELETE FROM `" + METADATA_SCHEMA + "`.`metadata` WHERE `full_table_name` = 'ns.table'",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('ns.table','c2','INT',NULL,NULL,false,2)");
  }

  @Test
  public void addNewColumnToTable_ForOracle_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    addNewColumnToTable_ForX_ShouldWorkProperly(
        RdbEngine.ORACLE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" ADD \"c2\" NUMBER(10)",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c2','INT',NULL,NULL,0,2)");
  }

  @Test
  public void addNewColumnToTable_ForPostgresql_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    addNewColumnToTable_ForX_ShouldWorkProperly(
        RdbEngine.POSTGRESQL,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" ADD \"c2\" INT",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c2','INT',NULL,NULL,false,2)");
  }

  @Test
  public void addNewColumnToTable_ForSqlServer_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    addNewColumnToTable_ForX_ShouldWorkProperly(
        RdbEngine.SQL_SERVER,
        "SELECT [column_name],[data_type],[key_type],[clustering_order],[indexed] FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name]=? ORDER BY [ordinal_position] ASC",
        "ALTER TABLE [ns].[table] ADD [c2] INT",
        "DELETE FROM [" + METADATA_SCHEMA + "].[metadata] WHERE [full_table_name] = 'ns.table'",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('ns.table','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('ns.table','c2','INT',NULL,NULL,0,2)");
  }

  @Test
  public void addNewColumnToTable_ForSqlite_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    addNewColumnToTable_ForX_ShouldWorkProperly(
        RdbEngine.SQLITE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns$table\" ADD \"c2\" INT",
        "DELETE FROM \"" + METADATA_SCHEMA + "$metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,FALSE,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('ns.table','c2','INT',NULL,NULL,FALSE,2)");
  }

  @Test
  public void addNewColumnToTable_ForDb2_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    addNewColumnToTable_ForX_ShouldWorkProperly(
        RdbEngine.DB2,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" ADD \"c2\" INT",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c2','INT',NULL,NULL,false,2)");
  }

  private void addNewColumnToTable_ForX_ShouldWorkProperly(
      RdbEngine rdbEngine, String expectedGetMetadataStatement, String... expectedSqlStatements)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "ns";
    String table = "table";
    String currentColumn = "c1";
    String newColumn = "c2";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                currentColumn, DataType.TEXT.toString(), "PARTITION", null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);

    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    List<Statement> expectedStatements = new ArrayList<>();
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      expectedStatements.add(mock(Statement.class));
    }
    when(connection.createStatement())
        .thenReturn(
            expectedStatements.get(0),
            expectedStatements.subList(1, expectedStatements.size()).toArray(new Statement[0]));

    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.addNewColumnToTable(namespace, table, newColumn, DataType.INT);

    // Assert
    verify(selectStatement).setString(1, getFullTableName(namespace, table));
    verify(connection).prepareStatement(expectedGetMetadataStatement);
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      verify(expectedStatements.get(i)).execute(expectedSqlStatements[i]);
    }
  }

  @Test
  public void addNewColumnToTable_TextColumn_ShouldUseBinaryCollation()
      throws SQLException, ExecutionException {
    // Arrange
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.INT.toString(), "PARTITION", null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.MYSQL);

    // Act
    admin.addNewColumnToTable("ns", "table", "c2", DataType.TEXT);

    // Assert
    verify(statement)
        .execute(
            "ALTER TABLE `ns`.`table` ADD `c2` LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
  }

  @Test
  public void dropColumnFromTable_ForMysql_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    dropColumnFromTable_ForX_ShouldWorkProperly(
        RdbEngine.MYSQL,
        "SELECT `column_name`,`data_type`,`key_type`,`clustering_order`,`indexed` FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name`=? ORDER BY `ordinal_position` ASC",
        "ALTER TABLE `ns`.`table` DROP COLUMN `c2`",
        "DELETE FROM `" + METADATA_SCHEMA + "`.`metadata` WHERE `full_table_name` = 'ns.table'",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)");
  }

  @Test
  public void dropColumnFromTable_ForOracle_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    dropColumnFromTable_ForX_ShouldWorkProperly(
        RdbEngine.ORACLE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" DROP COLUMN \"c2\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,0,1)");
  }

  @Test
  public void dropColumnFromTable_ForPostgresql_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    dropColumnFromTable_ForX_ShouldWorkProperly(
        RdbEngine.POSTGRESQL,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" DROP COLUMN \"c2\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)");
  }

  @Test
  public void dropColumnFromTable_ForSqlServer_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    dropColumnFromTable_ForX_ShouldWorkProperly(
        RdbEngine.SQL_SERVER,
        "SELECT [column_name],[data_type],[key_type],[clustering_order],[indexed] FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name]=? ORDER BY [ordinal_position] ASC",
        "ALTER TABLE [ns].[table] DROP COLUMN [c2]",
        "DELETE FROM [" + METADATA_SCHEMA + "].[metadata] WHERE [full_table_name] = 'ns.table'",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('ns.table','c1','TEXT','PARTITION',NULL,0,1)");
  }

  @Test
  public void dropColumnFromTable_ForSqlite_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    dropColumnFromTable_ForX_ShouldWorkProperly(
        RdbEngine.SQLITE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns$table\" DROP COLUMN \"c2\"",
        "DELETE FROM \"" + METADATA_SCHEMA + "$metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,FALSE,1)");
  }

  @Test
  public void dropColumnFromTable_ForDb2_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    dropColumnFromTable_ForX_ShouldWorkProperly(
        RdbEngine.DB2,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" DROP COLUMN \"c2\"",
        "CALL SYSPROC.ADMIN_CMD('REORG TABLE \"ns\".\"table\"')",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)");
  }

  private void dropColumnFromTable_ForX_ShouldWorkProperly(
      RdbEngine rdbEngine, String expectedGetMetadataStatement, String... expectedSqlStatements)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "ns";
    String table = "table";
    String column1 = "c1";
    String column2 = "c2";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                column1, DataType.TEXT.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                column2, DataType.INT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);

    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    List<Statement> expectedStatements = new ArrayList<>();
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      expectedStatements.add(mock(Statement.class));
    }
    when(connection.createStatement())
        .thenReturn(
            expectedStatements.get(0),
            expectedStatements.subList(1, expectedStatements.size()).toArray(new Statement[0]));

    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.dropColumnFromTable(namespace, table, column2);

    // Assert
    verify(selectStatement).setString(1, getFullTableName(namespace, table));
    verify(connection).prepareStatement(expectedGetMetadataStatement);
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      verify(expectedStatements.get(i)).execute(expectedSqlStatements[i]);
    }
  }

  @Test
  public void renameColumn_ForMysql_ShouldWorkProperly() throws SQLException, ExecutionException {
    renameColumn_ForX_ShouldWorkProperly(
        RdbEngine.MYSQL,
        "SELECT `column_name`,`data_type`,`key_type`,`clustering_order`,`indexed` FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name`=? ORDER BY `ordinal_position` ASC",
        "ALTER TABLE `ns`.`table` CHANGE COLUMN `c2` `c3` INT",
        "DELETE FROM `" + METADATA_SCHEMA + "`.`metadata` WHERE `full_table_name` = 'ns.table'",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('ns.table','c3','INT',NULL,NULL,false,2)");
  }

  @Test
  public void renameColumn_ForOracle_ShouldWorkProperly() throws SQLException, ExecutionException {
    renameColumn_ForX_ShouldWorkProperly(
        RdbEngine.ORACLE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" RENAME COLUMN \"c2\" TO \"c3\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c3','INT',NULL,NULL,0,2)");
  }

  @Test
  public void renameColumn_ForPostgresql_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    renameColumn_ForX_ShouldWorkProperly(
        RdbEngine.POSTGRESQL,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" RENAME COLUMN \"c2\" TO \"c3\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c3','INT',NULL,NULL,false,2)");
  }

  @Test
  public void renameColumn_ForSqlServer_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    renameColumn_ForX_ShouldWorkProperly(
        RdbEngine.SQL_SERVER,
        "SELECT [column_name],[data_type],[key_type],[clustering_order],[indexed] FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name]=? ORDER BY [ordinal_position] ASC",
        "EXEC sp_rename '[ns].[table].[c2]', 'c3', 'COLUMN'",
        "DELETE FROM [" + METADATA_SCHEMA + "].[metadata] WHERE [full_table_name] = 'ns.table'",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('ns.table','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('ns.table','c3','INT',NULL,NULL,0,2)");
  }

  @Test
  public void renameColumn_ForSqlite_ShouldWorkProperly() throws SQLException, ExecutionException {
    renameColumn_ForX_ShouldWorkProperly(
        RdbEngine.SQLITE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns$table\" RENAME COLUMN \"c2\" TO \"c3\"",
        "DELETE FROM \"" + METADATA_SCHEMA + "$metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,FALSE,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('ns.table','c3','INT',NULL,NULL,FALSE,2)");
  }

  @Test
  public void renameColumn_ForDb2_ShouldWorkProperly() throws SQLException, ExecutionException {
    renameColumn_ForX_ShouldWorkProperly(
        RdbEngine.DB2,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" RENAME COLUMN \"c2\" TO \"c3\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c3','INT',NULL,NULL,false,2)");
  }

  private void renameColumn_ForX_ShouldWorkProperly(
      RdbEngine rdbEngine, String expectedGetMetadataStatement, String... expectedSqlStatements)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "ns";
    String table = "table";
    String columnName1 = "c1";
    String columnName2 = "c2";
    String columnName3 = "c3";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                columnName1, DataType.TEXT.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                columnName2, DataType.INT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);

    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    List<Statement> expectedStatements = new ArrayList<>();
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      expectedStatements.add(mock(Statement.class));
    }
    when(connection.createStatement())
        .thenReturn(
            expectedStatements.get(0),
            expectedStatements.subList(1, expectedStatements.size()).toArray(new Statement[0]));

    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.renameColumn(namespace, table, columnName2, columnName3);

    // Assert
    verify(selectStatement).setString(1, getFullTableName(namespace, table));
    verify(connection).prepareStatement(expectedGetMetadataStatement);
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      verify(expectedStatements.get(i)).execute(expectedSqlStatements[i]);
    }
  }

  private JdbcAdmin prepareRenameOfTextColumn(
      RdbEngineStrategy strategy, boolean indexed, Statement statement) throws SQLException {
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c0", DataType.INT.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.TEXT.toString(), null, null, indexed));
    when(selectStatement.executeQuery()).thenReturn(resultSet);

    ResultSet catalogResultSet = mock(ResultSet.class);
    when(catalogStatement.executeQuery()).thenReturn(catalogResultSet);
    when(catalogResultSet.next()).thenReturn(true, false);
    when(catalogResultSet.getString(1)).thenReturn("utf8mb4_0900_ai_ci");
    when(catalogResultSet.getString(2)).thenReturn("utf8mb4");

    when(connection.prepareStatement(any()))
        .thenReturn(checkPreparedStatement, selectStatement, catalogStatement);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    return createJdbcAdminFor(strategy);
  }

  @Test
  public void renameColumn_MysqlWithRenameColumnSupported_ShouldNotReadTheCatalog()
      throws SQLException, ExecutionException {
    // Arrange
    JdbcConfig mysqlConfig = mock(JdbcConfig.class);
    when(mysqlConfig.getMysqlVariableKeyColumnSize()).thenReturn(128);
    Statement statement = mock(Statement.class);
    JdbcAdmin admin =
        prepareRenameOfTextColumn(new RdbEngineMysql(mysqlConfig, false, true), false, statement);

    // Act
    admin.renameColumn("ns", "table", "c1", "c2");

    // Assert
    verify(statement).execute("ALTER TABLE `ns`.`table` RENAME COLUMN `c1` TO `c2`");
    verify(connection, times(2)).prepareStatement(any());
  }

  @Test
  public void renameColumn_MysqlWithoutRenameColumnSupportAndTextColumn_ShouldRestateCollation()
      throws SQLException, ExecutionException {
    // Arrange
    Statement statement = mock(Statement.class);
    JdbcAdmin admin = prepareRenameOfTextColumn(new RdbEngineMysql(), false, statement);

    // Act
    admin.renameColumn("ns", "table", "c1", "c2");

    // Assert
    verify(statement)
        .execute(
            "ALTER TABLE `ns`.`table` CHANGE COLUMN `c1` `c2` LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
  }

  @Test
  public void
      renameColumn_MysqlWithoutRenameColumnSupportAndIndexedTextColumn_ShouldRestateIndexTypeAndCollation()
          throws SQLException, ExecutionException {
    // Arrange
    Statement statement = mock(Statement.class);
    JdbcAdmin admin = prepareRenameOfTextColumn(new RdbEngineMysql(), true, statement);

    // Act
    admin.renameColumn("ns", "table", "c1", "c2");

    // Assert
    verify(statement)
        .execute(
            "ALTER TABLE `ns`.`table` CHANGE COLUMN `c1` `c2` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
  }

  @Test
  public void renameColumn_WithLongIndexNameAndUndefinedIndexError_ShouldFallbackToOriginalName()
      throws Exception {
    // Arrange
    String namespace = "my_ns";
    String table = "my_tbl";
    String oldColumn = "a_very_long_column_name_that_exceeds_the_maximum_index_name_length";
    String newColumn = "new_col";
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.POSTGRESQL);

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    // Mock table metadata with a secondary index on the long column
    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.BOOLEAN.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                oldColumn, DataType.BOOLEAN.toString(), null, null, true));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);

    Statement statement = mock(Statement.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);

    // The rename index with the current name throws undefined index error
    String oldIndexName = JdbcAdmin.getIndexName(namespace, table, oldColumn);
    String newIndexName = JdbcAdmin.getIndexName(namespace, table, newColumn);
    String renameSql =
        "ALTER INDEX \""
            + namespace
            + "\".\""
            + oldIndexName
            + "\" RENAME TO \""
            + newIndexName
            + "\"";
    String originalOldIndexName = String.join("_", "index", namespace, table, oldColumn);
    String fallbackRenameSql =
        "ALTER INDEX \""
            + namespace
            + "\".\""
            + originalOldIndexName
            + "\" RENAME TO \""
            + newIndexName
            + "\"";

    PSQLException undefinedIndexError = new PSQLException("undefined", PSQLState.UNDEFINED_TABLE);
    when(statement.execute(renameSql)).thenThrow(undefinedIndexError);
    when(statement.execute(fallbackRenameSql)).thenReturn(false);

    // Act
    admin.renameColumn(namespace, table, oldColumn, newColumn);

    // Assert
    verify(statement).execute(renameSql);
    verify(statement).execute(fallbackRenameSql);
  }

  @Test
  public void alterColumnType_ForMysql_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    alterColumnType_ForX_ShouldWorkProperly(
        RdbEngine.MYSQL,
        "SELECT `column_name`,`data_type`,`key_type`,`clustering_order`,`indexed` FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name`=? ORDER BY `ordinal_position` ASC",
        "ALTER TABLE `ns`.`table` MODIFY `c2` BIGINT",
        "DELETE FROM `" + METADATA_SCHEMA + "`.`metadata` WHERE `full_table_name` = 'ns.table'",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('ns.table','c2','BIGINT',NULL,NULL,false,2)");
  }

  @Test
  public void alterColumnType_ForOracle_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    alterColumnType_ForX_ShouldWorkProperly(
        RdbEngine.ORACLE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" MODIFY ( \"c2\" NUMBER(19) )",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c2','BIGINT',NULL,NULL,0,2)");
  }

  @Test
  public void alterColumnType_ForPostgresql_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    alterColumnType_ForX_ShouldWorkProperly(
        RdbEngine.POSTGRESQL,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" ALTER COLUMN \"c2\" TYPE BIGINT",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c2','BIGINT',NULL,NULL,false,2)");
  }

  @Test
  public void alterColumnType_ForSqlServer_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    alterColumnType_ForX_ShouldWorkProperly(
        RdbEngine.SQL_SERVER,
        "SELECT [column_name],[data_type],[key_type],[clustering_order],[indexed] FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name]=? ORDER BY [ordinal_position] ASC",
        "ALTER TABLE [ns].[table] ALTER COLUMN [c2] BIGINT",
        "DELETE FROM [" + METADATA_SCHEMA + "].[metadata] WHERE [full_table_name] = 'ns.table'",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('ns.table','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('ns.table','c2','BIGINT',NULL,NULL,0,2)");
  }

  @Test
  public void alterColumnType_ForSqlite_ShouldThrowUnsupportedOperationException()
      throws SQLException {
    // Arrange
    String namespace = "ns";
    String table = "table";
    String columnName1 = "c1";
    String columnName2 = "c2";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                columnName1, DataType.TEXT.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                columnName2, DataType.INT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.SQLITE);

    // Act Assert
    assertThatThrownBy(() -> admin.alterColumnType(namespace, table, columnName1, DataType.BIGINT))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(CoreError.JDBC_SQLITE_ALTER_COLUMN_TYPE_NOT_SUPPORTED.buildMessage());
  }

  @Test
  public void alterColumnType_ForDb2_ShouldWorkProperly() throws SQLException, ExecutionException {
    alterColumnType_ForX_ShouldWorkProperly(
        RdbEngine.DB2,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" ALTER COLUMN \"c2\" SET DATA TYPE BIGINT",
        "CALL SYSPROC.ADMIN_CMD('REORG TABLE \"ns\".\"table\"')",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table','c2','BIGINT',NULL,NULL,false,2)");
  }

  private void alterColumnType_ForX_ShouldWorkProperly(
      RdbEngine rdbEngine, String expectedGetMetadataStatement, String... expectedSqlStatements)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "ns";
    String table = "table";
    String columnName1 = "c1";
    String columnName2 = "c2";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                columnName1, DataType.TEXT.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                columnName2, DataType.INT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);

    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    List<Statement> expectedStatements = new ArrayList<>();
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      expectedStatements.add(mock(Statement.class));
    }
    when(connection.createStatement())
        .thenReturn(
            expectedStatements.get(0),
            expectedStatements.subList(1, expectedStatements.size()).toArray(new Statement[0]));

    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.alterColumnType(namespace, table, columnName2, DataType.BIGINT);

    // Assert
    verify(selectStatement).setString(1, getFullTableName(namespace, table));
    verify(connection).prepareStatement(expectedGetMetadataStatement);
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      verify(expectedStatements.get(i)).execute(expectedSqlStatements[i]);
    }
  }

  @Test
  public void alterColumnType_IntToText_ShouldUseBinaryCollation()
      throws SQLException, ExecutionException {
    // Arrange
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.TEXT.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c2", DataType.INT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.POSTGRESQL);

    // Act
    admin.alterColumnType("ns", "table", "c2", DataType.TEXT);

    // Assert
    verify(connection, times(2)).prepareStatement(any());
    verify(statement)
        .execute("ALTER TABLE \"ns\".\"table\" ALTER COLUMN \"c2\" TYPE TEXT COLLATE \"C\"");
  }

  @Test
  public void alterColumnType_IntToTextOnEngineNotRestatingCollations_ShouldUseBinaryCollation()
      throws SQLException, ExecutionException {
    // Arrange
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.TEXT.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c2", DataType.INT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEnginePostgresql());
    doReturn(null).when(rdbEngineStrategy).textColumnCollationSql();
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.alterColumnType("ns", "table", "c2", DataType.TEXT);

    // Assert
    verify(statement)
        .execute("ALTER TABLE \"ns\".\"table\" ALTER COLUMN \"c2\" TYPE TEXT COLLATE \"C\"");
  }

  @Test
  public void renameTable_ForMysql_ShouldWorkProperly() throws SQLException, ExecutionException {
    renameTable_ForX_ShouldWorkProperly(
        RdbEngine.MYSQL,
        "SELECT `column_name`,`data_type`,`key_type`,`clustering_order`,`indexed` FROM `"
            + METADATA_SCHEMA
            + "`.`metadata` WHERE `full_table_name`=? ORDER BY `ordinal_position` ASC",
        "ALTER TABLE `ns`.`table` RENAME TO `ns`.`table_new`",
        "DELETE FROM `" + METADATA_SCHEMA + "`.`metadata` WHERE `full_table_name` = 'ns.table'",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('ns.table_new','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO `"
            + METADATA_SCHEMA
            + "`.`metadata` VALUES ('ns.table_new','c2','INT',NULL,NULL,false,2)");
  }

  @Test
  public void renameTable_ForOracle_ShouldWorkProperly() throws SQLException, ExecutionException {
    renameTable_ForX_ShouldWorkProperly(
        RdbEngine.ORACLE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" RENAME TO \"table_new\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table_new','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table_new','c2','INT',NULL,NULL,0,2)");
  }

  @Test
  public void renameTable_ForPostgresql_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    renameTable_ForX_ShouldWorkProperly(
        RdbEngine.POSTGRESQL,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns\".\"table\" RENAME TO \"table_new\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table_new','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table_new','c2','INT',NULL,NULL,false,2)");
  }

  @Test
  public void renameTable_ForSqlServer_ShouldWorkProperly()
      throws SQLException, ExecutionException {
    renameTable_ForX_ShouldWorkProperly(
        RdbEngine.SQL_SERVER,
        "SELECT [column_name],[data_type],[key_type],[clustering_order],[indexed] FROM ["
            + METADATA_SCHEMA
            + "].[metadata] WHERE [full_table_name]=? ORDER BY [ordinal_position] ASC",
        "EXEC sp_rename '[ns].[table]', 'table_new'",
        "DELETE FROM [" + METADATA_SCHEMA + "].[metadata] WHERE [full_table_name] = 'ns.table'",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('ns.table_new','c1','TEXT','PARTITION',NULL,0,1)",
        "INSERT INTO ["
            + METADATA_SCHEMA
            + "].[metadata] VALUES ('ns.table_new','c2','INT',NULL,NULL,0,2)");
  }

  @Test
  public void renameTable_ForSqlite_ShouldWorkProperly() throws SQLException, ExecutionException {
    renameTable_ForX_ShouldWorkProperly(
        RdbEngine.SQLITE,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "$metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "ALTER TABLE \"ns$table\" RENAME TO \"ns$table_new\"",
        "DELETE FROM \"" + METADATA_SCHEMA + "$metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('ns.table_new','c1','TEXT','PARTITION',NULL,FALSE,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "$metadata\" VALUES ('ns.table_new','c2','INT',NULL,NULL,FALSE,2)");
  }

  @Test
  public void renameTable_ForDb2_ShouldWorkProperly() throws SQLException, ExecutionException {
    renameTable_ForX_ShouldWorkProperly(
        RdbEngine.DB2,
        "SELECT \"column_name\",\"data_type\",\"key_type\",\"clustering_order\",\"indexed\" FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\"=? ORDER BY \"ordinal_position\" ASC",
        "RENAME \"ns\".\"table\" TO \"table_new\"",
        "DELETE FROM \""
            + METADATA_SCHEMA
            + "\".\"metadata\" WHERE \"full_table_name\" = 'ns.table'",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table_new','c1','TEXT','PARTITION',NULL,false,1)",
        "INSERT INTO \""
            + METADATA_SCHEMA
            + "\".\"metadata\" VALUES ('ns.table_new','c2','INT',NULL,NULL,false,2)");
  }

  private void renameTable_ForX_ShouldWorkProperly(
      RdbEngine rdbEngine, String expectedGetMetadataStatement, String... expectedSqlStatements)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "ns";
    String table = "table";
    String columnName1 = "c1";
    String columnName2 = "c2";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet1 =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                columnName1, DataType.TEXT.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                columnName2, DataType.INT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet1);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    List<Statement> expectedStatements = new ArrayList<>();
    for (String expectedSqlStatement : expectedSqlStatements) {
      Statement mock = mock(Statement.class);
      expectedStatements.add(mock);
      if (expectedSqlStatement.startsWith("SELECT DISTINCT ")) {
        ResultSet resultSet2 = mock(ResultSet.class);
        when(resultSet2.next()).thenReturn(true);
        when(mock.executeQuery(any())).thenReturn(resultSet2);
      }
    }
    when(connection.createStatement())
        .thenReturn(
            expectedStatements.get(0),
            expectedStatements.subList(1, expectedStatements.size()).toArray(new Statement[0]));

    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.renameTable(namespace, table, "table_new");

    // Assert
    verify(selectStatement).setString(1, getFullTableName(namespace, table));
    verify(connection).prepareStatement(expectedGetMetadataStatement);
    for (int i = 0; i < expectedSqlStatements.length; i++) {
      if (expectedSqlStatements[i].startsWith("SELECT DISTINCT ")) {
        verify(expectedStatements.get(i)).executeQuery(expectedSqlStatements[i]);
      } else {
        verify(expectedStatements.get(i)).execute(expectedSqlStatements[i]);
      }
    }
  }

  @Test
  public void renameTable_WithLongIndexNameAndUndefinedIndexError_ShouldFallbackToOriginalName()
      throws Exception {
    // Arrange
    String namespace = "my_ns";
    String oldTable = "my_tbl";
    String newTable = "my_new_tbl";
    String longColumn = "a_very_long_column_name_that_exceeds_the_maximum_index_name_length";
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.POSTGRESQL);

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    // Mock table metadata with a secondary index on the long column
    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.BOOLEAN.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                longColumn, DataType.BOOLEAN.toString(), null, null, true));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);

    Statement statement = mock(Statement.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);

    // The rename index with the current name throws undefined index error
    String oldIndexName = JdbcAdmin.getIndexName(namespace, oldTable, longColumn);
    String newIndexName = JdbcAdmin.getIndexName(namespace, newTable, longColumn);
    String renameSql =
        "ALTER INDEX \""
            + namespace
            + "\".\""
            + oldIndexName
            + "\" RENAME TO \""
            + newIndexName
            + "\"";
    String originalOldIndexName = String.join("_", "index", namespace, oldTable, longColumn);
    String fallbackRenameSql =
        "ALTER INDEX \""
            + namespace
            + "\".\""
            + originalOldIndexName
            + "\" RENAME TO \""
            + newIndexName
            + "\"";

    PSQLException undefinedIndexError = new PSQLException("undefined", PSQLState.UNDEFINED_TABLE);
    when(statement.execute(renameSql)).thenThrow(undefinedIndexError);
    when(statement.execute(fallbackRenameSql)).thenReturn(false);

    // Act
    admin.renameTable(namespace, oldTable, newTable);

    // Assert
    verify(statement).execute(renameSql);
    verify(statement).execute(fallbackRenameSql);
  }

  @Test
  public void getNamespaceNames_forMysql_ShouldReturnNamespaceNames() throws Exception {
    getNamespaceNames_forX_ShouldReturnNamespaceNames(
        RdbEngine.MYSQL, "SELECT * FROM `" + METADATA_SCHEMA + "`.`namespaces`");
  }

  @Test
  public void getNamespaceNames_forPostgresql_ShouldReturnNamespaceNames() throws Exception {
    getNamespaceNames_forX_ShouldReturnNamespaceNames(
        RdbEngine.POSTGRESQL, "SELECT * FROM \"" + METADATA_SCHEMA + "\".\"namespaces\"");
  }

  @Test
  public void getNamespaceNames_forSqlServer_ShouldReturnNamespaceNames() throws Exception {
    getNamespaceNames_forX_ShouldReturnNamespaceNames(
        RdbEngine.SQL_SERVER, "SELECT * FROM [" + METADATA_SCHEMA + "].[namespaces]");
  }

  @Test
  public void getNamespaceNames_forOracle_ShouldReturnNamespaceNames() throws Exception {
    getNamespaceNames_forX_ShouldReturnNamespaceNames(
        RdbEngine.ORACLE, "SELECT * FROM \"" + METADATA_SCHEMA + "\".\"namespaces\"");
  }

  @Test
  public void getNamespaceNames_forSqlLite_ShouldReturnNamespaceNames() throws Exception {
    getNamespaceNames_forX_ShouldReturnNamespaceNames(
        RdbEngine.SQLITE, "SELECT * FROM \"" + METADATA_SCHEMA + "$" + "namespaces\"");
  }

  @Test
  public void getNamespaceNames_forDb2_ShouldReturnNamespaceNames() throws Exception {
    getNamespaceNames_forX_ShouldReturnNamespaceNames(
        RdbEngine.DB2, "SELECT * FROM \"" + METADATA_SCHEMA + "\".\"namespaces\"");
  }

  @Test
  public void getNamespaceNames_forSpanner_ShouldReturnNamespaceNames() throws Exception {
    getNamespaceNames_forX_ShouldReturnNamespaceNames(
        RdbEngine.SPANNER, "SELECT * FROM \"" + METADATA_SCHEMA + "\".\"namespaces\"");
  }

  private void getNamespaceNames_forX_ShouldReturnNamespaceNames(
      RdbEngine rdbEngine, String expectedSelectStatement) throws Exception {
    // Arrange
    String namespace1 = "ns1";
    String namespace2 = "ns2";

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);
    when(connection.prepareStatement(anyString())).thenReturn(checkPreparedStatement);

    ResultSet resultSet =
        mockResultSet(
            new SelectNamespaceNameFromNamespaceTableResultSetMocker.Row(namespace1),
            new SelectNamespaceNameFromNamespaceTableResultSetMocker.Row(namespace2));
    Statement mockStatement = mock(Statement.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(mockStatement);
    when(mockStatement.executeQuery(anyString())).thenReturn(resultSet);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    Set<String> actualNamespaceNames = admin.getNamespaceNames();

    // Assert
    verifyConnectionSetToReadOnly(connection, rdbEngine);
    verify(mockStatement).executeQuery(expectedSelectStatement);
    assertThat(actualNamespaceNames).containsOnly(namespace1, namespace2);
  }

  @ParameterizedTest
  @EnumSource(RdbEngine.class)
  public void getNamespaceNames_WhenMetadataTableDoesNotExist_ShouldReturnEmptySet(
      RdbEngine rdbEngine) throws Exception {
    // Arrange
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(false); // namespaces metadata table does not exist
    when(connection.prepareStatement(anyString())).thenReturn(checkPreparedStatement);

    Statement selectStatement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(selectStatement);
    when(dataSource.getConnection()).thenReturn(connection);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    Set<String> actualNamespaceNames = admin.getNamespaceNames();

    // Assert
    assertThat(actualNamespaceNames).isEmpty();
    verify(selectStatement, never()).executeQuery(anyString());
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      mode = Mode.EXCLUDE,
      names = {
        "SQLITE",
      })
  public void getImportTableMetadata_ForXBesidesSqlite_ShouldWorkProperly(RdbEngine rdbEngine)
      throws SQLException, ExecutionException {
    String expectedCheckTableExistStatement = prepareSqlForTableCheck(rdbEngine);

    // Arrange
    PreparedStatement checkTableExistStatement = mock(PreparedStatement.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    ResultSet primaryKeyResults = mock(ResultSet.class);
    ResultSet columnResults = mock(ResultSet.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(checkTableExistStatement);
    when(connection.getMetaData()).thenReturn(metadata);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkTableExistStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);
    when(primaryKeyResults.next()).thenReturn(true).thenReturn(true).thenReturn(false);
    when(primaryKeyResults.getString(JDBC_COL_COLUMN_NAME)).thenReturn("pk1").thenReturn("pk2");
    when(primaryKeyResults.getInt(JDBC_COL_KEY_SEQ)).thenReturn(1).thenReturn(2);
    when(columnResults.next())
        .thenAnswer(
            new Answer<Boolean>() {
              private int i = 0;

              @Override
              public Boolean answer(InvocationOnMock invocation) {
                // two primary key columns + one regular column
                return i++ < 3;
              }
            });
    when(columnResults.getString(JDBC_COL_COLUMN_NAME))
        .thenReturn("pk1")
        .thenReturn("pk2")
        .thenReturn("col");
    if (rdbEngine == RdbEngine.SPANNER) {
      when(columnResults.getInt(JDBC_COL_DATA_TYPE))
          .thenReturn(Types.NVARCHAR)
          .thenReturn(Types.NVARCHAR)
          .thenReturn(Types.REAL);
    } else {
      when(columnResults.getInt(JDBC_COL_DATA_TYPE))
          .thenReturn(Types.VARCHAR)
          .thenReturn(Types.VARCHAR)
          .thenReturn(Types.REAL);
    }
    when(columnResults.getString(JDBC_COL_TYPE_NAME))
        .thenReturn("VARCHAR")
        .thenReturn("VARCHAR")
        .thenReturn("");
    when(columnResults.getInt(JDBC_COL_COLUMN_SIZE)).thenReturn(0).thenReturn(0).thenReturn(0);
    when(columnResults.getInt(JDBC_COL_DECIMAL_DIGITS)).thenReturn(0).thenReturn(0).thenReturn(0);
    when(columnResults.getString(JDBC_COL_IS_GENERATEDCOLUMN)).thenReturn("NO");
    when(columnResults.getString(JDBC_COL_IS_AUTOINCREMENT)).thenReturn("NO");
    RdbEngineStrategy rdbEngineStrategy = spy(getRdbEngineStrategy(rdbEngine));
    ResultSet columnAttributeResults = mock(ResultSet.class);
    when(columnAttributeResults.next()).thenReturn(true).thenReturn(false);
    PreparedStatement columnAttributeStatement =
        stubImportColumnAttributesQuery(rdbEngineStrategy, columnAttributeResults);
    doReturn(Collections.emptyMap())
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), anyString(), anyString());
    if (rdbEngineStrategy instanceof RdbEngineMysql) {
      when(metadata.getPrimaryKeys(NAMESPACE, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
      when(metadata.getColumns(NAMESPACE, NAMESPACE, TABLE, "%")).thenReturn(columnResults);
    } else {
      when(metadata.getPrimaryKeys(null, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
      when(metadata.getColumns(null, NAMESPACE, TABLE, "%")).thenReturn(columnResults);
    }

    Map<String, DataType> expectedColumns = new LinkedHashMap<>();
    expectedColumns.put("pk1", DataType.TEXT);
    expectedColumns.put("pk2", DataType.TEXT);
    expectedColumns.put("col", DataType.FLOAT);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);
    String description = "database engine specific test failed: " + rdbEngine;
    Map<String, DataType> overrideColumnsType = ImmutableMap.of("col", DataType.FLOAT);

    // Act
    TableMetadata actual = admin.getImportTableMetadata(NAMESPACE, TABLE, overrideColumnsType);

    // Assert
    verify(connection, description(description)).prepareStatement(expectedCheckTableExistStatement);
    assertThat(actual.getPartitionKeyNames()).hasSameElementsAs(ImmutableSet.of("pk1", "pk2"));
    assertThat(actual.getColumnDataTypes()).containsExactlyEntriesOf(expectedColumns);
    verifyConnectionSetToReadOnly(connection, rdbEngine);
    if (columnAttributeStatement != null) {
      verify(columnAttributeStatement, description(description)).setString(1, NAMESPACE);
      verify(columnAttributeStatement, description(description)).setString(2, TABLE);
      verify(rdbEngineStrategy, description(description))
          .validateImportColumnAttributes(
              columnAttributeResults, NAMESPACE, TABLE, ImmutableSet.of("pk1", "pk2"));
    }
    verify(rdbEngineStrategy)
        .getDataTypeForScalarDb(
            any(JDBCType.class),
            anyString(),
            anyInt(),
            anyInt(),
            eq(getFullTableName(NAMESPACE, TABLE) + " pk1"),
            eq(null));
    verify(rdbEngineStrategy)
        .getDataTypeForScalarDb(
            any(JDBCType.class),
            anyString(),
            anyInt(),
            anyInt(),
            eq(getFullTableName(NAMESPACE, TABLE) + " pk2"),
            eq(null));
    verify(rdbEngineStrategy)
        .getDataTypeForScalarDb(
            any(JDBCType.class),
            anyString(),
            anyInt(),
            anyInt(),
            eq(getFullTableName(NAMESPACE, TABLE) + " col"),
            eq(DataType.FLOAT));
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      mode = Mode.EXCLUDE,
      names = {
        "SQLITE",
      })
  public void
      getImportTableMetadata_PrimaryKeyColumnsNotReturnedInKeySeqOrderForXBesidesSqlite_ShouldAddPartitionKeysInKeySeqOrder(
          RdbEngine rdbEngine) throws SQLException, ExecutionException {
    // Arrange
    PreparedStatement checkTableExistStatement = mock(PreparedStatement.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    ResultSet primaryKeyResults = mock(ResultSet.class);
    ResultSet columnResults = mock(ResultSet.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(checkTableExistStatement);
    when(connection.getMetaData()).thenReturn(metadata);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkTableExistStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);
    // The rows are in the column name order, which is not the primary key order (pk_c, pk_a, pk_b)
    when(primaryKeyResults.next())
        .thenReturn(true)
        .thenReturn(true)
        .thenReturn(true)
        .thenReturn(false);
    when(primaryKeyResults.getString(JDBC_COL_COLUMN_NAME))
        .thenReturn("pk_a")
        .thenReturn("pk_b")
        .thenReturn("pk_c");
    when(primaryKeyResults.getInt(JDBC_COL_KEY_SEQ)).thenReturn(2).thenReturn(3).thenReturn(1);
    when(columnResults.next()).thenReturn(true).thenReturn(true).thenReturn(true).thenReturn(false);
    when(columnResults.getString(JDBC_COL_COLUMN_NAME))
        .thenReturn("pk_b")
        .thenReturn("pk_c")
        .thenReturn("pk_a");
    when(columnResults.getInt(JDBC_COL_DATA_TYPE))
        .thenReturn(rdbEngine == RdbEngine.SPANNER ? Types.NVARCHAR : Types.VARCHAR);
    when(columnResults.getString(JDBC_COL_TYPE_NAME)).thenReturn("VARCHAR");
    when(columnResults.getInt(JDBC_COL_COLUMN_SIZE)).thenReturn(0);
    when(columnResults.getInt(JDBC_COL_DECIMAL_DIGITS)).thenReturn(0);
    RdbEngineStrategy rdbEngineStrategy = spy(getRdbEngineStrategy(rdbEngine));
    doReturn(Collections.emptyMap())
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), anyString(), anyString());
    if (rdbEngineStrategy instanceof RdbEngineMysql) {
      when(metadata.getPrimaryKeys(NAMESPACE, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
      when(metadata.getColumns(NAMESPACE, NAMESPACE, TABLE, "%")).thenReturn(columnResults);
    } else {
      when(metadata.getPrimaryKeys(null, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
      when(metadata.getColumns(null, NAMESPACE, TABLE, "%")).thenReturn(columnResults);
    }
    stubImportColumnAttributesQuery(rdbEngineStrategy, mock(ResultSet.class));
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    TableMetadata actual = admin.getImportTableMetadata(NAMESPACE, TABLE, Collections.emptyMap());

    // Assert
    assertThat(new ArrayList<>(actual.getPartitionKeyNames()))
        .as("database engine specific test failed: " + rdbEngine)
        .containsExactly("pk_c", "pk_a", "pk_b");
  }

  @Test
  public void getImportTableMetadata_PrimaryKeyNotExistsForX_ShouldThrowExecutionException()
      throws SQLException {
    for (RdbEngine rdbEngine : RDB_ENGINES.keySet()) {
      if (!rdbEngine.equals(RdbEngine.SQLITE)) {
        getImportTableMetadata_PrimaryKeyNotExistsForX_ShouldThrowIllegalStateException(
            rdbEngine, prepareSqlForTableCheck(rdbEngine));
      }
    }
  }

  @Test
  public void getImportTableMetadata_WithNonExistingTableForX_ShouldThrowIllegalArgumentException()
      throws SQLException {
    for (RdbEngine rdbEngine : RDB_ENGINES.keySet()) {
      if (!rdbEngine.equals(RdbEngine.SQLITE)) {
        getImportTableMetadata_WithNonExistingTableForX_ShouldThrowIllegalArgumentException(
            rdbEngine, prepareSqlForTableCheck(rdbEngine));
      }
    }
  }

  private void getImportTableMetadata_WithNonExistingTableForX_ShouldThrowIllegalArgumentException(
      RdbEngine rdbEngine, String expectedCheckTableExistStatement) throws SQLException {
    // Arrange
    reset(connection);
    PreparedStatement checkTableExistStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(anyString())).thenReturn(checkTableExistStatement);
    when(dataSource.getConnection()).thenReturn(connection);

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkTableExistStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(false);

    // Act Assert
    assertThatThrownBy(() -> admin.getImportTableMetadata(NAMESPACE, TABLE, Collections.emptyMap()))
        .isInstanceOf(IllegalArgumentException.class);
    verify(connection, description("database engine specific test failed: " + rdbEngine))
        .prepareStatement(expectedCheckTableExistStatement);
  }

  private void getImportTableMetadata_PrimaryKeyNotExistsForX_ShouldThrowIllegalStateException(
      RdbEngine rdbEngine, String expectedCheckTableExistStatement) throws SQLException {
    // Arrange
    reset(connection);
    PreparedStatement checkTableExistStatement = mock(PreparedStatement.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    ResultSet primaryKeyResults = mock(ResultSet.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(checkTableExistStatement);
    when(connection.getMetaData()).thenReturn(metadata);
    when(primaryKeyResults.next()).thenReturn(false);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkTableExistStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(rdbEngine);
    if (rdbEngineStrategy instanceof RdbEngineMysql) {
      when(metadata.getPrimaryKeys(NAMESPACE, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
    } else {
      when(metadata.getPrimaryKeys(null, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
    }

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);
    String description = "database engine specific test failed: " + rdbEngine;

    // Act
    Throwable thrown =
        catchThrowable(
            () -> admin.getImportTableMetadata(NAMESPACE, TABLE, Collections.emptyMap()));

    // Assert
    verify(connection, description(description)).prepareStatement(expectedCheckTableExistStatement);
    assertThat(thrown).as(description).isInstanceOf(IllegalStateException.class);
  }

  @Test
  public void getImportTableMetadata_UnsupportedDataTypeGivenForX_ShouldThrowExecutionException()
      throws SQLException {
    for (RdbEngine rdbEngine : RDB_ENGINES.keySet()) {
      if (!rdbEngine.equals(RdbEngine.SQLITE)) {
        getImportTableMetadata_UnsupportedDataTypeGivenForX_ShouldThrowExecutionException(
            rdbEngine, prepareSqlForTableCheck(rdbEngine));
      }
    }
  }

  private void getImportTableMetadata_UnsupportedDataTypeGivenForX_ShouldThrowExecutionException(
      RdbEngine rdbEngine, String expectedCheckTableExistStatement) throws SQLException {
    // Arrange
    reset(connection);
    PreparedStatement checkTableExistStatement = mock(PreparedStatement.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    ResultSet primaryKeyResults = mock(ResultSet.class);
    ResultSet columnResults = mock(ResultSet.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(checkTableExistStatement);
    when(connection.getMetaData()).thenReturn(metadata);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkTableExistStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);
    when(primaryKeyResults.next()).thenReturn(true).thenReturn(false);
    when(primaryKeyResults.getString(JDBC_COL_COLUMN_NAME)).thenReturn("pk1");
    when(primaryKeyResults.getInt(JDBC_COL_KEY_SEQ)).thenReturn(1);
    when(columnResults.next()).thenReturn(true).thenReturn(false);
    when(columnResults.getString(JDBC_COL_COLUMN_NAME)).thenReturn("pk1");
    when(columnResults.getInt(JDBC_COL_DATA_TYPE)).thenReturn(Types.OTHER);
    when(columnResults.getString(JDBC_COL_TYPE_NAME)).thenReturn("any_unsupported_type");
    when(columnResults.getInt(JDBC_COL_COLUMN_SIZE)).thenReturn(0);
    when(columnResults.getInt(JDBC_COL_DECIMAL_DIGITS)).thenReturn(0);

    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(rdbEngine);
    stubImportColumnAttributesQuery(rdbEngineStrategy, mock(ResultSet.class));
    if (rdbEngineStrategy instanceof RdbEngineMysql) {
      when(metadata.getPrimaryKeys(NAMESPACE, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
      when(metadata.getColumns(NAMESPACE, NAMESPACE, TABLE, "%")).thenReturn(columnResults);
    } else {
      when(metadata.getPrimaryKeys(null, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
      when(metadata.getColumns(null, NAMESPACE, TABLE, "%")).thenReturn(columnResults);
    }

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);
    String description = "database engine specific test failed: " + rdbEngine;

    // Act
    Throwable thrown =
        catchThrowable(
            () -> admin.getImportTableMetadata(NAMESPACE, TABLE, Collections.emptyMap()));

    // Assert
    verify(connection, description(description)).prepareStatement(expectedCheckTableExistStatement);
    assertThat(thrown).as(description).isInstanceOf(IllegalArgumentException.class);
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      mode = Mode.EXCLUDE,
      names = {
        "SQLITE",
      })
  public void
      getImportTableMetadata_GeneratedColumnGivenForXBesidesSqlite_ShouldThrowIllegalArgumentException(
          RdbEngine rdbEngine) throws SQLException {
    // Arrange
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(rdbEngine);
    ResultSet columnResults = prepareImportTableWithNonPrimaryKeyColumn(rdbEngineStrategy);
    when(columnResults.getString(JDBC_COL_IS_GENERATEDCOLUMN)).thenReturn("NO").thenReturn("YES");
    when(columnResults.getString(JDBC_COL_IS_AUTOINCREMENT)).thenReturn("NO");
    stubImportColumnAttributesQuery(rdbEngineStrategy, mock(ResultSet.class));
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act Assert
    assertThatThrownBy(() -> admin.getImportTableMetadata(NAMESPACE, TABLE, Collections.emptyMap()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            CoreError.JDBC_IMPORT_GENERATED_COLUMN_NOT_SUPPORTED.buildMessage(
                getFullTableName(NAMESPACE, TABLE), "col"));
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      mode = Mode.EXCLUDE,
      names = {
        "SQLITE",
      })
  public void
      getImportTableMetadata_AutoIncrementColumnGivenForXBesidesSqlite_ShouldThrowIllegalArgumentException(
          RdbEngine rdbEngine) throws SQLException {
    // Arrange
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(rdbEngine);
    ResultSet columnResults = prepareImportTableWithNonPrimaryKeyColumn(rdbEngineStrategy);
    when(columnResults.getString(JDBC_COL_IS_GENERATEDCOLUMN)).thenReturn("NO");
    when(columnResults.getString(JDBC_COL_IS_AUTOINCREMENT)).thenReturn("YES");
    stubImportColumnAttributesQuery(rdbEngineStrategy, mock(ResultSet.class));
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act Assert
    assertThatThrownBy(() -> admin.getImportTableMetadata(NAMESPACE, TABLE, Collections.emptyMap()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            CoreError.JDBC_IMPORT_AUTO_INCREMENT_COLUMN_NOT_SUPPORTED.buildMessage(
                getFullTableName(NAMESPACE, TABLE), "pk"));
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      mode = Mode.EXCLUDE,
      names = {
        "SQLITE",
      })
  public void
      getImportTableMetadata_GeneratedAndAutoIncrementColumnsNotDeterminedByJdbcMetadataForXBesidesSqlite_ShouldWorkProperly(
          RdbEngine rdbEngine) throws SQLException, ExecutionException {
    // Arrange
    RdbEngineStrategy rdbEngineStrategy = spy(getRdbEngineStrategy(rdbEngine));
    doReturn(Collections.emptyMap())
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), anyString(), anyString());
    ResultSet columnResults = prepareImportTableWithNonPrimaryKeyColumn(rdbEngineStrategy);
    // JDBC drivers return an empty string if they cannot determine whether a column is a generated
    // column or an auto-increment column, and some drivers may return null
    when(columnResults.getString(JDBC_COL_IS_GENERATEDCOLUMN)).thenReturn(null).thenReturn("");
    when(columnResults.getString(JDBC_COL_IS_AUTOINCREMENT)).thenReturn(null).thenReturn("");
    stubImportColumnAttributesQuery(rdbEngineStrategy, mock(ResultSet.class));
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    TableMetadata actual = admin.getImportTableMetadata(NAMESPACE, TABLE, Collections.emptyMap());

    // Assert
    assertThat(actual.getPartitionKeyNames()).containsExactly("pk");
    assertThat(actual.getColumnNames()).containsExactly("pk", "col");
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      names = {"MYSQL", "MARIADB"})
  public void
      getImportTableMetadata_GeneratedColumnNotReportedByJdbcMetadataGivenForMysqlAndMariaDb_ShouldThrowIllegalArgumentException(
          RdbEngine rdbEngine) throws SQLException {
    // Arrange
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(rdbEngine);
    ResultSet columnResults = prepareImportTableWithNonPrimaryKeyColumn(rdbEngineStrategy);
    when(columnResults.getString(JDBC_COL_IS_GENERATEDCOLUMN)).thenReturn("NO");
    when(columnResults.getString(JDBC_COL_IS_AUTOINCREMENT)).thenReturn("NO");
    ResultSet columnAttributeResults = mock(ResultSet.class);
    when(columnAttributeResults.next()).thenReturn(true).thenReturn(true).thenReturn(false);
    when(columnAttributeResults.getString(1)).thenReturn("pk").thenReturn("col");
    when(columnAttributeResults.getString(2))
        .thenReturn("")
        .thenReturn("VIRTUAL GENERATED INVISIBLE");
    stubImportColumnAttributesQuery(rdbEngineStrategy, columnAttributeResults);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act Assert
    assertThatThrownBy(() -> admin.getImportTableMetadata(NAMESPACE, TABLE, Collections.emptyMap()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            CoreError.JDBC_IMPORT_GENERATED_COLUMN_NOT_SUPPORTED.buildMessage(
                getFullTableName(NAMESPACE, TABLE), "col"));
  }

  @Test
  public void
      getImportTableMetadata_IdentityColumnGivenForDb2_ShouldThrowIllegalArgumentExceptionForAutoIncrementColumn()
          throws SQLException {
    // Arrange
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(RdbEngine.DB2);
    ResultSet columnResults = prepareImportTableWithNonPrimaryKeyColumn(rdbEngineStrategy);
    // The Db2 JDBC driver reports identity columns as generated columns as well
    when(columnResults.getString(JDBC_COL_IS_GENERATEDCOLUMN)).thenReturn("YES");
    when(columnResults.getString(JDBC_COL_IS_AUTOINCREMENT)).thenReturn("YES");
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.DB2);

    // Act Assert
    assertThatThrownBy(() -> admin.getImportTableMetadata(NAMESPACE, TABLE, Collections.emptyMap()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            CoreError.JDBC_IMPORT_AUTO_INCREMENT_COLUMN_NOT_SUPPORTED.buildMessage(
                getFullTableName(NAMESPACE, TABLE), "pk"));
  }

  /**
   * Prepares the mocks for importing a table that has a primary key column "pk" and a non-primary
   * key column "col", and returns the result set of {@link DatabaseMetaData#getColumns(String,
   * String, String, String)} so that the caller can stub the attributes of the columns.
   */
  @SuppressFBWarnings("OBL_UNSATISFIED_OBLIGATION_EXCEPTION_EDGE")
  private ResultSet prepareImportTableWithNonPrimaryKeyColumn(RdbEngineStrategy rdbEngineStrategy)
      throws SQLException {
    PreparedStatement checkTableExistStatement = mock(PreparedStatement.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    ResultSet primaryKeyResults = mock(ResultSet.class);
    ResultSet columnResults = mock(ResultSet.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(checkTableExistStatement);
    when(connection.getMetaData()).thenReturn(metadata);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkTableExistStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);
    when(primaryKeyResults.next()).thenReturn(true).thenReturn(false);
    when(primaryKeyResults.getString(JDBC_COL_COLUMN_NAME)).thenReturn("pk");
    when(columnResults.next()).thenReturn(true).thenReturn(true).thenReturn(false);
    when(columnResults.getString(JDBC_COL_COLUMN_NAME)).thenReturn("pk").thenReturn("col");
    when(columnResults.getInt(JDBC_COL_DATA_TYPE))
        .thenReturn(rdbEngineStrategy instanceof RdbEngineSpanner ? Types.NVARCHAR : Types.VARCHAR);
    when(columnResults.getString(JDBC_COL_TYPE_NAME)).thenReturn("VARCHAR");
    if (rdbEngineStrategy instanceof RdbEngineMysql) {
      when(metadata.getPrimaryKeys(NAMESPACE, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
      when(metadata.getColumns(NAMESPACE, NAMESPACE, TABLE, "%")).thenReturn(columnResults);
    } else {
      when(metadata.getPrimaryKeys(null, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
      when(metadata.getColumns(null, NAMESPACE, TABLE, "%")).thenReturn(columnResults);
    }
    return columnResults;
  }

  /**
   * Stubs the engine-specific query that checks the attributes of the columns of a table to import,
   * if the engine has such a query. This must be called after stubbing {@code
   * connection.prepareStatement(anyString())} since the last stubbing takes precedence.
   *
   * @return the statement for the query, or {@code null} if the engine does not have such a query
   */
  @Nullable
  private PreparedStatement stubImportColumnAttributesQuery(
      RdbEngineStrategy rdbEngineStrategy, ResultSet columnAttributeResults) throws SQLException {
    String sql = rdbEngineStrategy.importColumnAttributesSql();
    if (sql == null) {
      return null;
    }
    PreparedStatement columnAttributeStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(sql)).thenReturn(columnAttributeStatement);
    when(columnAttributeStatement.executeQuery()).thenReturn(columnAttributeResults);
    return columnAttributeStatement;
  }

  @ParameterizedTest
  @EnumSource(
      value = RdbEngine.class,
      mode = Mode.EXCLUDE,
      names = {
        "SQLITE",
      })
  public void importTable_ForXBesidesSqlite_ShouldWorkProperly(RdbEngine rdbEngine)
      throws SQLException, ExecutionException {
    // Arrange
    JdbcAdmin adminSpy = spy(createJdbcAdminFor(rdbEngine));

    when(dataSource.getConnection()).thenReturn(connection);
    Statement mockStatement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(mockStatement);
    PreparedStatement maxStringSizeStatement = mock(PreparedStatement.class);
    ResultSet maxStringSizeResultSet = mock(ResultSet.class);
    when(connection.prepareStatement(anyString())).thenReturn(maxStringSizeStatement);
    when(maxStringSizeStatement.executeQuery()).thenReturn(maxStringSizeResultSet);
    when(maxStringSizeResultSet.next()).thenReturn(true);
    when(maxStringSizeResultSet.getString(1)).thenReturn("EXTENDED");
    TableMetadata importedTableMetadata = mock(TableMetadata.class);
    doReturn(importedTableMetadata)
        .when(adminSpy)
        .getImportTableMetadata(anyString(), anyString(), anyMap());
    doNothing().when(adminSpy).createNamespacesTableIfNotExists(connection);
    doNothing().when(adminSpy).upsertIntoNamespacesTable(any(), anyString());
    doNothing()
        .when(adminSpy)
        .addTableMetadata(any(), anyString(), anyString(), any(), anyBoolean(), anyBoolean());

    // Act
    adminSpy.importTable(NAMESPACE, TABLE, Collections.emptyMap(), Collections.emptyMap());

    // Assert
    verify(adminSpy).getImportTableMetadata(NAMESPACE, TABLE, Collections.emptyMap());
    verify(adminSpy).createNamespacesTableIfNotExists(connection);
    verify(adminSpy).upsertIntoNamespacesTable(connection, NAMESPACE);
    verify(adminSpy)
        .addTableMetadata(connection, NAMESPACE, TABLE, importedTableMetadata, true, false);
  }

  @Test
  public void importTable_ForSQLite_ShouldThrowUnsupportedOperationException() {
    // Arrange
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.SQLITE);

    // Act
    Throwable thrown =
        catchThrowable(() -> admin.importTable(NAMESPACE, TABLE, Collections.emptyMap()));

    // Assert
    assertThat(thrown).isInstanceOf(UnsupportedOperationException.class);
  }

  private String prepareSqlForTableCheck(RdbEngine rdbEngine) {
    return getRdbEngineStrategy(rdbEngine).internalTableExistsCheckSql();
  }

  private RdbEngineStrategy getRdbEngineStrategy(RdbEngine rdbEngine) {
    RdbEngineStrategy engine = RDB_ENGINES.get(rdbEngine);
    if (engine == null) {
      throw new AssertionError("RdbEngineStrategy not found for " + rdbEngine);
    }
    return engine;
  }

  @Test
  public void repairNamespace_forMysql_shouldCreateNamespaceIfNotExistsAndUpsertMetadata()
      throws ExecutionException, SQLException {
    repairNamespace_forX_shouldWorkProperly(
        RdbEngine.MYSQL,
        Collections.singletonList("CREATE SCHEMA IF NOT EXISTS `my_ns`"),
        Collections.singletonList("CREATE SCHEMA IF NOT EXISTS `" + METADATA_SCHEMA + "`"),
        "SELECT 1 FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
        "CREATE TABLE IF NOT EXISTS `"
            + METADATA_SCHEMA
            + "`.`namespaces`(`namespace_name` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin, PRIMARY KEY (`namespace_name`))",
        "INSERT INTO `" + METADATA_SCHEMA + "`.`namespaces` VALUES (?)");
  }

  @Test
  public void repairNamespace_forPostgresql_shouldCreateNamespaceIfNotExistsAndUpsertMetadata()
      throws ExecutionException, SQLException {
    repairNamespace_forX_shouldWorkProperly(
        RdbEngine.POSTGRESQL,
        Collections.singletonList("CREATE SCHEMA IF NOT EXISTS \"my_ns\""),
        Collections.singletonList("CREATE SCHEMA IF NOT EXISTS \"" + METADATA_SCHEMA + "\""),
        "SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR(128) COLLATE \"C\", PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void repairNamespace_forSqlServer_shouldCreateNamespaceIfNotExistsAndUpsertMetadata()
      throws ExecutionException, SQLException {
    repairNamespace_forX_shouldWorkProperly(
        RdbEngine.SQL_SERVER,
        Collections.singletonList("CREATE SCHEMA [my_ns]"),
        Collections.singletonList("CREATE SCHEMA [" + METADATA_SCHEMA + "]"),
        "SELECT 1 FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
        "CREATE TABLE ["
            + METADATA_SCHEMA
            + "].[namespaces]([namespace_name] VARCHAR(128) COLLATE Latin1_General_100_BIN2_UTF8, PRIMARY KEY ([namespace_name]))",
        "INSERT INTO [" + METADATA_SCHEMA + "].[namespaces] VALUES (?)");
  }

  @Test
  public void repairNamespace_forOracle_shouldCreateNamespaceIfNotExistsAndUpsertMetadata()
      throws ExecutionException, SQLException {
    repairNamespace_forX_shouldWorkProperly(
        RdbEngine.ORACLE,
        Arrays.asList(
            "CREATE USER \"my_ns\" IDENTIFIED BY \"Oracle1234!@#$\"",
            "ALTER USER \"my_ns\" quota unlimited on USERS"),
        Arrays.asList(
            "CREATE USER \"" + METADATA_SCHEMA + "\" IDENTIFIED BY \"Oracle1234!@#$\"",
            "ALTER USER \"" + METADATA_SCHEMA + "\" quota unlimited on USERS"),
        "SELECT 1 FROM ALL_TABLES WHERE OWNER = ? AND TABLE_NAME = ?",
        "CREATE TABLE \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR2(128) COLLATE BINARY, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void repairNamespace_forDb2_shouldCreateNamespaceIfNotExistsAndUpsertMetadata()
      throws ExecutionException, SQLException {
    repairNamespace_forX_shouldWorkProperly(
        RdbEngine.DB2,
        Collections.singletonList("CREATE SCHEMA \"my_ns\""),
        Collections.singletonList("CREATE SCHEMA \"" + METADATA_SCHEMA + "\""),
        "SELECT 1 FROM SYSCAT.TABLES WHERE TABSCHEMA = ? AND TABNAME = ? AND TYPE = 'T'",
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR(128) NOT NULL, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void repairNamespace_forSpanner_shouldCreateNamespaceIfNotExistsAndUpsertMetadata()
      throws ExecutionException, SQLException {
    repairNamespace_forX_shouldWorkProperly(
        RdbEngine.SPANNER,
        Collections.singletonList("CREATE SCHEMA IF NOT EXISTS \"my_ns\""),
        Collections.singletonList("CREATE SCHEMA IF NOT EXISTS \"" + METADATA_SCHEMA + "\""),
        "SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR(128), PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void repairNamespace_forSqlite_shouldUpsertNamespaceMetadata()
      throws SQLException, ExecutionException {
    repairNamespace_forX_shouldWorkProperly(
        RdbEngine.SQLITE,
        Collections.emptyList(),
        Collections.emptyList(),
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "$namespaces\"(\"namespace_name\" TEXT COLLATE BINARY, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "$namespaces\" VALUES (?)");
  }

  private void repairNamespace_forX_shouldWorkProperly(
      RdbEngine rdbEngine,
      List<String> createSchemaIfNotExistsSqls,
      List<String> createMetadataSchemaSqls,
      String namespacesTableExistsSql,
      String createNamespacesTableSql,
      String insertNamespaceSql)
      throws SQLException, ExecutionException {
    // Arrange
    String namespace = "my_ns";
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    List<Statement> mockedCreateSchemaIfNotExistsStatements = new ArrayList<>();
    for (int i = 0; i < createSchemaIfNotExistsSqls.size(); i++) {
      mockedCreateSchemaIfNotExistsStatements.add(mock(Statement.class));
    }

    PreparedStatement mockedNamespacesTableExistsStatement = mock(PreparedStatement.class);
    ResultSet namespacesTableExistsResultSet = mock(ResultSet.class);
    when(mockedNamespacesTableExistsStatement.executeQuery())
        .thenReturn(namespacesTableExistsResultSet);
    when(namespacesTableExistsResultSet.next()).thenReturn(false);

    List<Statement> mockedCreateMetadataSchemaStatements = new ArrayList<>();
    for (int i = 0; i < createMetadataSchemaSqls.size(); i++) {
      mockedCreateMetadataSchemaStatements.add(mock(Statement.class));
    }

    Statement mockedCreateNamespacesTableStatement = mock(Statement.class);

    List<Statement> statementsMock =
        ImmutableList.<Statement>builder()
            .addAll(mockedCreateSchemaIfNotExistsStatements)
            .addAll(mockedCreateMetadataSchemaStatements)
            .add(mockedCreateNamespacesTableStatement)
            .build();

    when(connection.createStatement())
        .thenReturn(
            statementsMock.get(0),
            statementsMock.subList(1, statementsMock.size()).toArray(new Statement[0]));

    PreparedStatement mockedInsertNamespaceStatement1 = mock(PreparedStatement.class);
    PreparedStatement mockedInsertNamespaceStatement2 = mock(PreparedStatement.class);
    when(connection.prepareStatement(namespacesTableExistsSql))
        .thenReturn(mockedNamespacesTableExistsStatement);
    when(connection.prepareStatement(insertNamespaceSql))
        .thenReturn(mockedInsertNamespaceStatement1, mockedInsertNamespaceStatement2);
    when(dataSource.getConnection()).thenReturn(connection);

    // Act
    admin.repairNamespace(namespace, Collections.emptyMap());

    // Assert
    for (int i = 0; i < createSchemaIfNotExistsSqls.size(); i++) {
      verify(mockedCreateSchemaIfNotExistsStatements.get(i))
          .execute(createSchemaIfNotExistsSqls.get(i));
    }
    for (int i = 0; i < createMetadataSchemaSqls.size(); i++) {
      verify(mockedCreateMetadataSchemaStatements.get(i)).execute(createMetadataSchemaSqls.get(i));
    }
    verify(connection).prepareStatement(namespacesTableExistsSql);
    if (rdbEngine == RdbEngine.SQLITE) {
      verify(mockedNamespacesTableExistsStatement)
          .setString(1, METADATA_SCHEMA + "$" + NamespaceMetadataService.TABLE_NAME);
    } else {
      verify(mockedNamespacesTableExistsStatement).setString(1, METADATA_SCHEMA);
      verify(mockedNamespacesTableExistsStatement)
          .setString(2, NamespaceMetadataService.TABLE_NAME);
    }
    verify(mockedCreateNamespacesTableStatement).execute(createNamespacesTableSql);
    verify(mockedInsertNamespaceStatement1).setString(1, METADATA_SCHEMA);
    verify(mockedInsertNamespaceStatement2).setString(1, namespace);
    verify(mockedInsertNamespaceStatement1).executeUpdate();
    verify(mockedInsertNamespaceStatement2).executeUpdate();
  }

  @Test
  public void repairNamespace_ForSqlite_withInvalidNamespaceName_ShouldThrowExecutionException() {
    // Arrange
    String namespace = "my$ns"; // contains namespace separator

    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.SQLITE);

    // Act
    // Assert
    assertThatThrownBy(() -> admin.repairNamespace(namespace, Collections.emptyMap()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void upgrade_ForMysql_ShouldInsertAllNamespacesFromMetadataTable()
      throws SQLException, ExecutionException {
    upgrade_ForX_ShouldInsertAllNamespacesFromMetadataTable(
        RdbEngine.MYSQL,
        "SELECT DISTINCT `full_table_name` FROM `" + METADATA_SCHEMA + "`.`metadata`",
        ImmutableList.of("CREATE SCHEMA IF NOT EXISTS `" + METADATA_SCHEMA + "`"),
        "CREATE TABLE IF NOT EXISTS `"
            + METADATA_SCHEMA
            + "`.`namespaces`(`namespace_name` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin, PRIMARY KEY (`namespace_name`))",
        "INSERT INTO `" + METADATA_SCHEMA + "`.`namespaces` VALUES (?)");
  }

  @Test
  public void upgrade_ForPosgresql_ShouldInsertAllNamespacesFromMetadataTable()
      throws SQLException, ExecutionException {
    upgrade_ForX_ShouldInsertAllNamespacesFromMetadataTable(
        RdbEngine.POSTGRESQL,
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "\".\"metadata\"",
        ImmutableList.of("CREATE SCHEMA IF NOT EXISTS \"" + METADATA_SCHEMA + "\""),
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR(128) COLLATE \"C\", PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void upgrade_ForOracle_ShouldInsertAllNamespacesFromMetadataTable()
      throws SQLException, ExecutionException {
    upgrade_ForX_ShouldInsertAllNamespacesFromMetadataTable(
        RdbEngine.ORACLE,
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "\".\"metadata\"",
        ImmutableList.of(
            "CREATE USER \"" + METADATA_SCHEMA + "\" IDENTIFIED BY \"Oracle1234!@#$\"",
            "ALTER USER \"" + METADATA_SCHEMA + "\" quota unlimited on USERS"),
        "CREATE TABLE \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR2(128) COLLATE BINARY, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void upgrade_ForSqlServer_ShouldInsertAllNamespacesFromMetadataTable()
      throws SQLException, ExecutionException {
    upgrade_ForX_ShouldInsertAllNamespacesFromMetadataTable(
        RdbEngine.SQL_SERVER,
        "SELECT DISTINCT [full_table_name] FROM [" + METADATA_SCHEMA + "].[metadata]",
        ImmutableList.of("CREATE SCHEMA [" + METADATA_SCHEMA + "]"),
        "CREATE TABLE ["
            + METADATA_SCHEMA
            + "].[namespaces]([namespace_name] VARCHAR(128) COLLATE Latin1_General_100_BIN2_UTF8, PRIMARY KEY ([namespace_name]))",
        "INSERT INTO [" + METADATA_SCHEMA + "].[namespaces] VALUES (?)");
  }

  @Test
  public void upgrade_ForSqlite_ShouldInsertAllNamespacesFromMetadataTable()
      throws SQLException, ExecutionException {
    upgrade_ForX_ShouldInsertAllNamespacesFromMetadataTable(
        RdbEngine.SQLITE,
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "$metadata\"",
        Collections.emptyList(),
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "$namespaces\"(\"namespace_name\" TEXT COLLATE BINARY, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "$namespaces\" VALUES (?)");
  }

  @Test
  public void upgrade_ForDb2_ShouldInsertAllNamespacesFromMetadataTable()
      throws SQLException, ExecutionException {
    upgrade_ForX_ShouldInsertAllNamespacesFromMetadataTable(
        RdbEngine.DB2,
        "SELECT DISTINCT \"full_table_name\" FROM \"" + METADATA_SCHEMA + "\".\"metadata\"",
        ImmutableList.of("CREATE SCHEMA \"" + METADATA_SCHEMA + "\""),
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR(128) NOT NULL, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  private void upgrade_ForX_ShouldInsertAllNamespacesFromMetadataTable(
      RdbEngine rdbEngine,
      String getTableMetadataNamespacesStatement,
      List<String> createMetadataNamespaceStatements,
      String createNamespaceTableStatement,
      String insertNamespaceStatement)
      throws SQLException, ExecutionException {
    // Arrange
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(rdbEngine);
    String checkSql = rdbEngineStrategy.internalTableExistsCheckSql();

    // Instantiate mocks
    PreparedStatement checkMetadataPrepStmt = mock(PreparedStatement.class);
    PreparedStatement checkNamespacesPrepStmt = mock(PreparedStatement.class);
    PreparedStatement insertNamespacePrepStmt1 = mock(PreparedStatement.class);
    PreparedStatement insertNamespacePrepStmt2 = mock(PreparedStatement.class);
    PreparedStatement insertNamespacePrepStmt3 = mock(PreparedStatement.class);
    Statement getTableMetadataNamespacesStatementMock = mock(Statement.class);
    List<Statement> createMetadataNamespaceStatementsMock =
        prepareMockStatements(createMetadataNamespaceStatements.size());
    Statement createNamespaceTableStatementMock = mock(Statement.class);

    // metadata table exists → true; namespaces table exists → false
    ResultSet checkMetadataResultSet = mock(ResultSet.class);
    when(checkMetadataPrepStmt.executeQuery()).thenReturn(checkMetadataResultSet);
    when(checkMetadataResultSet.next()).thenReturn(true);

    ResultSet checkNamespacesResultSet = mock(ResultSet.class);
    when(checkNamespacesPrepStmt.executeQuery()).thenReturn(checkNamespacesResultSet);
    when(checkNamespacesResultSet.next()).thenReturn(false);

    when(connection.prepareStatement(checkSql))
        .thenReturn(checkMetadataPrepStmt, checkNamespacesPrepStmt);
    when(connection.prepareStatement(insertNamespaceStatement))
        .thenReturn(insertNamespacePrepStmt1, insertNamespacePrepStmt2, insertNamespacePrepStmt3);

    // virtualTableMetadataService is a mock; stub it to return empty set
    when(virtualTableMetadataService.getNamespaceNamesOfExistingTables(connection))
        .thenReturn(Collections.emptySet());

    List<Statement> statementsMock =
        ImmutableList.<Statement>builder()
            .add(getTableMetadataNamespacesStatementMock)
            .addAll(createMetadataNamespaceStatementsMock)
            .add(createNamespaceTableStatementMock)
            .build();

    // Prepare calls
    when(connection.createStatement())
        .thenReturn(
            statementsMock.get(0),
            statementsMock.subList(1, statementsMock.size()).toArray(new Statement[0]));
    when(dataSource.getConnection()).thenReturn(connection);

    ResultSet resultSet1 =
        mockResultSet(
            new SelectFullTableNameFromMetadataTableResultSetMocker.Row("ns1.tbl1"),
            new SelectFullTableNameFromMetadataTableResultSetMocker.Row("ns1.tbl2"),
            new SelectFullTableNameFromMetadataTableResultSetMocker.Row("ns2.tbl3"));
    when(getTableMetadataNamespacesStatementMock.executeQuery(anyString())).thenReturn(resultSet1);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.upgrade(Collections.emptyMap());

    // Assert
    verify(connection, times(2)).prepareStatement(checkSql);
    // metadata table check bindings
    if (rdbEngine == RdbEngine.SQLITE) {
      verify(checkMetadataPrepStmt).setString(1, METADATA_SCHEMA + "$metadata");
    } else {
      verify(checkMetadataPrepStmt).setString(1, METADATA_SCHEMA);
      verify(checkMetadataPrepStmt).setString(2, "metadata");
    }
    // namespaces check bindings
    if (rdbEngine == RdbEngine.SQLITE) {
      verify(checkNamespacesPrepStmt).setString(1, METADATA_SCHEMA + "$namespaces");
    } else {
      verify(checkNamespacesPrepStmt).setString(1, METADATA_SCHEMA);
      verify(checkNamespacesPrepStmt).setString(2, "namespaces");
    }
    verify(getTableMetadataNamespacesStatementMock)
        .executeQuery(getTableMetadataNamespacesStatement);
    for (int i = 0; i < createMetadataNamespaceStatementsMock.size(); i++) {
      verify(createMetadataNamespaceStatementsMock.get(i))
          .execute(createMetadataNamespaceStatements.get(i));
    }
    verify(createNamespaceTableStatementMock).execute(createNamespaceTableStatement);
    verify(connection, times(3)).prepareStatement(insertNamespaceStatement);
    verify(insertNamespacePrepStmt1).setString(1, METADATA_SCHEMA);
    verify(insertNamespacePrepStmt2).setString(1, "ns2");
    verify(insertNamespacePrepStmt3).setString(1, "ns1");
    verify(insertNamespacePrepStmt1).executeUpdate();
    verify(insertNamespacePrepStmt2).executeUpdate();
    verify(insertNamespacePrepStmt3).executeUpdate();
  }

  private List<Statement> prepareMockStatements(int count) {
    List<Statement> statements = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      Statement statement = mock(Statement.class);
      statements.add(statement);
    }
    return statements;
  }

  @Test
  public void upgrade_WithRegularAndVirtualTables_ShouldInsertAllNamespaces() throws Exception {
    // Arrange
    when(dataSource.getConnection()).thenReturn(connection);

    Set<String> regularTableNamespaces = new HashSet<>(Arrays.asList("ns1", "ns2"));
    Set<String> virtualTableNamespaces = new HashSet<>(Arrays.asList("ns2", "ns3"));

    when(tableMetadataService.getNamespaceNamesOfExistingTables(connection))
        .thenReturn(regularTableNamespaces);
    when(virtualTableMetadataService.getNamespaceNamesOfExistingTables(connection))
        .thenReturn(virtualTableNamespaces);

    JdbcAdmin admin = createJdbcAdmin();
    JdbcAdmin spyAdmin = spy(admin);
    doNothing().when(spyAdmin).createMetadataSchemaIfNotExists(any(Connection.class));

    // Act
    spyAdmin.upgrade(Collections.emptyMap());

    // Assert
    verify(tableMetadataService).getNamespaceNamesOfExistingTables(eq(connection));
    verify(virtualTableMetadataService).getNamespaceNamesOfExistingTables(eq(connection));
    verify(spyAdmin).createMetadataSchemaIfNotExists(eq(connection));
    verify(namespaceMetadataService).createNamespacesTableIfNotExists(eq(connection));

    // Verify that upsertIntoNamespacesTable was called for all unique namespaces (ns1, ns2, ns3)
    verify(namespaceMetadataService).upsertIntoNamespacesTable(eq(connection), eq("ns1"));
    verify(namespaceMetadataService).upsertIntoNamespacesTable(eq(connection), eq("ns2"));
    verify(namespaceMetadataService).upsertIntoNamespacesTable(eq(connection), eq("ns3"));
    verify(namespaceMetadataService, times(3))
        .upsertIntoNamespacesTable(eq(connection), anyString());
  }

  @Test
  public void upgrade_WithOnlyVirtualTables_ShouldInsertVirtualTableNamespaces() throws Exception {
    // Arrange
    when(dataSource.getConnection()).thenReturn(connection);

    Set<String> regularTableNamespaces = Collections.emptySet();
    Set<String> virtualTableNamespaces = new HashSet<>(Arrays.asList("ns1", "ns2"));

    when(tableMetadataService.getNamespaceNamesOfExistingTables(connection))
        .thenReturn(regularTableNamespaces);
    when(virtualTableMetadataService.getNamespaceNamesOfExistingTables(connection))
        .thenReturn(virtualTableNamespaces);

    JdbcAdmin admin = createJdbcAdmin();
    JdbcAdmin spyAdmin = spy(admin);
    doNothing().when(spyAdmin).createMetadataSchemaIfNotExists(any(Connection.class));

    // Act
    spyAdmin.upgrade(Collections.emptyMap());

    // Assert
    verify(tableMetadataService).getNamespaceNamesOfExistingTables(eq(connection));
    verify(virtualTableMetadataService).getNamespaceNamesOfExistingTables(eq(connection));
    verify(spyAdmin).createMetadataSchemaIfNotExists(eq(connection));
    verify(namespaceMetadataService).createNamespacesTableIfNotExists(eq(connection));

    // Verify that upsertIntoNamespacesTable was called for all namespaces (ns1, ns2)
    verify(namespaceMetadataService).upsertIntoNamespacesTable(eq(connection), eq("ns1"));
    verify(namespaceMetadataService).upsertIntoNamespacesTable(eq(connection), eq("ns2"));
    verify(namespaceMetadataService, times(2))
        .upsertIntoNamespacesTable(eq(connection), anyString());
  }

  @Test
  public void upgrade_WithNoTables_ShouldNotInsertAnyNamespaces() throws Exception {
    // Arrange
    when(dataSource.getConnection()).thenReturn(connection);

    Set<String> regularTableNamespaces = Collections.emptySet();
    Set<String> virtualTableNamespaces = Collections.emptySet();

    when(tableMetadataService.getNamespaceNamesOfExistingTables(connection))
        .thenReturn(regularTableNamespaces);
    when(virtualTableMetadataService.getNamespaceNamesOfExistingTables(connection))
        .thenReturn(virtualTableNamespaces);

    JdbcAdmin admin = createJdbcAdmin();
    JdbcAdmin spyAdmin = spy(admin);

    // Act
    spyAdmin.upgrade(Collections.emptyMap());

    // Assert
    verify(tableMetadataService).getNamespaceNamesOfExistingTables(eq(connection));
    verify(virtualTableMetadataService).getNamespaceNamesOfExistingTables(eq(connection));
    verify(spyAdmin, never()).createMetadataSchemaIfNotExists(any(Connection.class));
    verify(namespaceMetadataService, never())
        .createNamespacesTableIfNotExists(any(Connection.class));
    verify(namespaceMetadataService, never())
        .upsertIntoNamespacesTable(any(Connection.class), anyString());
  }

  @Test
  public void upgrade_SQLExceptionThrown_ShouldThrowExecutionException() throws Exception {
    // Arrange
    when(dataSource.getConnection()).thenReturn(connection);

    SQLException sqlException = new SQLException("Table metadata error");
    when(tableMetadataService.getNamespaceNamesOfExistingTables(connection))
        .thenThrow(sqlException);

    JdbcAdmin admin = createJdbcAdmin();

    // Act Assert
    assertThatThrownBy(() -> admin.upgrade(Collections.emptyMap()))
        .isInstanceOf(ExecutionException.class)
        .hasMessage("Upgrading the ScalarDB environment failed")
        .hasCause(sqlException);
  }

  @ParameterizedTest
  @EnumSource(value = RdbEngine.class)
  public void upsertIntoNamespacesTable_ForNonExistingNamespace_ShouldInsertNamespacesMetadata(
      RdbEngine rdbEngine) throws SQLException {
    // Arrange
    PreparedStatement insertStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(anyString())).thenReturn(insertStatement);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.upsertIntoNamespacesTable(connection, NAMESPACE);

    // Assert
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(rdbEngine);
    verify(connection)
        .prepareStatement(
            "INSERT INTO "
                + rdbEngineStrategy.encloseFullTableName(
                    METADATA_SCHEMA, NamespaceMetadataService.TABLE_NAME)
                + " VALUES (?)");
    verify(insertStatement).setString(1, NAMESPACE);
    verify(insertStatement).executeUpdate();
  }

  @ParameterizedTest
  @EnumSource(value = RdbEngine.class)
  public void upsertIntoNamespacesTable_ForExistingNamespace_ShouldNotThrowException(
      RdbEngine rdbEngine) throws SQLException {
    // Arrange
    PreparedStatement insertStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(anyString())).thenReturn(insertStatement);
    doThrow(prepareDuplicatedKeyException(rdbEngine)).when(insertStatement).executeUpdate();
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.upsertIntoNamespacesTable(connection, NAMESPACE);

    // Assert
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(rdbEngine);
    verify(connection)
        .prepareStatement(
            "INSERT INTO "
                + rdbEngineStrategy.encloseFullTableName(
                    METADATA_SCHEMA, NamespaceMetadataService.TABLE_NAME)
                + " VALUES (?)");
    verify(insertStatement).setString(1, NAMESPACE);
    verify(insertStatement).executeUpdate();
  }

  @Test
  public void
      createNamespaceTableIfNotExists_forMysql_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists()
          throws ExecutionException, SQLException {
    createNamespaceTableIfNotExists_forX_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists(
        RdbEngine.MYSQL,
        "CREATE TABLE IF NOT EXISTS `"
            + METADATA_SCHEMA
            + "`.`namespaces`(`namespace_name` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin, PRIMARY KEY (`namespace_name`))",
        "INSERT INTO `" + METADATA_SCHEMA + "`.`namespaces` VALUES (?)");
  }

  @Test
  public void
      createNamespaceTableIfNotExists_forPosgresql_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists()
          throws ExecutionException, SQLException {
    createNamespaceTableIfNotExists_forX_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists(
        RdbEngine.POSTGRESQL,
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR(128) COLLATE \"C\", PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void
      createNamespaceTableIfNotExists_forSqlServer_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists()
          throws ExecutionException, SQLException {
    createNamespaceTableIfNotExists_forX_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists(
        RdbEngine.SQL_SERVER,
        "CREATE TABLE ["
            + METADATA_SCHEMA
            + "].[namespaces]([namespace_name] VARCHAR(128) COLLATE Latin1_General_100_BIN2_UTF8, PRIMARY KEY ([namespace_name]))",
        "INSERT INTO [" + METADATA_SCHEMA + "].[namespaces] VALUES (?)");
  }

  @Test
  public void
      createNamespaceTableIfNotExists_forOracle_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists()
          throws ExecutionException, SQLException {
    createNamespaceTableIfNotExists_forX_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists(
        RdbEngine.ORACLE,
        "CREATE TABLE \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR2(128) COLLATE BINARY, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void
      createNamespaceTableIfNotExists_forSqlite_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists()
          throws ExecutionException, SQLException {
    createNamespaceTableIfNotExists_forX_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists(
        RdbEngine.SQLITE,
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "$namespaces\"(\"namespace_name\" TEXT COLLATE BINARY, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "$namespaces\" VALUES (?)");
  }

  @Test
  public void
      createNamespaceTableIfNotExists_forDb2_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists()
          throws ExecutionException, SQLException {
    createNamespaceTableIfNotExists_forX_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists(
        RdbEngine.DB2,
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR(128) NOT NULL, PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  @Test
  public void
      createNamespaceTableIfNotExists_forSpanner_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists()
          throws ExecutionException, SQLException {
    createNamespaceTableIfNotExists_forX_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists(
        RdbEngine.SPANNER,
        "CREATE TABLE IF NOT EXISTS \""
            + METADATA_SCHEMA
            + "\".\"namespaces\"(\"namespace_name\" VARCHAR(128), PRIMARY KEY (\"namespace_name\"))",
        "INSERT INTO \"" + METADATA_SCHEMA + "\".\"namespaces\" VALUES (?)");
  }

  public void
      createNamespaceTableIfNotExists_forX_shouldCreateMetadataSchemaAndNamespacesTableIfNotExists(
          RdbEngine rdbEngine, String createNamespacesTableSql, String insertNamespaceSql)
          throws SQLException {
    // Arrange
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(rdbEngine);
    String checkSql = rdbEngineStrategy.internalTableExistsCheckSql();

    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    PreparedStatement mockedNamespacesTableExistsStatement = mock(PreparedStatement.class);
    ResultSet namespacesTableExistsResultSet = mock(ResultSet.class);
    when(mockedNamespacesTableExistsStatement.executeQuery())
        .thenReturn(namespacesTableExistsResultSet);
    when(namespacesTableExistsResultSet.next()).thenReturn(false);
    when(connection.prepareStatement(checkSql)).thenReturn(mockedNamespacesTableExistsStatement);

    Statement mockedCreateNamespacesTableStatement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(mockedCreateNamespacesTableStatement);

    PreparedStatement mockedInsertNamespaceStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(insertNamespaceSql))
        .thenReturn(mockedInsertNamespaceStatement);

    // Act
    admin.createNamespacesTableIfNotExists(connection);

    // Assert
    verify(connection).prepareStatement(checkSql);
    if (rdbEngine == RdbEngine.SQLITE) {
      verify(mockedNamespacesTableExistsStatement).setString(1, METADATA_SCHEMA + "$namespaces");
    } else {
      verify(mockedNamespacesTableExistsStatement).setString(1, METADATA_SCHEMA);
      verify(mockedNamespacesTableExistsStatement).setString(2, "namespaces");
    }
    verify(mockedCreateNamespacesTableStatement).execute(createNamespacesTableSql);
    verify(mockedInsertNamespaceStatement).setString(1, METADATA_SCHEMA);
    verify(mockedInsertNamespaceStatement).executeUpdate();
  }

  private SQLException prepareDuplicatedKeyException(RdbEngine rdbEngine) {
    SQLException duplicateKeyException;
    switch (rdbEngine) {
      case SQL_SERVER:
      case MYSQL:
      case ORACLE:
      case MARIADB:
        duplicateKeyException = mock(SQLException.class);
        when(duplicateKeyException.getSQLState()).thenReturn("23000");
        break;
      case POSTGRESQL:
      case YUGABYTE:
        duplicateKeyException = mock(SQLException.class);
        when(duplicateKeyException.getSQLState()).thenReturn("23505");
        break;
      case SPANNER:
        duplicateKeyException = mock(SQLException.class);
        when(duplicateKeyException.getErrorCode()).thenReturn(Code.ALREADY_EXISTS_VALUE);
        break;
      case SQLITE:
        SQLiteException sqLiteException = mock(SQLiteException.class);
        when(sqLiteException.getResultCode())
            .thenReturn(SQLiteErrorCode.SQLITE_CONSTRAINT_PRIMARYKEY);
        duplicateKeyException = sqLiteException;
        break;
      case DB2:
        duplicateKeyException = mock(SQLException.class);
        when(duplicateKeyException.getErrorCode()).thenReturn(-803);
        break;
      default:
        throw new AssertionError("Unsupported rdbEngine " + rdbEngine);
    }
    return duplicateKeyException;
  }

  @ParameterizedTest
  @EnumSource(value = RdbEngine.class)
  public void upsertIntoNamespacesTable_ForNonDuplicatedKeyException_ShouldThrowSqlException(
      RdbEngine rdbEngine) throws SQLException {
    // Arrange
    PreparedStatement insertStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(anyString())).thenReturn(insertStatement);
    SQLException anySqlException;
    if (rdbEngine == RdbEngine.SQLITE) {
      SQLiteException sqLiteException = mock(SQLiteException.class);
      when(sqLiteException.getResultCode()).thenReturn(SQLiteErrorCode.SQLITE_IOERR);
      anySqlException = sqLiteException;
    } else {
      anySqlException = mock(SQLException.class);
      when(anySqlException.getSQLState()).thenReturn("foo");
    }
    doThrow(anySqlException).when(insertStatement).executeUpdate();
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    assertThatThrownBy(() -> admin.upsertIntoNamespacesTable(connection, NAMESPACE))
        .isEqualTo(anySqlException);

    // Assert
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(rdbEngine);
    verify(connection)
        .prepareStatement(
            "INSERT INTO "
                + rdbEngineStrategy.encloseFullTableName(
                    METADATA_SCHEMA, NamespaceMetadataService.TABLE_NAME)
                + " VALUES (?)");
    verify(insertStatement).setString(1, NAMESPACE);
    verify(insertStatement).executeUpdate();
  }

  @Test
  void hasDifferentClusteringOrders_GivenOnlyAscOrders_ShouldReturnFalse() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addClusteringKey("ck1", Order.ASC)
            .addClusteringKey("ck2", Order.ASC)
            .addColumn("pk", DataType.INT)
            .addColumn("ck1", DataType.INT)
            .addColumn("ck2", DataType.INT)
            .addColumn("value", DataType.TEXT)
            .build();

    // Act
    // Assert
    assertThat(hasDifferentClusteringOrders(metadata)).isFalse();
  }

  @Test
  void hasDifferentClusteringOrders_GivenOnlyDescOrders_ShouldReturnFalse() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addClusteringKey("ck1", Order.DESC)
            .addClusteringKey("ck2", Order.DESC)
            .addColumn("pk", DataType.INT)
            .addColumn("ck1", DataType.INT)
            .addColumn("ck2", DataType.INT)
            .addColumn("value", DataType.TEXT)
            .build();

    // Act
    // Assert
    assertThat(hasDifferentClusteringOrders(metadata)).isFalse();
  }

  @Test
  void hasDifferentClusteringOrders_GivenBothAscAndDescOrders_ShouldReturnTrue() {
    // Arrange
    TableMetadata metadata1 =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addClusteringKey("ck1", Order.ASC)
            .addClusteringKey("ck2", Order.DESC)
            .addColumn("pk", DataType.INT)
            .addColumn("ck1", DataType.INT)
            .addColumn("ck2", DataType.INT)
            .addColumn("value", DataType.TEXT)
            .build();
    TableMetadata metadata2 =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addClusteringKey("ck1", Order.DESC)
            .addClusteringKey("ck2", Order.ASC)
            .addColumn("pk", DataType.INT)
            .addColumn("ck1", DataType.INT)
            .addColumn("ck2", DataType.INT)
            .addColumn("value", DataType.TEXT)
            .build();

    // Act
    // Assert
    assertThat(hasDifferentClusteringOrders(metadata1)).isTrue();
    assertThat(hasDifferentClusteringOrders(metadata2)).isTrue();
  }

  @Test
  void
      createTableInternal_Db2_WithBlobColumnAsKeyOrIndex_ShouldThrowUnsupportedOperationException() {
    // Arrange
    TableMetadata metadata1 =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.BLOB).build();
    TableMetadata metadata2 =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addClusteringKey("ck")
            .addColumn("pk", DataType.INT)
            .addColumn("ck", DataType.BLOB)
            .build();
    TableMetadata metadata3 =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addColumn("pk", DataType.INT)
            .addColumn("col", DataType.BLOB)
            .addSecondaryIndex("col")
            .build();
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.DB2);

    // Act Assert
    assertThatThrownBy(() -> admin.createTableInternal(connection, "ns", "tbl", metadata1, false))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContainingAll("BLOB", "key");
    assertThatThrownBy(() -> admin.createTableInternal(connection, "ns", "tbl", metadata2, false))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContainingAll("BLOB", "key");
    assertThatThrownBy(() -> admin.createTableInternal(connection, "ns", "tbl", metadata3, false))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContainingAll("BLOB", "index");
  }

  @Test
  void createIndex_Db2_WithBlobColumnAsKeyOrIndex_ShouldThrowUnsupportedOperationException()
      throws SQLException {
    // Arrange
    String namespace = "my_ns";
    String table = "my_tbl";
    String indexColumn = "index_col";
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.DB2);

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "pk", DataType.BOOLEAN.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                indexColumn, DataType.BLOB.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    Statement statement = mock(Statement.class);

    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);

    // Act Assert
    assertThatThrownBy(
            () -> admin.createIndex(namespace, table, indexColumn, Collections.emptyMap()))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContainingAll("BLOB", "index");
  }

  @Test
  void
      createTableInternal_Oracle_WithBlobColumnAsKeyOrIndex_ShouldThrowUnsupportedOperationException() {
    // Arrange
    TableMetadata metadata1 =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.BLOB).build();
    TableMetadata metadata2 =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addClusteringKey("ck")
            .addColumn("pk", DataType.INT)
            .addColumn("ck", DataType.BLOB)
            .build();
    TableMetadata metadata3 =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addColumn("pk", DataType.INT)
            .addColumn("col", DataType.BLOB)
            .addSecondaryIndex("col")
            .build();
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.ORACLE);

    // Act Assert
    assertThatThrownBy(() -> admin.createTableInternal(connection, "ns", "tbl", metadata1, false))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContainingAll("BLOB", "key");
    assertThatThrownBy(() -> admin.createTableInternal(connection, "ns", "tbl", metadata2, false))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContainingAll("BLOB", "key");
    assertThatThrownBy(() -> admin.createTableInternal(connection, "ns", "tbl", metadata3, false))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContainingAll("BLOB", "index");
  }

  @Test
  void createIndex_Oracle_WithBlobColumnAsKeyOrIndex_ShouldThrowUnsupportedOperationException()
      throws SQLException {
    // Arrange
    String namespace = "my_ns";
    String table = "my_tbl";
    String indexColumn = "index_col";
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.ORACLE);

    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "pk", DataType.BOOLEAN.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                indexColumn, DataType.BLOB.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    Statement statement = mock(Statement.class);

    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);

    // Act Assert
    assertThatThrownBy(
            () -> admin.createIndex(namespace, table, indexColumn, Collections.emptyMap()))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContainingAll("BLOB", "index");
  }

  private RdbEngineStrategy mysqlWithSourceKeyCollations(
      String leftKeyCollation, String rightKeyCollation) throws SQLException {
    TableMetadata leftSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addColumn("pk", DataType.TEXT)
            .addColumn("col1", DataType.INT)
            .build();
    TableMetadata rightSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addColumn("pk", DataType.TEXT)
            .addColumn("col2", DataType.INT)
            .build();
    when(tableMetadataService.getTableMetadata(any(Connection.class), eq("ns"), eq("left_table")))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataService.getTableMetadata(any(Connection.class), eq("ns"), eq("right_table")))
        .thenReturn(rightSourceTableMetadata);
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    doReturn(ImmutableMap.of("pk", new TextColumnCollation(leftKeyCollation, "utf8mb4")))
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), eq("ns"), eq("left_table"));
    doReturn(ImmutableMap.of("pk", new TextColumnCollation(rightKeyCollation, "utf8mb4")))
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), eq("ns"), eq("right_table"));
    return rdbEngineStrategy;
  }

  @Test
  public void
      createVirtualTable_SourceTextKeysWithDifferentCollations_ShouldThrowIllegalArgumentException()
          throws Exception {
    // Arrange
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    JdbcAdmin admin =
        createJdbcAdminWithMetadataServicesFor(
            mysqlWithSourceKeyCollations("utf8mb4_bin", "utf8mb4_0900_bin"));

    // Act
    Throwable thrown =
        catchThrowable(
            () ->
                admin.createVirtualTable(
                    "ns",
                    "vtable",
                    "ns",
                    "left_table",
                    "ns",
                    "right_table",
                    VirtualTableJoinType.INNER,
                    Collections.emptyMap()));

    // Assert
    assertThat(thrown)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            CoreError.JDBC_VIRTUAL_TABLE_SOURCE_KEYS_HAVE_DIFFERENT_COLLATIONS.buildMessage(
                "pk", "ns.left_table", "utf8mb4_bin", "ns.right_table", "utf8mb4_0900_bin"));
    verify(statement, never()).execute(anyString());
  }

  @Test
  public void createVirtualTable_SourceTextKeysWithSameCollation_ShouldCreateView()
      throws Exception {
    // Arrange
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    JdbcAdmin admin =
        spy(
            createJdbcAdminWithMetadataServicesFor(
                mysqlWithSourceKeyCollations("utf8mb4_bin", "utf8mb4_bin")));
    doNothing().when(admin).createMetadataSchemaIfNotExists(any(Connection.class));

    // Act
    admin.createVirtualTable(
        "ns",
        "vtable",
        "ns",
        "left_table",
        "ns",
        "right_table",
        VirtualTableJoinType.INNER,
        Collections.emptyMap());

    // Assert
    verify(statement).execute(startsWith("CREATE VIEW"));
  }

  @SuppressFBWarnings("SQL_NONCONSTANT_STRING_PASSED_TO_EXECUTE")
  @Test
  public void createVirtualTable_WithInnerJoin_ShouldCreateViewWithInnerJoin() throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";
    VirtualTableJoinType joinType = VirtualTableJoinType.INNER;

    TableMetadata leftSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addClusteringKey("ck1", Order.ASC)
            .addColumn("pk1", DataType.INT)
            .addColumn("ck1", DataType.TEXT)
            .addColumn("col1", DataType.INT)
            .build();

    TableMetadata rightSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addClusteringKey("ck1", Order.ASC)
            .addColumn("pk1", DataType.INT)
            .addColumn("ck1", DataType.TEXT)
            .addColumn("col2", DataType.TEXT)
            .build();

    when(tableMetadataService.getTableMetadata(
            any(Connection.class), eq(leftSourceNamespace), eq(leftSourceTable)))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataService.getTableMetadata(
            any(Connection.class), eq(rightSourceNamespace), eq(rightSourceTable)))
        .thenReturn(rightSourceTableMetadata);

    Statement statement = mock(Statement.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);
    mockEmptyCatalogQueries();
    doNothing()
        .when(virtualTableMetadataService)
        .createVirtualTablesTableIfNotExists(any(Connection.class));
    doNothing()
        .when(virtualTableMetadataService)
        .insertIntoVirtualTablesTable(
            any(Connection.class),
            anyString(),
            anyString(),
            anyString(),
            anyString(),
            anyString(),
            anyString(),
            any(VirtualTableJoinType.class),
            anyString());

    ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);

    // Build expected SQL (MySQL)
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(RdbEngine.MYSQL);
    String expectedSql =
        "CREATE VIEW "
            + rdbEngineStrategy.encloseFullTableName(namespace, table)
            + " AS SELECT t1."
            + rdbEngineStrategy.enclose("pk1")
            + " AS "
            + rdbEngineStrategy.enclose("pk1")
            + ", t1."
            + rdbEngineStrategy.enclose("ck1")
            + " AS "
            + rdbEngineStrategy.enclose("ck1")
            + ", t1."
            + rdbEngineStrategy.enclose("col1")
            + " AS "
            + rdbEngineStrategy.enclose("col1")
            + ", t2."
            + rdbEngineStrategy.enclose("col2")
            + " AS "
            + rdbEngineStrategy.enclose("col2")
            + " FROM "
            + rdbEngineStrategy.encloseFullTableName(leftSourceNamespace, leftSourceTable)
            + " t1 INNER JOIN "
            + rdbEngineStrategy.encloseFullTableName(rightSourceNamespace, rightSourceTable)
            + " t2 ON t1."
            + rdbEngineStrategy.enclose("pk1")
            + " = t2."
            + rdbEngineStrategy.enclose("pk1")
            + " AND t1."
            + rdbEngineStrategy.enclose("ck1")
            + " = t2."
            + rdbEngineStrategy.enclose("ck1");

    JdbcAdmin admin = createJdbcAdmin();
    JdbcAdmin spyAdmin = spy(admin);
    doNothing().when(spyAdmin).createMetadataSchemaIfNotExists(any(Connection.class));

    // Act
    spyAdmin.createVirtualTable(
        namespace,
        table,
        leftSourceNamespace,
        leftSourceTable,
        rightSourceNamespace,
        rightSourceTable,
        joinType,
        Collections.emptyMap());

    // Assert
    verify(statement).execute(sqlCaptor.capture());
    String executedSql = sqlCaptor.getValue();
    assertThat(executedSql).isEqualTo(expectedSql);
    verify(spyAdmin).createMetadataSchemaIfNotExists(eq(connection));
    verify(virtualTableMetadataService).createVirtualTablesTableIfNotExists(eq(connection));
    verify(virtualTableMetadataService)
        .insertIntoVirtualTablesTable(
            any(Connection.class),
            eq(namespace),
            eq(table),
            eq(leftSourceNamespace),
            eq(leftSourceTable),
            eq(rightSourceNamespace),
            eq(rightSourceTable),
            eq(joinType),
            eq(""));
  }

  @SuppressFBWarnings("SQL_NONCONSTANT_STRING_PASSED_TO_EXECUTE")
  @Test
  public void createVirtualTable_WithLeftOuterJoin_ShouldCreateViewWithLeftOuterJoin()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";
    VirtualTableJoinType joinType = VirtualTableJoinType.LEFT_OUTER;

    TableMetadata leftSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addClusteringKey("ck1", Order.ASC)
            .addColumn("pk1", DataType.INT)
            .addColumn("ck1", DataType.TEXT)
            .addColumn("col1", DataType.INT)
            .build();

    TableMetadata rightSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addClusteringKey("ck1", Order.ASC)
            .addColumn("pk1", DataType.INT)
            .addColumn("ck1", DataType.TEXT)
            .addColumn("col2", DataType.TEXT)
            .build();

    when(tableMetadataService.getTableMetadata(
            any(Connection.class), eq(leftSourceNamespace), eq(leftSourceTable)))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataService.getTableMetadata(
            any(Connection.class), eq(rightSourceNamespace), eq(rightSourceTable)))
        .thenReturn(rightSourceTableMetadata);

    Statement statement = mock(Statement.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);
    mockEmptyCatalogQueries();
    doNothing()
        .when(virtualTableMetadataService)
        .createVirtualTablesTableIfNotExists(any(Connection.class));
    doNothing()
        .when(virtualTableMetadataService)
        .insertIntoVirtualTablesTable(
            any(Connection.class),
            anyString(),
            anyString(),
            anyString(),
            anyString(),
            anyString(),
            anyString(),
            any(VirtualTableJoinType.class),
            anyString());

    ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);

    // Build expected SQL (MySQL)
    RdbEngineStrategy rdbEngineStrategy = getRdbEngineStrategy(RdbEngine.MYSQL);
    String expectedSql =
        "CREATE VIEW "
            + rdbEngineStrategy.encloseFullTableName(namespace, table)
            + " AS SELECT t1."
            + rdbEngineStrategy.enclose("pk1")
            + " AS "
            + rdbEngineStrategy.enclose("pk1")
            + ", t1."
            + rdbEngineStrategy.enclose("ck1")
            + " AS "
            + rdbEngineStrategy.enclose("ck1")
            + ", t1."
            + rdbEngineStrategy.enclose("col1")
            + " AS "
            + rdbEngineStrategy.enclose("col1")
            + ", t2."
            + rdbEngineStrategy.enclose("col2")
            + " AS "
            + rdbEngineStrategy.enclose("col2")
            + " FROM "
            + rdbEngineStrategy.encloseFullTableName(leftSourceNamespace, leftSourceTable)
            + " t1 LEFT OUTER JOIN "
            + rdbEngineStrategy.encloseFullTableName(rightSourceNamespace, rightSourceTable)
            + " t2 ON t1."
            + rdbEngineStrategy.enclose("pk1")
            + " = t2."
            + rdbEngineStrategy.enclose("pk1")
            + " AND t1."
            + rdbEngineStrategy.enclose("ck1")
            + " = t2."
            + rdbEngineStrategy.enclose("ck1");

    JdbcAdmin admin = createJdbcAdmin();
    JdbcAdmin spyAdmin = spy(admin);
    doNothing().when(spyAdmin).createMetadataSchemaIfNotExists(any(Connection.class));

    // Act
    spyAdmin.createVirtualTable(
        namespace,
        table,
        leftSourceNamespace,
        leftSourceTable,
        rightSourceNamespace,
        rightSourceTable,
        joinType,
        Collections.emptyMap());

    // Assert
    verify(statement).execute(sqlCaptor.capture());
    String executedSql = sqlCaptor.getValue();
    assertThat(executedSql).isEqualTo(expectedSql);
    verify(spyAdmin).createMetadataSchemaIfNotExists(eq(connection));
    verify(virtualTableMetadataService).createVirtualTablesTableIfNotExists(eq(connection));
    verify(virtualTableMetadataService)
        .insertIntoVirtualTablesTable(
            eq(connection),
            eq(namespace),
            eq(table),
            eq(leftSourceNamespace),
            eq(leftSourceTable),
            eq(rightSourceNamespace),
            eq(rightSourceTable),
            eq(joinType),
            eq(""));
  }

  @Test
  public void createVirtualTable_SQLExceptionThrown_ShouldThrowExecutionException()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";
    String leftSourceNamespace = "ns";
    String leftSourceTable = "left_table";
    String rightSourceNamespace = "ns";
    String rightSourceTable = "right_table";
    VirtualTableJoinType joinType = VirtualTableJoinType.INNER;

    Statement statement = mock(Statement.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);
    mockEmptyCatalogQueries();

    TableMetadata leftSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addClusteringKey("ck1")
            .addColumn("pk1", DataType.TEXT)
            .addColumn("ck1", DataType.TEXT)
            .addColumn("col1", DataType.TEXT)
            .build();

    TableMetadata rightSourceTableMetadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk1")
            .addClusteringKey("ck1")
            .addColumn("pk1", DataType.TEXT)
            .addColumn("ck1", DataType.TEXT)
            .addColumn("col2", DataType.TEXT)
            .build();

    when(tableMetadataService.getTableMetadata(
            any(Connection.class), eq(leftSourceNamespace), eq(leftSourceTable)))
        .thenReturn(leftSourceTableMetadata);
    when(tableMetadataService.getTableMetadata(
            any(Connection.class), eq(rightSourceNamespace), eq(rightSourceTable)))
        .thenReturn(rightSourceTableMetadata);

    SQLException sqlException = new SQLException("SQL error occurred");
    when(statement.execute(anyString())).thenThrow(sqlException);

    JdbcAdmin admin = createJdbcAdmin();

    // Act Assert
    assertThatThrownBy(
            () ->
                admin.createVirtualTable(
                    namespace,
                    table,
                    leftSourceNamespace,
                    leftSourceTable,
                    rightSourceNamespace,
                    rightSourceTable,
                    joinType,
                    Collections.emptyMap()))
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
  }

  @Test
  public void getVirtualTableInfo_VirtualTableExists_ShouldReturnVirtualTableInfo()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";

    when(dataSource.getConnection()).thenReturn(connection);

    VirtualTableInfo expectedVirtualTableInfo = mock(VirtualTableInfo.class);

    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(expectedVirtualTableInfo);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    Optional<VirtualTableInfo> result = admin.getVirtualTableInfo(namespace, table);

    // Assert
    assertThat(result).isPresent();
    assertThat(result.get()).isEqualTo(expectedVirtualTableInfo);
    verify(virtualTableMetadataService)
        .getVirtualTableInfo(eq(connection), eq(namespace), eq(table));
  }

  @Test
  public void getVirtualTableInfo_VirtualTableDoesNotExist_ShouldReturnEmptyOptional()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";

    when(dataSource.getConnection()).thenReturn(connection);

    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenReturn(null);

    JdbcAdmin admin = createJdbcAdmin();

    // Act
    Optional<VirtualTableInfo> result = admin.getVirtualTableInfo(namespace, table);

    // Assert
    assertThat(result).isEmpty();
    verify(virtualTableMetadataService)
        .getVirtualTableInfo(eq(connection), eq(namespace), eq(table));
  }

  @Test
  public void getVirtualTableInfo_SQLExceptionThrown_ShouldThrowExecutionException()
      throws Exception {
    // Arrange
    String namespace = "ns";
    String table = "vtable";

    when(dataSource.getConnection()).thenReturn(connection);

    SQLException sqlException = new SQLException("SQL error occurred");

    when(virtualTableMetadataService.getVirtualTableInfo(connection, namespace, table))
        .thenThrow(sqlException);

    JdbcAdmin admin = createJdbcAdmin();

    // Act Assert
    assertThatThrownBy(() -> admin.getVirtualTableInfo(namespace, table))
        .isInstanceOf(ExecutionException.class)
        .hasCause(sqlException);
  }

  @ParameterizedTest
  @EnumSource(RdbEngine.class)
  void getStorageInfo_WithRepeatableReadIsolationLevel_ShouldReturnCorrectInfo(RdbEngine rdbEngine)
      throws Exception {
    // Arrange
    int isolationLevel = Connection.TRANSACTION_REPEATABLE_READ;
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.getTransactionIsolation()).thenReturn(isolationLevel);

    // Act
    StorageInfo storageInfo = admin.getStorageInfo("namespace");

    // Assert
    assertThat(storageInfo.getStorageName()).isEqualTo("jdbc");
    assertThat(storageInfo.getMutationAtomicityUnit())
        .isEqualTo(StorageInfo.MutationAtomicityUnit.STORAGE);
    assertThat(storageInfo.getMaxAtomicMutationsCount()).isEqualTo(Integer.MAX_VALUE);

    // Check consistent virtual table read guarantee based on RDB engine
    RdbEngineStrategy strategy = getRdbEngineStrategy(rdbEngine);
    boolean expectedConsistentVirtualTableReadGuaranteed =
        isolationLevel >= strategy.getMinimumIsolationLevelForConsistentVirtualTableRead();
    assertThat(storageInfo.isConsistentVirtualTableReadGuaranteed())
        .isEqualTo(expectedConsistentVirtualTableReadGuaranteed);
  }

  @ParameterizedTest
  @EnumSource(RdbEngine.class)
  void getStorageInfo_WithReadCommittedIsolationLevel_ShouldReturnCorrectInfo(RdbEngine rdbEngine)
      throws Exception {
    // Arrange
    int isolationLevel = Connection.TRANSACTION_READ_COMMITTED;
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.getTransactionIsolation()).thenReturn(isolationLevel);

    // Act
    StorageInfo storageInfo = admin.getStorageInfo("namespace");

    // Assert
    assertThat(storageInfo.getStorageName()).isEqualTo("jdbc");
    assertThat(storageInfo.getMutationAtomicityUnit())
        .isEqualTo(StorageInfo.MutationAtomicityUnit.STORAGE);
    assertThat(storageInfo.getMaxAtomicMutationsCount()).isEqualTo(Integer.MAX_VALUE);

    // Check consistent virtual table read guarantee based on RDB engine
    RdbEngineStrategy strategy = getRdbEngineStrategy(rdbEngine);
    boolean expectedConsistentVirtualTableReadGuaranteed =
        isolationLevel >= strategy.getMinimumIsolationLevelForConsistentVirtualTableRead();
    assertThat(storageInfo.isConsistentVirtualTableReadGuaranteed())
        .isEqualTo(expectedConsistentVirtualTableReadGuaranteed);
  }

  @ParameterizedTest
  @EnumSource(RdbEngine.class)
  void getStorageInfo_WithSerializableIsolationLevel_ShouldReturnCorrectInfo(RdbEngine rdbEngine)
      throws Exception {
    // Arrange
    int isolationLevel = Connection.TRANSACTION_SERIALIZABLE;
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.getTransactionIsolation()).thenReturn(isolationLevel);

    // Act
    StorageInfo storageInfo = admin.getStorageInfo("namespace");

    // Assert
    assertThat(storageInfo.getStorageName()).isEqualTo("jdbc");
    assertThat(storageInfo.getMutationAtomicityUnit())
        .isEqualTo(StorageInfo.MutationAtomicityUnit.STORAGE);
    assertThat(storageInfo.getMaxAtomicMutationsCount()).isEqualTo(Integer.MAX_VALUE);

    // Check consistent virtual table read guarantee based on RDB engine
    RdbEngineStrategy strategy = getRdbEngineStrategy(rdbEngine);
    boolean expectedConsistentVirtualTableReadGuaranteed =
        isolationLevel >= strategy.getMinimumIsolationLevelForConsistentVirtualTableRead();
    assertThat(storageInfo.isConsistentVirtualTableReadGuaranteed())
        .isEqualTo(expectedConsistentVirtualTableReadGuaranteed);
  }

  @ParameterizedTest
  @EnumSource(RdbEngine.class)
  void getStorageInfo_SQLExceptionThrown_ShouldThrowExecutionException(RdbEngine rdbEngine)
      throws Exception {
    // Arrange
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.getTransactionIsolation()).thenThrow(new SQLException("Connection error"));

    // Act Assert
    assertThatThrownBy(() -> admin.getStorageInfo("namespace"))
        .isInstanceOf(ExecutionException.class)
        .hasMessageContaining("Getting the transaction isolation level failed")
        .hasCauseInstanceOf(SQLException.class);
  }

  // Utility class used to mock ResultSet for a "select * from" query on the metadata table
  static class SelectAllFromMetadataTableResultSetMocker
      implements org.mockito.stubbing.Answer<Object> {

    final List<SelectAllFromMetadataTableResultSetMocker.Row> rows;
    int row = -1;

    public SelectAllFromMetadataTableResultSetMocker(
        List<SelectAllFromMetadataTableResultSetMocker.Row> rows) {
      this.rows = rows;
    }

    @Override
    public Object answer(InvocationOnMock invocation) throws Throwable {
      row++;
      if (row >= rows.size()) {
        return false;
      }
      SelectAllFromMetadataTableResultSetMocker.Row currentRow = rows.get(row);
      ResultSet mock = (ResultSet) invocation.getMock();
      when(mock.getString(TableMetadataService.COL_COLUMN_NAME)).thenReturn(currentRow.columnName);
      when(mock.getString(TableMetadataService.COL_DATA_TYPE)).thenReturn(currentRow.dataType);
      when(mock.getString(TableMetadataService.COL_KEY_TYPE)).thenReturn(currentRow.keyType);
      when(mock.getString(TableMetadataService.COL_CLUSTERING_ORDER))
          .thenReturn(currentRow.clusteringOrder);
      when(mock.getBoolean(TableMetadataService.COL_INDEXED)).thenReturn(currentRow.indexed);
      return true;
    }

    static class Row {

      final String columnName;
      final String dataType;
      final String keyType;
      final String clusteringOrder;
      final boolean indexed;

      public Row(
          String columnName,
          String dataType,
          String keyType,
          String clusteringOrder,
          boolean indexed) {
        this.columnName = columnName;
        this.dataType = dataType;
        this.keyType = keyType;
        this.clusteringOrder = clusteringOrder;
        this.indexed = indexed;
      }
    }
  }

  // Utility class used to mock ResultSet for a "select full_table_name from" query on the metadata
  // table
  static class SelectFullTableNameFromMetadataTableResultSetMocker
      implements org.mockito.stubbing.Answer<Object> {

    final List<SelectFullTableNameFromMetadataTableResultSetMocker.Row> rows;
    int row = -1;

    public SelectFullTableNameFromMetadataTableResultSetMocker(
        List<SelectFullTableNameFromMetadataTableResultSetMocker.Row> rows) {
      this.rows = rows;
    }

    @Override
    public Object answer(InvocationOnMock invocation) throws Throwable {
      row++;
      if (row >= rows.size()) {
        return false;
      }
      SelectFullTableNameFromMetadataTableResultSetMocker.Row currentRow = rows.get(row);
      ResultSet mock = (ResultSet) invocation.getMock();
      when(mock.getString(TableMetadataService.COL_FULL_TABLE_NAME))
          .thenReturn(currentRow.fullTableName);
      return true;
    }

    static class Row {

      final String fullTableName;

      public Row(String fullTableName) {
        this.fullTableName = fullTableName;
      }
    }
  }

  // Utility class used to mock ResultSet for a "select namespace_name from" query on the namespace
  // table
  static class SelectNamespaceNameFromNamespaceTableResultSetMocker
      implements org.mockito.stubbing.Answer<Object> {

    final List<SelectNamespaceNameFromNamespaceTableResultSetMocker.Row> rows;
    int row = -1;

    public SelectNamespaceNameFromNamespaceTableResultSetMocker(
        List<SelectNamespaceNameFromNamespaceTableResultSetMocker.Row> rows) {
      this.rows = rows;
    }

    @Override
    public Object answer(InvocationOnMock invocation) throws Throwable {
      row++;
      if (row >= rows.size()) {
        return false;
      }
      SelectNamespaceNameFromNamespaceTableResultSetMocker.Row currentRow = rows.get(row);
      ResultSet mock = (ResultSet) invocation.getMock();
      when(mock.getString(NamespaceMetadataService.COL_NAMESPACE_NAME))
          .thenReturn(currentRow.namespaceName);
      return true;
    }

    static class Row {

      final String namespaceName;

      public Row(String namespaceName) {
        this.namespaceName = namespaceName;
      }
    }
  }

  private static final String ORACLE_MAX_STRING_SIZE_MESSAGE =
      CoreError.JDBC_ORACLE_EXTENDED_MAX_STRING_SIZE_REQUIRED.buildMessage();

  private void mockOracleRejectingCreateTableWithOra43929(boolean tableExists) throws SQLException {
    Statement statement = mock(Statement.class);
    when(statement.execute(startsWith("CREATE TABLE")))
        .thenThrow(new SQLException("ORA-43929", "99999", 43929));
    when(connection.createStatement()).thenReturn(statement);
    ResultSet existsResultSet = mock(ResultSet.class);
    when(existsResultSet.next()).thenReturn(tableExists);
    PreparedStatement existsStatement = mock(PreparedStatement.class);
    when(existsStatement.executeQuery()).thenReturn(existsResultSet);
    when(connection.prepareStatement(anyString())).thenReturn(existsStatement);
    when(dataSource.getConnection()).thenReturn(connection);
  }

  private TableMetadata oracleCollationTestMetadata() {
    return TableMetadata.newBuilder()
        .addPartitionKey("c1")
        .addColumn("c1", DataType.TEXT)
        .addColumn("c2", DataType.INT)
        .build();
  }

  @Test
  public void createTable_OracleRejectsCollationWithOra43929_ShouldThrowWithMaxStringSizeMessage()
      throws SQLException {
    // Arrange
    mockOracleRejectingCreateTableWithOra43929(true);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.ORACLE);

    // Act
    Throwable thrown =
        catchThrowable(
            () ->
                admin.createTable(
                    "my_ns", "foo_table", oracleCollationTestMetadata(), Collections.emptyMap()));

    // Assert
    assertThat(thrown).isInstanceOf(ExecutionException.class);
    assertThat(thrown.getCause())
        .isInstanceOfSatisfying(
            SQLException.class,
            cause -> {
              assertThat(cause.getMessage()).isEqualTo(ORACLE_MAX_STRING_SIZE_MESSAGE);
              assertThat(cause.getErrorCode()).isEqualTo(43929);
            });
  }

  @Test
  public void repairTable_OracleRejectsCollationWithOra43929AndTableExists_ShouldNotThrow()
      throws SQLException {
    // Arrange
    mockOracleRejectingCreateTableWithOra43929(true);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.ORACLE);

    // Act
    Throwable thrown =
        catchThrowable(
            () ->
                admin.repairTable(
                    "my_ns", "foo_table", oracleCollationTestMetadata(), Collections.emptyMap()));

    // Assert
    assertThat(thrown).isNull();
  }

  @Test
  public void
      repairTable_OracleRejectsCollationWithOra43929AndTableMissing_ShouldThrowWithMaxStringSizeMessage()
          throws SQLException {
    // Arrange
    mockOracleRejectingCreateTableWithOra43929(false);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.ORACLE);

    // Act
    Throwable thrown =
        catchThrowable(
            () ->
                admin.repairTable(
                    "my_ns", "foo_table", oracleCollationTestMetadata(), Collections.emptyMap()));

    // Assert
    assertThat(thrown).isInstanceOf(ExecutionException.class);
    assertThat(thrown.getCause())
        .isInstanceOfSatisfying(
            SQLException.class,
            cause -> assertThat(cause.getMessage()).isEqualTo(ORACLE_MAX_STRING_SIZE_MESSAGE));
  }

  @Test
  public void createMetadataTables_OracleRejectsCollationWithOra43929AndTablesExist_ShouldNotThrow()
      throws SQLException {
    // Arrange
    mockOracleRejectingCreateTableWithOra43929(true);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.ORACLE);

    // Act
    Throwable thrown =
        catchThrowable(
            () -> {
              admin.createTableMetadataTableIfNotExists(connection);
              admin.createNamespacesTableIfNotExists(connection);
            });

    // Assert
    assertThat(thrown).isNull();
  }

  @Test
  public void
      createMetadataTables_OracleRejectsCollationWithOra43929AndTableMissing_ShouldThrowWithMaxStringSizeMessage()
          throws SQLException {
    // Arrange
    mockOracleRejectingCreateTableWithOra43929(false);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.ORACLE);

    // Act
    Throwable metadataThrown =
        catchThrowable(() -> admin.createTableMetadataTableIfNotExists(connection));
    Throwable namespacesThrown =
        catchThrowable(() -> admin.createNamespacesTableIfNotExists(connection));

    // Assert
    assertThat(metadataThrown)
        .isInstanceOf(SQLException.class)
        .hasMessage(ORACLE_MAX_STRING_SIZE_MESSAGE);
    assertThat(namespacesThrown)
        .isInstanceOf(SQLException.class)
        .hasMessage(ORACLE_MAX_STRING_SIZE_MESSAGE);
  }

  @Test
  public void appendCollationClause_ShouldAppendNonEmptyClauseOnly() {
    // Arrange Act
    String withClause = JdbcAdmin.appendCollationClause("VARCHAR(10)", "COLLATE c");
    String withoutClause = JdbcAdmin.appendCollationClause("VARCHAR(10)", "");

    // Assert
    assertThat(withClause).isEqualTo("VARCHAR(10) COLLATE c");
    assertThat(withoutClause).isEqualTo("VARCHAR(10)");
  }

  @Test
  public void buildImportTextColumnWarnings_AllBinaryUtf8_ShouldReturnEmpty() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.TEXT).build();
    Map<String, TextColumnCollation> collations =
        ImmutableMap.of("pk", new TextColumnCollation("utf8mb4_0900_bin", "utf8mb4"));

    // Act
    List<String> actual =
        JdbcAdmin.buildImportTextColumnWarnings(
            "ns.tbl", metadata, collations, new RdbEngineMysql());

    // Assert
    assertThat(actual).isEmpty();
  }

  @Test
  public void
      buildImportTextColumnWarnings_PartialCharsetBinaryCollation_ShouldReturnBothWarnings() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("c").addColumn("c", DataType.TEXT).build();
    Map<String, TextColumnCollation> collations =
        ImmutableMap.of("c", new TextColumnCollation("latin1_bin", "latin1"));

    // Act
    List<String> actual =
        JdbcAdmin.buildImportTextColumnWarnings(
            "ns.tbl", metadata, collations, new RdbEngineMysql());

    // Assert
    assertThat(actual).hasSize(2);
    assertThat(actual.get(0)).contains("c (collation latin1_bin, character set latin1)");
    assertThat(actual.get(1)).contains("c (character set latin1)");
  }

  @Test
  public void buildImportTextColumnWarnings_MysqlPadSpaceBin_ShouldReturnCollationWarning() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.TEXT).build();
    Map<String, TextColumnCollation> collations =
        ImmutableMap.of("pk", new TextColumnCollation("utf8mb4_bin", "utf8mb4"));

    // Act
    List<String> actual =
        JdbcAdmin.buildImportTextColumnWarnings(
            "ns.tbl", metadata, collations, new RdbEngineMysql());

    // Assert
    assertThat(actual)
        .containsExactly(
            "The ns.tbl table has TEXT columns whose collation and character set do not order TEXT values by Unicode code point, so the database can order and compare their values differently from ScalarDB: pk (collation utf8mb4_bin, character set utf8mb4)");
  }

  @Test
  public void buildImportTextColumnWarnings_OracleNclob_ShouldReturnCollationWarning() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.TEXT).build();
    Map<String, TextColumnCollation> collations =
        ImmutableMap.of("pk", new TextColumnCollation("BINARY", "AL16UTF16"));

    // Act
    List<String> actual =
        JdbcAdmin.buildImportTextColumnWarnings(
            "ns.tbl", metadata, collations, new RdbEngineOracle());

    // Assert
    assertThat(actual)
        .containsExactly(
            "The ns.tbl table has TEXT columns whose collation and character set do not order TEXT values by Unicode code point, so the database can order and compare their values differently from ScalarDB: pk (collation BINARY, character set AL16UTF16)");
  }

  @Test
  public void
      buildImportTextColumnWarnings_PostgresqlDefaultOnIcuDatabase_ShouldNameResolvedLocale() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.TEXT).build();
    Map<String, TextColumnCollation> collations =
        ImmutableMap.of("pk", new TextColumnCollation("default", "UTF8", "icu:en-US"));

    // Act
    List<String> actual =
        JdbcAdmin.buildImportTextColumnWarnings(
            "ns.tbl", metadata, collations, new RdbEnginePostgresql());

    // Assert
    assertThat(actual)
        .containsExactly(
            "The ns.tbl table has TEXT columns whose collation and character set do not order TEXT values by Unicode code point, so the database can order and compare their values differently from ScalarDB: pk (collation default resolved to icu:en-US, character set UTF8)");
  }

  @Test
  public void
      buildImportTextColumnWarnings_OracleUsingNlsCompGermanSort_ShouldNameResolvedNlsSort() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.TEXT).build();
    Map<String, TextColumnCollation> collations =
        ImmutableMap.of("pk", new TextColumnCollation("USING_NLS_COMP", "AL32UTF8", "GERMAN"));

    // Act
    List<String> actual =
        JdbcAdmin.buildImportTextColumnWarnings(
            "ns.tbl", metadata, collations, new RdbEngineOracle());

    // Assert
    assertThat(actual)
        .containsExactly(
            "The ns.tbl table has TEXT columns whose collation and character set do not order TEXT values by Unicode code point, so the database can order and compare their values differently from ScalarDB: pk (collation USING_NLS_COMP resolved to GERMAN, character set AL32UTF8)");
  }

  @Test
  public void buildImportTextColumnWarnings_MysqlLatin1_ShouldReturnBothWarnings() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.TEXT).build();
    Map<String, TextColumnCollation> collations =
        ImmutableMap.of("pk", new TextColumnCollation("latin1_bin", "latin1"));

    // Act
    List<String> actual =
        JdbcAdmin.buildImportTextColumnWarnings(
            "ns.tbl", metadata, collations, new RdbEngineMysql());

    // Assert
    assertThat(actual)
        .containsExactly(
            "The ns.tbl table has TEXT columns whose collation and character set do not order TEXT values by Unicode code point, so the database can order and compare their values differently from ScalarDB: pk (collation latin1_bin, character set latin1)",
            "The ns.tbl table has TEXT columns whose character set cannot store every Unicode character, so the database rejects or replaces a value that holds a character outside it: pk (character set latin1)");
  }

  @Test
  public void buildImportTextColumnWarnings_SqlServerBin2OnCodePage_ShouldReturnBothWarnings() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.TEXT).build();
    Map<String, TextColumnCollation> collations =
        ImmutableMap.of("pk", new TextColumnCollation("Latin1_General_100_BIN2", "CP1252"));

    // Act
    List<String> actual =
        JdbcAdmin.buildImportTextColumnWarnings(
            "ns.tbl", metadata, collations, new RdbEngineSqlServer());

    // Assert
    assertThat(actual)
        .containsExactly(
            "The ns.tbl table has TEXT columns whose collation and character set do not order TEXT values by Unicode code point, so the database can order and compare their values differently from ScalarDB: pk (collation Latin1_General_100_BIN2, character set CP1252)",
            "The ns.tbl table has TEXT columns whose character set cannot store every Unicode character, so the database rejects or replaces a value that holds a character outside it: pk (character set CP1252)");
  }

  @Test
  public void buildImportTextColumnWarnings_MariaDbUtf16NopadBin_ShouldReturnEmpty() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.TEXT).build();
    Map<String, TextColumnCollation> collations =
        ImmutableMap.of("pk", new TextColumnCollation("utf16_nopad_bin", "utf16"));

    // Act
    List<String> actual =
        JdbcAdmin.buildImportTextColumnWarnings(
            "ns.tbl", metadata, collations, new RdbEngineMariaDB());

    // Assert
    assertThat(actual).isEmpty();
  }

  @Test
  public void buildImportTextColumnWarnings_NonTextColumnInMap_ShouldIgnoreIt() {
    // Arrange
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addColumn("pk", DataType.TEXT)
            .addColumn("blob_col", DataType.BLOB)
            .build();
    Map<String, TextColumnCollation> collations =
        ImmutableMap.of(
            "pk",
            new TextColumnCollation("utf8mb4_0900_bin", "utf8mb4"),
            "blob_col",
            new TextColumnCollation("latin1_swedish_ci", "latin1"));

    // Act
    List<String> actual =
        JdbcAdmin.buildImportTextColumnWarnings(
            "ns.tbl", metadata, collations, new RdbEngineMysql());

    // Assert
    assertThat(actual).isEmpty();
  }

  private static Stream<Exception> catalogReadFailures() {
    return Stream.of(new SQLException("catalog failure"), new RuntimeException("catalog failure"));
  }

  @ParameterizedTest
  @MethodSource("catalogReadFailures")
  public void importTable_CollationReadFails_ShouldStillImport(Exception failure)
      throws SQLException, ExecutionException {
    // Arrange
    PreparedStatement checkTableExistStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    ResultSet primaryKeyResults = mock(ResultSet.class);
    ResultSet columnResults = mock(ResultSet.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(checkTableExistStatement);
    when(connection.getMetaData()).thenReturn(metadata);
    when(checkTableExistStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);
    when(primaryKeyResults.next()).thenReturn(true).thenReturn(false);
    when(primaryKeyResults.getString(JDBC_COL_COLUMN_NAME)).thenReturn("pk");
    when(columnResults.next()).thenReturn(true).thenReturn(false);
    when(columnResults.getString(JDBC_COL_COLUMN_NAME)).thenReturn("pk");
    when(columnResults.getInt(JDBC_COL_DATA_TYPE)).thenReturn(Types.VARCHAR);
    when(columnResults.getString(JDBC_COL_TYPE_NAME)).thenReturn("VARCHAR");
    when(metadata.getPrimaryKeys(NAMESPACE, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
    when(metadata.getColumns(NAMESPACE, NAMESPACE, TABLE, "%")).thenReturn(columnResults);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    stubImportColumnAttributesQuery(rdbEngineStrategy, mock(ResultSet.class));
    doThrow(failure)
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), anyString(), anyString());
    JdbcAdmin adminSpy = spy(createJdbcAdminFor(rdbEngineStrategy));
    doNothing().when(adminSpy).createMetadataSchemaIfNotExists(any());
    doNothing().when(adminSpy).createNamespacesTableIfNotExists(any());
    doNothing().when(adminSpy).upsertIntoNamespacesTable(any(), anyString());
    doNothing()
        .when(adminSpy)
        .addTableMetadata(any(), anyString(), anyString(), any(), anyBoolean(), anyBoolean());

    // Act
    Throwable thrown =
        catchThrowable(
            () ->
                adminSpy.importTable(NAMESPACE, TABLE, Collections.emptyMap(), ImmutableMap.of()));

    // Assert
    assertThat(thrown).isNull();
    verify(adminSpy)
        .addTableMetadata(
            eq(connection),
            eq(NAMESPACE),
            eq(TABLE),
            any(TableMetadata.class),
            eq(true),
            eq(false));
  }

  private void importSingleTextColumnTable(RdbEngineStrategy rdbEngineStrategy)
      throws SQLException, ExecutionException {
    spyAdminForSingleTextColumnImport(rdbEngineStrategy)
        .importTable(NAMESPACE, TABLE, Collections.emptyMap(), ImmutableMap.of());
  }

  private JdbcAdmin spyAdminForSingleTextColumnImport(RdbEngineStrategy rdbEngineStrategy)
      throws SQLException, ExecutionException {
    PreparedStatement checkTableExistStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    ResultSet primaryKeyResults = mock(ResultSet.class);
    ResultSet columnResults = mock(ResultSet.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(checkTableExistStatement);
    when(connection.getMetaData()).thenReturn(metadata);
    when(checkTableExistStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);
    when(primaryKeyResults.next()).thenReturn(true).thenReturn(false);
    when(primaryKeyResults.getString(JDBC_COL_COLUMN_NAME)).thenReturn("pk");
    when(columnResults.next()).thenReturn(true).thenReturn(false);
    when(columnResults.getString(JDBC_COL_COLUMN_NAME)).thenReturn("pk");
    when(columnResults.getInt(JDBC_COL_DATA_TYPE)).thenReturn(Types.VARCHAR);
    when(columnResults.getString(JDBC_COL_TYPE_NAME)).thenReturn("varchar");
    when(metadata.getPrimaryKeys(any(), any(), eq(TABLE))).thenReturn(primaryKeyResults);
    when(metadata.getColumns(any(), any(), eq(TABLE), eq("%"))).thenReturn(columnResults);
    stubImportColumnAttributesQuery(rdbEngineStrategy, mock(ResultSet.class));
    doReturn(Collections.emptyMap())
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), anyString(), anyString());
    doReturn(Collections.emptyList()).when(rdbEngineStrategy).getDatabaseTextIssues(any());
    JdbcAdmin adminSpy = spy(createJdbcAdminFor(rdbEngineStrategy));
    doNothing().when(adminSpy).createMetadataSchemaIfNotExists(any());
    doNothing().when(adminSpy).createNamespacesTableIfNotExists(any());
    doNothing().when(adminSpy).upsertIntoNamespacesTable(any(), anyString());
    doNothing()
        .when(adminSpy)
        .addTableMetadata(any(), anyString(), anyString(), any(), anyBoolean(), anyBoolean());
    return adminSpy;
  }

  @Test
  public void importTable_ForSqlServer_ShouldCheckDatabaseEncoding()
      throws SQLException, ExecutionException {
    // Arrange
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineSqlServer());

    // Act
    importSingleTextColumnTable(rdbEngineStrategy);

    // Assert
    verify(rdbEngineStrategy).getDatabaseTextIssues(connection);
  }

  @Test
  public void importTable_ForMysql_ShouldNotCheckDatabaseEncoding()
      throws SQLException, ExecutionException {
    // Arrange
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());

    // Act
    importSingleTextColumnTable(rdbEngineStrategy);

    // Assert
    verify(rdbEngineStrategy, never()).getDatabaseTextIssues(any());
  }

  @Test
  public void importTable_ForOracleRejectingCollationClauses_ShouldFailBeforeRegisteringTable()
      throws SQLException, ExecutionException {
    // Arrange
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineOracle());
    doThrow(
            new SQLException(
                CoreError.JDBC_ORACLE_EXTENDED_MAX_STRING_SIZE_REQUIRED.buildMessage()))
        .when(rdbEngineStrategy)
        .throwIfCollationClausesRejected(any());
    JdbcAdmin adminSpy = spyAdminForSingleTextColumnImport(rdbEngineStrategy);

    // Act Assert
    assertThatThrownBy(
            () -> adminSpy.importTable(NAMESPACE, TABLE, Collections.emptyMap(), ImmutableMap.of()))
        .isInstanceOf(ExecutionException.class)
        .hasRootCauseMessage(
            CoreError.JDBC_ORACLE_EXTENDED_MAX_STRING_SIZE_REQUIRED.buildMessage());
    verify(adminSpy, never()).createMetadataSchemaIfNotExists(any());
    verify(adminSpy, never())
        .addTableMetadata(any(), anyString(), anyString(), any(), anyBoolean(), anyBoolean());
  }

  @Test
  public void
      importTable_ForOracleRejectingCollationClausesWithColumnCollationDisabled_ShouldRegisterTable()
          throws SQLException, ExecutionException {
    // Arrange
    when(config.isColumnCollationEnabled()).thenReturn(false);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineOracle());
    doThrow(
            new SQLException(
                CoreError.JDBC_ORACLE_EXTENDED_MAX_STRING_SIZE_REQUIRED.buildMessage()))
        .when(rdbEngineStrategy)
        .throwIfCollationClausesRejected(any());
    JdbcAdmin adminSpy = spyAdminForSingleTextColumnImport(rdbEngineStrategy);

    // Act
    adminSpy.importTable(NAMESPACE, TABLE, Collections.emptyMap(), ImmutableMap.of());

    // Assert
    verify(rdbEngineStrategy, never()).throwIfCollationClausesRejected(any());
    verify(adminSpy).addTableMetadata(any(), eq(NAMESPACE), eq(TABLE), any(), eq(true), eq(false));
  }

  private TableMetadata textTableMetadata() {
    return TableMetadata.newBuilder()
        .addPartitionKey("pk")
        .addColumn("pk", DataType.TEXT)
        .addColumn("c", DataType.INT)
        .build();
  }

  @Test
  public void createTable_TextColumnOnNonUnicodeDatabase_ShouldCallTextSettingsCheck()
      throws SQLException, ExecutionException {
    // Arrange
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    doReturn(
            ImmutableList.of(
                new DatabaseTextIssue("latin1", DatabaseTextIssue.Kind.PARTIAL_CHARACTER_SET)))
        .when(rdbEngineStrategy)
        .getDatabaseTextIssues(any());
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.createTable("ns", "tbl", textTableMetadata(), Collections.emptyMap());

    // Assert
    verify(rdbEngineStrategy).getDatabaseTextIssues(connection);
  }

  @Test
  public void buildDatabaseTextWarning_PartialCharacterSet_ShouldSayValuesAreRejectedOrReplaced() {
    // Arrange
    DatabaseTextIssue issue =
        new DatabaseTextIssue("LATIN1", DatabaseTextIssue.Kind.PARTIAL_CHARACTER_SET);

    // Act
    String actual = JdbcAdmin.buildDatabaseTextWarning(issue, "ns.tbl");

    // Assert
    assertThat(actual)
        .isEqualTo(
            "The database encoding is LATIN1, so TEXT columns of the ns.tbl table cannot store every Unicode character, the database rejects or replaces a value that holds a character outside it, and it can order the values it stores differently from ScalarDB");
  }

  @Test
  public void
      buildDatabaseTextWarning_EncodingByteOrder_ShouldSayValuesAreOrderedByEncodingBytes() {
    // Arrange
    DatabaseTextIssue issue =
        new DatabaseTextIssue("UTF-16le", DatabaseTextIssue.Kind.ENCODING_BYTE_ORDER);

    // Act
    String actual = JdbcAdmin.buildDatabaseTextWarning(issue, "ns.tbl");

    // Assert
    assertThat(actual)
        .isEqualTo(
            "The database encoding is UTF-16le, so the database orders the TEXT values of the ns.tbl table by the bytes of that encoding, not by Unicode code point like ScalarDB");
  }

  @Test
  public void buildDatabaseTextWarning_NonBinaryCollation_ShouldSayValuesCanBeOrderedDifferently() {
    // Arrange
    DatabaseTextIssue issue =
        new DatabaseTextIssue("UCA400_NO", DatabaseTextIssue.Kind.NON_BINARY_COLLATION);

    // Act
    String actual = JdbcAdmin.buildDatabaseTextWarning(issue, "ns.tbl");

    // Assert
    assertThat(actual)
        .isEqualTo(
            "The database collation is UCA400_NO, not binary, so the database can order and compare the TEXT values of the ns.tbl table differently from ScalarDB");
  }

  private void disableColumnCollation() {
    when(config.isColumnCollationEnabled()).thenReturn(false);
  }

  @Test
  public void createTable_BinaryCollationDisabledOnMysql_ShouldNotDeclareCollation()
      throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.MYSQL);
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addColumn("pk", DataType.TEXT)
            .addColumn("col", DataType.TEXT)
            .build();

    // Act
    admin.createTable("my_ns", "foo_table", metadata, Collections.emptyMap());

    // Assert
    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    verify(statement, atLeastOnce()).execute(sql.capture());
    assertThat(sql.getAllValues())
        .filteredOn(s -> s.startsWith("CREATE TABLE `my_ns`.`foo_table`"))
        .singleElement()
        .asString()
        .contains("`pk` VARCHAR(128)", "`col` LONGTEXT")
        .doesNotContain("COLLATE", "CHARACTER SET");
  }

  private static Stream<RdbEngine> enginesWithBinaryTextCollationClause() {
    return Arrays.stream(RdbEngine.values())
        .filter(
            e -> !RdbEngine.createRdbEngineStrategy(e).getBinaryTextCollationClause().isEmpty());
  }

  @ParameterizedTest
  @MethodSource("enginesWithBinaryTextCollationClause")
  public void createTable_BinaryCollationDisabled_ShouldNotDeclareCollation(RdbEngine rdbEngine)
      throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngine);

    // Act
    admin.createTable("my_ns", "foo_table", textTableMetadata(), Collections.emptyMap());

    // Assert
    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    verify(statement, atLeastOnce()).execute(sql.capture());
    assertThat(sql.getAllValues())
        .filteredOn(s -> s.startsWith("CREATE TABLE") && s.contains("foo_table"))
        .singleElement()
        .asString()
        .doesNotContain("COLLATE");
  }

  @Test
  public void
      createTable_BinaryCollationDisabledWithKeyCollationSource_ShouldCopyOnlyKeyCollations()
          throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    TableMetadata metadata =
        TableMetadata.newBuilder()
            .addPartitionKey("pk")
            .addColumn("pk", DataType.TEXT)
            .addColumn("col", DataType.TEXT)
            .build();
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    doReturn(
            ImmutableMap.of(
                "pk", new TextColumnCollation("utf8mb4_0900_ai_ci", "utf8mb4"),
                "col", new TextColumnCollation("utf8mb4_0900_ai_ci", "utf8mb4")))
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), eq("my_ns"), eq("source_table"));
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.createTable(
        "my_ns",
        "foo_table",
        metadata,
        ImmutableMap.of(JdbcAdmin.COLLATION_SOURCE_TABLE, "source_table"));

    // Assert
    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    verify(statement, atLeastOnce()).execute(sql.capture());
    assertThat(sql.getAllValues())
        .filteredOn(s -> s.startsWith("CREATE TABLE `my_ns`.`foo_table`"))
        .singleElement()
        .asString()
        .contains("`pk` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
        .contains("`col` LONGTEXT")
        .doesNotContain("`col` LONGTEXT CHARACTER SET");
  }

  private RdbEngineStrategy oracleWithKeyCollationSource(
      String sourceCollation, String schemaDefault) throws SQLException {
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineOracle());
    doReturn(Collections.emptyList()).when(rdbEngineStrategy).getDatabaseTextIssues(any());
    doReturn(ImmutableMap.of("pk", new TextColumnCollation(sourceCollation, "AL32UTF8")))
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), eq("my_ns"), eq("source_table"));
    doReturn(schemaDefault).when(rdbEngineStrategy).getSchemaDefaultCollation(any(), eq("my_ns"));
    return rdbEngineStrategy;
  }

  private String createOracleTableWithKeyCollationSource(RdbEngineStrategy rdbEngineStrategy)
      throws SQLException, ExecutionException {
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.TEXT).build();
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    admin.createTable(
        "my_ns",
        "foo_table",
        metadata,
        ImmutableMap.of(JdbcAdmin.COLLATION_SOURCE_TABLE, "source_table"));

    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    verify(statement, atLeastOnce()).execute(sql.capture());
    return sql.getAllValues().stream()
        .filter(s -> s.startsWith("CREATE TABLE \"my_ns\".\"foo_table\""))
        .findFirst()
        .orElseThrow(AssertionError::new);
  }

  @Test
  public void
      createTable_BinaryCollationDisabledOnOracleKeyMatchingSchemaDefault_ShouldOmitCollate()
          throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    RdbEngineStrategy rdbEngineStrategy =
        oracleWithKeyCollationSource("USING_NLS_COMP", "USING_NLS_COMP");

    // Act
    String createTable = createOracleTableWithKeyCollationSource(rdbEngineStrategy);

    // Assert
    assertThat(createTable).contains("\"pk\" VARCHAR2(128)").doesNotContain("COLLATE");
    verify(rdbEngineStrategy, times(1)).getSchemaDefaultCollation(any(), eq("my_ns"));
  }

  @Test
  public void
      createTable_BinaryCollationDisabledOnOracleKeyDifferingFromSchemaDefault_ShouldCopyCollate()
          throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    RdbEngineStrategy rdbEngineStrategy =
        oracleWithKeyCollationSource("BINARY_CI", "USING_NLS_COMP");

    // Act
    String createTable = createOracleTableWithKeyCollationSource(rdbEngineStrategy);

    // Assert
    assertThat(createTable).contains("\"pk\" VARCHAR2(128) COLLATE BINARY_CI");
    verify(rdbEngineStrategy, times(1)).getSchemaDefaultCollation(any(), eq("my_ns"));
  }

  @Test
  public void
      createTable_BinaryCollationDisabledOnOracleUsingNlsCompKeyWithOtherDefault_ShouldCopyCollate()
          throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    RdbEngineStrategy rdbEngineStrategy =
        oracleWithKeyCollationSource("USING_NLS_COMP", "BINARY_CI");

    // Act
    String createTable = createOracleTableWithKeyCollationSource(rdbEngineStrategy);

    // Assert
    assertThat(createTable).contains("\"pk\" VARCHAR2(128) COLLATE USING_NLS_COMP");
    verify(rdbEngineStrategy, times(1)).getSchemaDefaultCollation(any(), eq("my_ns"));
  }

  @Test
  public void createTable_BinaryCollationEnabledOnOracleWithKeySource_ShouldNotReadSchemaDefault()
      throws SQLException, ExecutionException {
    // Arrange
    RdbEngineStrategy rdbEngineStrategy =
        oracleWithKeyCollationSource("USING_NLS_COMP", "USING_NLS_COMP");

    // Act
    String createTable = createOracleTableWithKeyCollationSource(rdbEngineStrategy);

    // Assert
    assertThat(createTable).contains("\"pk\" VARCHAR2(128) COLLATE USING_NLS_COMP");
    verify(rdbEngineStrategy, never()).getSchemaDefaultCollation(any(), anyString());
  }

  @Test
  public void createTable_BinaryCollationDisabledOnMysqlWithKeySource_ShouldCopySourceKeyCollation()
      throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.TEXT).build();
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    doReturn(ImmutableMap.of("pk", new TextColumnCollation("utf8mb4_0900_ai_ci", "utf8mb4")))
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), eq("my_ns"), eq("source_table"));
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.createTable(
        "my_ns",
        "foo_table",
        metadata,
        ImmutableMap.of(JdbcAdmin.COLLATION_SOURCE_TABLE, "source_table"));

    // Assert
    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    verify(statement, atLeastOnce()).execute(sql.capture());
    assertThat(sql.getAllValues())
        .filteredOn(s -> s.startsWith("CREATE TABLE `my_ns`.`foo_table`"))
        .singleElement()
        .asString()
        .contains("`pk` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
  }

  @Test
  public void createTable_BinaryCollationDisabled_ShouldNotCallTextSettingsCheck()
      throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.createTable("ns", "tbl", textTableMetadata(), Collections.emptyMap());

    // Assert
    verify(rdbEngineStrategy, never()).getDatabaseTextIssues(any());
  }

  @Test
  public void importTable_BinaryCollationDisabled_ShouldNotReadTextColumnCollations()
      throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    PreparedStatement checkTableExistStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    ResultSet primaryKeyResults = mock(ResultSet.class);
    ResultSet columnResults = mock(ResultSet.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(checkTableExistStatement);
    when(connection.getMetaData()).thenReturn(metadata);
    when(checkTableExistStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);
    when(primaryKeyResults.next()).thenReturn(true).thenReturn(false);
    when(primaryKeyResults.getString(JDBC_COL_COLUMN_NAME)).thenReturn("pk");
    when(columnResults.next()).thenReturn(true).thenReturn(false);
    when(columnResults.getString(JDBC_COL_COLUMN_NAME)).thenReturn("pk");
    when(columnResults.getInt(JDBC_COL_DATA_TYPE)).thenReturn(Types.VARCHAR);
    when(columnResults.getString(JDBC_COL_TYPE_NAME)).thenReturn("VARCHAR");
    when(metadata.getPrimaryKeys(NAMESPACE, NAMESPACE, TABLE)).thenReturn(primaryKeyResults);
    when(metadata.getColumns(NAMESPACE, NAMESPACE, TABLE, "%")).thenReturn(columnResults);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    stubImportColumnAttributesQuery(rdbEngineStrategy, mock(ResultSet.class));
    doReturn(Collections.emptyMap())
        .when(rdbEngineStrategy)
        .getTextColumnCollations(any(), anyString(), anyString());
    JdbcAdmin adminSpy = spy(createJdbcAdminFor(rdbEngineStrategy));
    doNothing().when(adminSpy).createMetadataSchemaIfNotExists(any());
    doNothing().when(adminSpy).createNamespacesTableIfNotExists(any());
    doNothing().when(adminSpy).upsertIntoNamespacesTable(any(), anyString());
    doNothing()
        .when(adminSpy)
        .addTableMetadata(any(), anyString(), anyString(), any(), anyBoolean(), anyBoolean());

    // Act
    adminSpy.importTable(NAMESPACE, TABLE, Collections.emptyMap(), ImmutableMap.of());

    // Assert
    verify(rdbEngineStrategy, never()).getTextColumnCollations(any(), anyString(), anyString());
  }

  @Test
  public void addNewColumnToTable_BinaryCollationDisabledAndTextColumn_ShouldUseBareType()
      throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.INT.toString(), "PARTITION", null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.addNewColumnToTable("ns", "table", "c2", DataType.TEXT);

    // Assert
    verify(statement).execute("ALTER TABLE `ns`.`table` ADD `c2` LONGTEXT");
    verify(rdbEngineStrategy, never()).getDatabaseTextIssues(any());
  }

  @Test
  public void alterColumnType_BinaryCollationDisabledAndIntToText_ShouldUseBareType()
      throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);

    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.TEXT.toString(), "PARTITION", null, false),
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c2", DataType.INT.toString(), null, null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    Statement statement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(statement);
    when(dataSource.getConnection()).thenReturn(connection);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.POSTGRESQL);

    // Act
    admin.alterColumnType("ns", "table", "c2", DataType.TEXT);

    // Assert
    verify(statement).execute("ALTER TABLE \"ns\".\"table\" ALTER COLUMN \"c2\" TYPE TEXT");
  }

  @Test
  public void createIndex_BinaryCollationDisabledOnMysql_ShouldKeepCatalogCollation()
      throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    Statement statement = arrangeMysqlTextColumnWithCatalogCollation(true);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.MYSQL);

    // Act
    admin.createIndex("my_ns", "foo_table", "c1", Collections.emptyMap());

    // Assert
    verify(statement)
        .execute(
            "ALTER TABLE `my_ns`.`foo_table` MODIFY `c1` VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
  }

  @Test
  public void createIndex_BinaryCollationDisabledAndColumnMissingFromCatalog_ShouldUseBareType()
      throws SQLException, ExecutionException {
    // Arrange
    disableColumnCollation();
    Statement statement = arrangeMysqlTextColumnWithCatalogCollation(false);
    JdbcAdmin admin = createJdbcAdminFor(RdbEngine.MYSQL);

    // Act
    admin.createIndex("my_ns", "foo_table", "c1", Collections.emptyMap());

    // Assert
    verify(statement).execute("ALTER TABLE `my_ns`.`foo_table` MODIFY `c1` VARCHAR(128)");
  }

  @Test
  public void createTable_NoTextColumn_ShouldNotCallTextSettingsCheck()
      throws SQLException, ExecutionException {
    // Arrange
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);
    TableMetadata metadata =
        TableMetadata.newBuilder().addPartitionKey("pk").addColumn("pk", DataType.INT).build();

    // Act
    admin.createTable("ns", "tbl", metadata, Collections.emptyMap());

    // Assert
    verify(rdbEngineStrategy, never()).getDatabaseTextIssues(any());
  }

  @ParameterizedTest
  @MethodSource("catalogReadFailures")
  public void createTable_TextSettingsCheckThrows_ShouldStillCreateTable(Exception failure)
      throws SQLException, ExecutionException {
    // Arrange
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    doThrow(failure).when(rdbEngineStrategy).getDatabaseTextIssues(any());
    JdbcAdmin adminSpy = spy(createJdbcAdminFor(rdbEngineStrategy));
    TableMetadata metadata = textTableMetadata();

    // Act
    Throwable thrown =
        catchThrowable(() -> adminSpy.createTable("ns", "tbl", metadata, Collections.emptyMap()));

    // Assert
    assertThat(thrown).isNull();
    verify(adminSpy)
        .createTableInternal(connection, "ns", "tbl", metadata, false, Collections.emptyMap());
    verify(adminSpy).addTableMetadata(connection, "ns", "tbl", metadata, true, false);
  }

  private void prepareAddNewColumnToTable() throws SQLException {
    PreparedStatement checkPreparedStatement = mock(PreparedStatement.class);
    ResultSet checkResultSet = mock(ResultSet.class);
    when(checkPreparedStatement.executeQuery()).thenReturn(checkResultSet);
    when(checkResultSet.next()).thenReturn(true);
    PreparedStatement selectStatement = mock(PreparedStatement.class);
    ResultSet resultSet =
        mockResultSet(
            new SelectAllFromMetadataTableResultSetMocker.Row(
                "c1", DataType.INT.toString(), "PARTITION", null, false));
    when(selectStatement.executeQuery()).thenReturn(resultSet);
    when(connection.prepareStatement(any())).thenReturn(checkPreparedStatement, selectStatement);
    when(connection.createStatement()).thenReturn(mock(Statement.class));
    when(dataSource.getConnection()).thenReturn(connection);
  }

  @Test
  public void addNewColumnToTable_TextColumn_ShouldCallTextSettingsCheck()
      throws SQLException, ExecutionException {
    // Arrange
    prepareAddNewColumnToTable();
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    doReturn(
            ImmutableList.of(
                new DatabaseTextIssue("latin1", DatabaseTextIssue.Kind.PARTIAL_CHARACTER_SET)))
        .when(rdbEngineStrategy)
        .getDatabaseTextIssues(any());
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.addNewColumnToTable("ns", "tbl", "c2", DataType.TEXT);

    // Assert
    verify(rdbEngineStrategy).getDatabaseTextIssues(connection);
  }

  @Test
  public void addNewColumnToTable_TwoTextColumnsOnSameTable_ShouldCheckDatabaseSettingsOnce()
      throws SQLException, ExecutionException {
    // Arrange
    prepareAddNewColumnToTable();
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    doReturn(Collections.emptyList()).when(rdbEngineStrategy).getDatabaseTextIssues(any());
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);
    admin.addNewColumnToTable("ns", "tbl", "c2", DataType.TEXT);
    prepareAddNewColumnToTable();

    // Act
    admin.addNewColumnToTable("ns", "tbl", "c3", DataType.TEXT);

    // Assert
    verify(rdbEngineStrategy, times(1)).getDatabaseTextIssues(any());
  }

  @Test
  public void addNewColumnToTable_IntColumn_ShouldNotCallTextSettingsCheck()
      throws SQLException, ExecutionException {
    // Arrange
    prepareAddNewColumnToTable();
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    JdbcAdmin admin = createJdbcAdminFor(rdbEngineStrategy);

    // Act
    admin.addNewColumnToTable("ns", "tbl", "c2", DataType.INT);

    // Assert
    verify(rdbEngineStrategy, never()).getDatabaseTextIssues(any());
  }

  @Test
  public void addNewColumnToTable_TextSettingsCheckThrows_ShouldStillAddColumn()
      throws SQLException, ExecutionException {
    // Arrange
    prepareAddNewColumnToTable();
    RdbEngineStrategy rdbEngineStrategy = spy(new RdbEngineMysql());
    doThrow(new SQLException("catalog failure"))
        .when(rdbEngineStrategy)
        .getDatabaseTextIssues(any());
    JdbcAdmin adminSpy = spy(createJdbcAdminFor(rdbEngineStrategy));

    // Act
    Throwable thrown =
        catchThrowable(() -> adminSpy.addNewColumnToTable("ns", "tbl", "c2", DataType.TEXT));

    // Assert
    assertThat(thrown).isNull();
    verify(adminSpy)
        .addTableMetadata(
            eq(connection), eq("ns"), eq("tbl"), any(TableMetadata.class), eq(false), eq(true));
  }
}

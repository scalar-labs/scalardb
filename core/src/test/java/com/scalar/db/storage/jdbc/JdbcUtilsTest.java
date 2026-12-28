package com.scalar.db.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.google.common.collect.ImmutableMap;
import com.scalar.db.config.DatabaseConfig;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

public class JdbcUtilsTest {

  @Mock private RdbEngineStrategy rdbEngine;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
    // setConnectionCredentials is a default interface method that copies username/password from
    // JdbcConfig to HikariConfig. Mocks no-op default methods, so call the real implementation.
    doCallRealMethod().when(rdbEngine).setConnectionCredentials(any(), any());
  }

  @Test
  public void initDataSource_NonTransactional_ShouldConfigureHikariConfigProperly() {
    // Arrange
    Properties properties = new Properties();
    properties.setProperty(DatabaseConfig.CONTACT_POINTS, "jdbc:mysql://localhost:3306/");
    properties.setProperty(DatabaseConfig.USERNAME, "root");
    properties.setProperty(DatabaseConfig.PASSWORD, "mysql");
    properties.setProperty(DatabaseConfig.STORAGE, "jdbc");
    properties.setProperty(JdbcConfig.ISOLATION_LEVEL, "SERIALIZABLE");
    properties.setProperty(JdbcConfig.CONNECTION_POOL_MIN_IDLE, "10");
    properties.setProperty(JdbcConfig.CONNECTION_POOL_MAX_TOTAL, "30");
    properties.setProperty(JdbcConfig.CONNECTION_POOL_CONNECTION_TIMEOUT_MILLIS, "15000");
    properties.setProperty(JdbcConfig.CONNECTION_POOL_IDLE_TIMEOUT_MILLIS, "300000");
    properties.setProperty(JdbcConfig.CONNECTION_POOL_MAX_LIFETIME_MILLIS, "900000");
    properties.setProperty(JdbcConfig.CONNECTION_POOL_KEEPALIVE_TIME_MILLIS, "60000");

    JdbcConfig config = new JdbcConfig(new DatabaseConfig(properties));
    when(rdbEngine.getDriverClassName()).thenReturn("org.mariadb.jdbc.Driver");
    when(rdbEngine.getConnectionProperties(config)).thenReturn(Collections.emptyMap());
    when(rdbEngine.adjustJdbcUrl("jdbc:mysql://localhost:3306/"))
        .thenReturn("jdbc:mysql://localhost:3306/?permitMysqlScheme=true");

    AtomicReference<HikariConfig> capturedConfig = new AtomicReference<>();

    try (MockedStatic<JdbcUtils> jdbcUtils =
        Mockito.mockStatic(
            JdbcUtils.class, withSettings().defaultAnswer(Answers.CALLS_REAL_METHODS))) {
      jdbcUtils
          .when(() -> JdbcUtils.createDataSource(Mockito.any(HikariConfig.class)))
          .thenAnswer(
              invocation -> {
                capturedConfig.set(invocation.getArgument(0));
                return Mockito.mock(HikariDataSource.class);
              });

      // Act
      JdbcUtils.initDataSource(config, rdbEngine);
    }

    // Assert
    HikariConfig hikariConfig = capturedConfig.get();
    assertThat(hikariConfig).isNotNull();
    assertThat(hikariConfig.getDriverClassName()).isEqualTo("org.mariadb.jdbc.Driver");
    assertThat(hikariConfig.getJdbcUrl())
        .isEqualTo("jdbc:mysql://localhost:3306/?permitMysqlScheme=true");
    assertThat(hikariConfig.getUsername()).isEqualTo("root");
    assertThat(hikariConfig.getPassword()).isEqualTo("mysql");

    // Non-transactional mode does not set autoCommit to false, so it defaults to true
    assertThat(hikariConfig.isAutoCommit()).isTrue();
    assertThat(hikariConfig.getTransactionIsolation()).isEqualTo("TRANSACTION_SERIALIZABLE");
    assertThat(hikariConfig.isReadOnly()).isFalse();

    assertThat(hikariConfig.getMinimumIdle()).isEqualTo(10);
    assertThat(hikariConfig.getMaximumPoolSize()).isEqualTo(30);
    assertThat(hikariConfig.getConnectionTimeout()).isEqualTo(15000);
    assertThat(hikariConfig.getIdleTimeout()).isEqualTo(300000);
    assertThat(hikariConfig.getMaxLifetime()).isEqualTo(900000);
    assertThat(hikariConfig.getKeepaliveTime()).isEqualTo(60000);
  }

  @Test
  public void initDataSource_Transactional_ShouldConfigureHikariConfigProperly() {
    // Arrange
    Properties properties = new Properties();
    properties.setProperty(DatabaseConfig.CONTACT_POINTS, "jdbc:postgresql://localhost:5432/");
    properties.setProperty(DatabaseConfig.USERNAME, "user");
    properties.setProperty(DatabaseConfig.PASSWORD, "postgres");
    properties.setProperty(DatabaseConfig.STORAGE, "jdbc");
    properties.setProperty(JdbcConfig.ISOLATION_LEVEL, "READ_COMMITTED");
    properties.setProperty(JdbcConfig.CONNECTION_POOL_MIN_IDLE, "30");
    properties.setProperty(JdbcConfig.CONNECTION_POOL_MAX_TOTAL, "50");

    JdbcConfig config = new JdbcConfig(new DatabaseConfig(properties));
    when(rdbEngine.getDriverClassName()).thenReturn("org.postgresql.Driver");
    when(rdbEngine.getConnectionProperties(config)).thenReturn(Collections.emptyMap());
    when(rdbEngine.adjustJdbcUrl("jdbc:postgresql://localhost:5432/"))
        .thenReturn("jdbc:postgresql://localhost:5432/");

    AtomicReference<HikariConfig> capturedConfig = new AtomicReference<>();

    try (MockedStatic<JdbcUtils> jdbcUtils =
        Mockito.mockStatic(
            JdbcUtils.class, withSettings().defaultAnswer(Answers.CALLS_REAL_METHODS))) {
      jdbcUtils
          .when(() -> JdbcUtils.createDataSource(Mockito.any(HikariConfig.class)))
          .thenAnswer(
              invocation -> {
                capturedConfig.set(invocation.getArgument(0));
                return Mockito.mock(HikariDataSource.class);
              });

      // Act
      JdbcUtils.initDataSource(config, rdbEngine, true);
    }

    // Assert
    HikariConfig hikariConfig = capturedConfig.get();
    assertThat(hikariConfig).isNotNull();
    assertThat(hikariConfig.getDriverClassName()).isEqualTo("org.postgresql.Driver");
    assertThat(hikariConfig.getJdbcUrl()).isEqualTo("jdbc:postgresql://localhost:5432/");
    assertThat(hikariConfig.getUsername()).isEqualTo("user");
    assertThat(hikariConfig.getPassword()).isEqualTo("postgres");

    // Transactional mode sets autoCommit to false
    assertThat(hikariConfig.isAutoCommit()).isFalse();
    assertThat(hikariConfig.getTransactionIsolation()).isEqualTo("TRANSACTION_READ_COMMITTED");
    assertThat(hikariConfig.isReadOnly()).isFalse();

    assertThat(hikariConfig.getMinimumIdle()).isEqualTo(30);
    assertThat(hikariConfig.getMaximumPoolSize()).isEqualTo(50);
  }

  @Test
  public void initDataSource_WithRdbEngineConnectionProperties_ShouldAddDataSourceProperties() {
    // Arrange
    Properties properties = new Properties();
    properties.setProperty(
        DatabaseConfig.CONTACT_POINTS,
        "jdbc:sqlserver://localhost:5432;prop1=prop1Value;prop3=prop3Value");
    properties.setProperty(DatabaseConfig.USERNAME, "foo");
    properties.setProperty(DatabaseConfig.PASSWORD, "pass");
    properties.setProperty(DatabaseConfig.STORAGE, "jdbc");

    JdbcConfig config = new JdbcConfig(new DatabaseConfig(properties));
    when(rdbEngine.getDriverClassName()).thenReturn("com.microsoft.sqlserver.jdbc.SQLServerDriver");
    when(rdbEngine.getConnectionProperties(config))
        .thenReturn(ImmutableMap.of("prop1", "prop1Value", "prop2", "prop2Value"));
    when(rdbEngine.adjustJdbcUrl(
            "jdbc:sqlserver://localhost:5432;prop1=prop1Value;prop3=prop3Value"))
        .thenReturn("jdbc:sqlserver://localhost:5432;prop1=prop1Value;prop3=prop3Value");

    AtomicReference<HikariConfig> capturedConfig = new AtomicReference<>();

    try (MockedStatic<JdbcUtils> jdbcUtils =
        Mockito.mockStatic(
            JdbcUtils.class, withSettings().defaultAnswer(Answers.CALLS_REAL_METHODS))) {
      jdbcUtils
          .when(() -> JdbcUtils.createDataSource(Mockito.any(HikariConfig.class)))
          .thenAnswer(
              invocation -> {
                capturedConfig.set(invocation.getArgument(0));
                return Mockito.mock(HikariDataSource.class);
              });

      // Act
      JdbcUtils.initDataSource(config, rdbEngine);
    }

    // Assert
    HikariConfig hikariConfig = capturedConfig.get();
    assertThat(hikariConfig).isNotNull();
    assertThat(hikariConfig.getDataSourceProperties().getProperty("prop1")).isEqualTo("prop1Value");
    assertThat(hikariConfig.getDataSourceProperties().getProperty("prop2")).isEqualTo("prop2Value");
  }

  @Test
  public void initDataSource_NonTransactionalWithRdbEngineConnectionInitSql_ShouldSetIt() {
    // Arrange
    JdbcConfig config = createPostgresqlConfig();
    when(rdbEngine.getConnectionInitSql()).thenReturn("SET synchronize_seqscans = off");

    // Act
    HikariConfig hikariConfig =
        captureHikariConfig(() -> JdbcUtils.initDataSource(config, rdbEngine));

    // Assert
    assertThat(hikariConfig.getConnectionInitSql()).isEqualTo("SET synchronize_seqscans = off");
  }

  @Test
  public void initDataSource_TransactionalWithRdbEngineConnectionInitSql_ShouldNotSetIt() {
    // Arrange
    JdbcConfig config = createPostgresqlConfig();
    when(rdbEngine.getConnectionInitSql()).thenReturn("SET synchronize_seqscans = off");

    // Act
    HikariConfig hikariConfig =
        captureHikariConfig(() -> JdbcUtils.initDataSource(config, rdbEngine, true));

    // Assert
    assertThat(hikariConfig.getConnectionInitSql()).isNull();
  }

  @Test
  public void
      initDataSource_GivenConnectionInitSqlConfiguredInHikariConfigurationFile_ShouldRunItAfterRdbEngineOne()
          throws Exception {
    // Arrange
    Path configFile = Files.createTempFile("hikari", ".properties");
    try {
      Files.write(
          configFile, "connectionInitSql=SET search_path TO app".getBytes(StandardCharsets.UTF_8));
      System.setProperty("hikaricp.configurationFile", configFile.toString());

      JdbcConfig config = createPostgresqlConfig();
      when(rdbEngine.getConnectionInitSql()).thenReturn("SET synchronize_seqscans = off");

      // Act
      HikariConfig hikariConfig =
          captureHikariConfig(() -> JdbcUtils.initDataSource(config, rdbEngine));

      // Assert
      assertThat(hikariConfig.getConnectionInitSql())
          .isEqualTo("SET synchronize_seqscans = off; SET search_path TO app");
    } finally {
      System.clearProperty("hikaricp.configurationFile");
      Files.deleteIfExists(configFile);
    }
  }

  @Test
  public void initDataSourceForTableMetadata_ShouldConfigureHikariConfigProperly() {
    // Arrange
    Properties properties = new Properties();
    properties.setProperty(
        DatabaseConfig.CONTACT_POINTS, "jdbc:oracle:thin:@localhost:1521/XEPDB1");
    properties.setProperty(DatabaseConfig.USERNAME, "user");
    properties.setProperty(DatabaseConfig.PASSWORD, "oracle");
    properties.setProperty(DatabaseConfig.STORAGE, "jdbc");
    properties.setProperty(JdbcConfig.ISOLATION_LEVEL, "REPEATABLE_READ");
    properties.setProperty(JdbcConfig.TABLE_METADATA_CONNECTION_POOL_MIN_IDLE, "100");
    properties.setProperty(JdbcConfig.TABLE_METADATA_CONNECTION_POOL_MAX_TOTAL, "300");
    properties.setProperty(
        JdbcConfig.TABLE_METADATA_CONNECTION_POOL_CONNECTION_TIMEOUT_MILLIS, "20000");
    properties.setProperty(JdbcConfig.TABLE_METADATA_CONNECTION_POOL_IDLE_TIMEOUT_MILLIS, "400000");
    properties.setProperty(
        JdbcConfig.TABLE_METADATA_CONNECTION_POOL_MAX_LIFETIME_MILLIS, "1000000");
    properties.setProperty(
        JdbcConfig.TABLE_METADATA_CONNECTION_POOL_KEEPALIVE_TIME_MILLIS, "70000");

    JdbcConfig config = new JdbcConfig(new DatabaseConfig(properties));
    when(rdbEngine.getDriverClassName()).thenReturn("oracle.jdbc.driver.OracleDriver");
    when(rdbEngine.getConnectionProperties(config)).thenReturn(Collections.emptyMap());
    when(rdbEngine.adjustJdbcUrl("jdbc:oracle:thin:@localhost:1521/XEPDB1"))
        .thenReturn("jdbc:oracle:thin:@localhost:1521/XEPDB1");

    AtomicReference<HikariConfig> capturedConfig = new AtomicReference<>();

    try (MockedStatic<JdbcUtils> jdbcUtils =
        Mockito.mockStatic(
            JdbcUtils.class, withSettings().defaultAnswer(Answers.CALLS_REAL_METHODS))) {
      jdbcUtils
          .when(() -> JdbcUtils.createDataSource(Mockito.any(HikariConfig.class)))
          .thenAnswer(
              invocation -> {
                capturedConfig.set(invocation.getArgument(0));
                return Mockito.mock(HikariDataSource.class);
              });

      // Act
      JdbcUtils.initDataSourceForTableMetadata(config, rdbEngine);
    }

    // Assert
    HikariConfig hikariConfig = capturedConfig.get();
    assertThat(hikariConfig).isNotNull();
    assertThat(hikariConfig.getDriverClassName()).isEqualTo("oracle.jdbc.driver.OracleDriver");
    assertThat(hikariConfig.getJdbcUrl()).isEqualTo("jdbc:oracle:thin:@localhost:1521/XEPDB1");
    assertThat(hikariConfig.getUsername()).isEqualTo("user");
    assertThat(hikariConfig.getPassword()).isEqualTo("oracle");

    assertThat(hikariConfig.getTransactionIsolation()).isEqualTo("TRANSACTION_REPEATABLE_READ");
    assertThat(hikariConfig.isReadOnly()).isFalse();

    assertThat(hikariConfig.getMinimumIdle()).isEqualTo(100);
    assertThat(hikariConfig.getMaximumPoolSize()).isEqualTo(300);
    assertThat(hikariConfig.getConnectionTimeout()).isEqualTo(20000);
    assertThat(hikariConfig.getIdleTimeout()).isEqualTo(400000);
    assertThat(hikariConfig.getMaxLifetime()).isEqualTo(1000000);
    assertThat(hikariConfig.getKeepaliveTime()).isEqualTo(70000);
  }

  @Test
  public void initDataSourceForAdmin_ShouldConfigureHikariConfigProperly() {
    // Arrange
    Properties properties = new Properties();
    properties.setProperty(DatabaseConfig.CONTACT_POINTS, "jdbc:sqlserver://localhost:1433");
    properties.setProperty(DatabaseConfig.USERNAME, "user");
    properties.setProperty(DatabaseConfig.PASSWORD, "sqlserver");
    properties.setProperty(DatabaseConfig.STORAGE, "jdbc");
    properties.setProperty(JdbcConfig.ISOLATION_LEVEL, "READ_UNCOMMITTED");
    properties.setProperty(JdbcConfig.ADMIN_CONNECTION_POOL_MIN_IDLE, "100");
    properties.setProperty(JdbcConfig.ADMIN_CONNECTION_POOL_MAX_TOTAL, "300");
    properties.setProperty(JdbcConfig.ADMIN_CONNECTION_POOL_CONNECTION_TIMEOUT_MILLIS, "25000");
    properties.setProperty(JdbcConfig.ADMIN_CONNECTION_POOL_IDLE_TIMEOUT_MILLIS, "500000");
    properties.setProperty(JdbcConfig.ADMIN_CONNECTION_POOL_MAX_LIFETIME_MILLIS, "1100000");
    properties.setProperty(JdbcConfig.ADMIN_CONNECTION_POOL_KEEPALIVE_TIME_MILLIS, "80000");

    JdbcConfig config = new JdbcConfig(new DatabaseConfig(properties));
    when(rdbEngine.getDriverClassName()).thenReturn("com.microsoft.sqlserver.jdbc.SQLServerDriver");
    when(rdbEngine.getConnectionProperties(config)).thenReturn(Collections.emptyMap());
    when(rdbEngine.adjustJdbcUrl("jdbc:sqlserver://localhost:1433"))
        .thenReturn("jdbc:sqlserver://localhost:1433");

    AtomicReference<HikariConfig> capturedConfig = new AtomicReference<>();

    try (MockedStatic<JdbcUtils> jdbcUtils =
        Mockito.mockStatic(
            JdbcUtils.class, withSettings().defaultAnswer(Answers.CALLS_REAL_METHODS))) {
      jdbcUtils
          .when(() -> JdbcUtils.createDataSource(Mockito.any(HikariConfig.class)))
          .thenAnswer(
              invocation -> {
                capturedConfig.set(invocation.getArgument(0));
                return Mockito.mock(HikariDataSource.class);
              });

      // Act
      JdbcUtils.initDataSourceForAdmin(config, rdbEngine);
    }

    // Assert
    HikariConfig hikariConfig = capturedConfig.get();
    assertThat(hikariConfig).isNotNull();
    assertThat(hikariConfig.getDriverClassName())
        .isEqualTo("com.microsoft.sqlserver.jdbc.SQLServerDriver");
    assertThat(hikariConfig.getJdbcUrl()).isEqualTo("jdbc:sqlserver://localhost:1433");
    assertThat(hikariConfig.getUsername()).isEqualTo("user");
    assertThat(hikariConfig.getPassword()).isEqualTo("sqlserver");

    assertThat(hikariConfig.getTransactionIsolation()).isEqualTo("TRANSACTION_READ_UNCOMMITTED");
    assertThat(hikariConfig.isReadOnly()).isFalse();

    assertThat(hikariConfig.getMinimumIdle()).isEqualTo(100);
    assertThat(hikariConfig.getMaximumPoolSize()).isEqualTo(300);
    assertThat(hikariConfig.getConnectionTimeout()).isEqualTo(25000);
    assertThat(hikariConfig.getIdleTimeout()).isEqualTo(500000);
    assertThat(hikariConfig.getMaxLifetime()).isEqualTo(1100000);
    assertThat(hikariConfig.getKeepaliveTime()).isEqualTo(80000);
  }

  @Test
  public void shortenIndexNameIfNeeded_WithShortName_ShouldReturnOriginalName() {
    // Arrange
    String name = "index_ns_tbl_col";

    // Act
    String result = JdbcUtils.shortenIndexNameIfNeeded(name, "index_");

    // Assert
    assertThat(result).isEqualTo(name);
  }

  @Test
  public void shortenIndexNameIfNeeded_WithNameExactlyAtMaxLength_ShouldReturnOriginalName() {
    // Arrange
    String prefix = "index_";
    int paddingLength = JdbcUtils.MAX_INDEX_NAME_LENGTH - prefix.length();
    String padding = String.join("", Collections.nCopies(paddingLength, "c"));
    String name = prefix + padding;
    assertThat(name.length()).isEqualTo(JdbcUtils.MAX_INDEX_NAME_LENGTH); // sanity check

    // Act
    String result = JdbcUtils.shortenIndexNameIfNeeded(name, prefix);

    // Assert
    assertThat(result).isEqualTo(name);
  }

  @Test
  public void shortenIndexNameIfNeeded_WithNameExceedingMaxLength_ShouldReturnShortenedName() {
    // Arrange
    String name = "index_my_namespace_my_table_a_very_long_column_name_that_exceeds_the_limit";

    // Act
    String result = JdbcUtils.shortenIndexNameIfNeeded(name, "index_");

    // Assert
    assertThat(result).startsWith("index_");
    assertThat(result.length()).isLessThanOrEqualTo(JdbcUtils.MAX_INDEX_NAME_LENGTH);
  }

  @Test
  public void shortenIndexNameIfNeeded_WithNameExceedingMaxLength_ShouldPreservePrefix() {
    // Arrange
    String name = "index_clustering_order_my_long_namespace_my_long_table_name_exceeding_limit";

    // Act
    String result = JdbcUtils.shortenIndexNameIfNeeded(name, "index_clustering_order_");

    // Assert
    assertThat(result).startsWith("index_clustering_order_");
    assertThat(result.length()).isLessThanOrEqualTo(JdbcUtils.MAX_INDEX_NAME_LENGTH);
  }

  @Test
  public void shortenIndexNameIfNeeded_WithSameInput_ShouldReturnConsistentResult() {
    // Arrange
    String name = "index_my_namespace_my_table_a_very_long_column_name_that_exceeds_the_limit";

    // Act
    String result1 = JdbcUtils.shortenIndexNameIfNeeded(name, "index_");
    String result2 = JdbcUtils.shortenIndexNameIfNeeded(name, "index_");

    // Assert
    assertThat(result1).isEqualTo(result2);
  }

  @Test
  public void shortenIndexNameIfNeeded_WithDifferentInputs_ShouldReturnDifferentResults() {
    // Arrange
    String name1 = "index_my_namespace_my_table_a_very_long_column_name_that_exceeds_the_limit_1";
    String name2 = "index_my_namespace_my_table_a_very_long_column_name_that_exceeds_the_limit_2";

    // Act
    String result1 = JdbcUtils.shortenIndexNameIfNeeded(name1, "index_");
    String result2 = JdbcUtils.shortenIndexNameIfNeeded(name2, "index_");

    // Assert
    assertThat(result1).isNotEqualTo(result2);
  }

  /**
   * The AWS Advanced JDBC Wrapper supplies its own driver, and the URL must keep the
   * "jdbc:aws-wrapper:" prefix because that is what routes the connection through it. The engine's
   * own getDriverClassName() is left alone; only what reaches the pool changes.
   */
  @Test
  public void initDataSource_GivenAwsWrapperUrl_ShouldUseWrapperDriverAndKeepPrefix() {
    // Arrange
    String jdbcUrl = "jdbc:aws-wrapper:postgresql://localhost:5432/test";
    Properties properties = new Properties();
    properties.setProperty(DatabaseConfig.CONTACT_POINTS, jdbcUrl);
    properties.setProperty(DatabaseConfig.USERNAME, "postgres");
    properties.setProperty(DatabaseConfig.PASSWORD, "postgres");
    properties.setProperty(DatabaseConfig.STORAGE, "jdbc");

    JdbcConfig config = new JdbcConfig(new DatabaseConfig(properties));
    when(rdbEngine.getDriverClassName()).thenReturn("org.postgresql.Driver");
    when(rdbEngine.getConnectionProperties(config)).thenReturn(Collections.emptyMap());
    when(rdbEngine.adjustJdbcUrl(jdbcUrl)).thenReturn(jdbcUrl);

    AtomicReference<HikariConfig> capturedConfig = new AtomicReference<>();

    try (MockedStatic<JdbcUtils> jdbcUtils =
        Mockito.mockStatic(
            JdbcUtils.class, withSettings().defaultAnswer(Answers.CALLS_REAL_METHODS))) {
      jdbcUtils
          .when(() -> JdbcUtils.createDataSource(Mockito.any(HikariConfig.class)))
          .thenAnswer(
              invocation -> {
                capturedConfig.set(invocation.getArgument(0));
                return Mockito.mock(HikariDataSource.class);
              });

      // Act
      JdbcUtils.initDataSource(config, rdbEngine);
    }

    // Assert
    HikariConfig hikariConfig = capturedConfig.get();
    assertThat(hikariConfig).isNotNull();
    assertThat(hikariConfig.getDriverClassName()).isEqualTo("software.amazon.jdbc.Driver");
    assertThat(hikariConfig.getJdbcUrl()).isEqualTo(jdbcUrl);
  }

  @Test
  public void initDataSource_GivenNonAwsWrapperUrl_ShouldKeepEngineDriverClass() {
    // Arrange
    String jdbcUrl = "jdbc:postgresql://localhost:5432/test";
    Properties properties = new Properties();
    properties.setProperty(DatabaseConfig.CONTACT_POINTS, jdbcUrl);
    properties.setProperty(DatabaseConfig.STORAGE, "jdbc");

    JdbcConfig config = new JdbcConfig(new DatabaseConfig(properties));
    when(rdbEngine.getDriverClassName()).thenReturn("org.postgresql.Driver");
    when(rdbEngine.getConnectionProperties(config)).thenReturn(Collections.emptyMap());
    when(rdbEngine.adjustJdbcUrl(jdbcUrl)).thenReturn(jdbcUrl);

    AtomicReference<HikariConfig> capturedConfig = new AtomicReference<>();

    try (MockedStatic<JdbcUtils> jdbcUtils =
        Mockito.mockStatic(
            JdbcUtils.class, withSettings().defaultAnswer(Answers.CALLS_REAL_METHODS))) {
      jdbcUtils
          .when(() -> JdbcUtils.createDataSource(Mockito.any(HikariConfig.class)))
          .thenAnswer(
              invocation -> {
                capturedConfig.set(invocation.getArgument(0));
                return Mockito.mock(HikariDataSource.class);
              });

      // Act
      JdbcUtils.initDataSource(config, rdbEngine);
    }

    // Assert
    HikariConfig hikariConfig = capturedConfig.get();
    assertThat(hikariConfig).isNotNull();
    assertThat(hikariConfig.getDriverClassName()).isEqualTo("org.postgresql.Driver");
  }

  @Test
  public void isAwsWrapperUrl_ShouldMatchOnlyTheExactPrefix() {
    // Act Assert
    assertThat(JdbcUtils.isAwsWrapperUrl("jdbc:aws-wrapper:postgresql://h/db")).isTrue();
    assertThat(JdbcUtils.isAwsWrapperUrl("jdbc:aws-wrapper:mysql://h/db")).isTrue();
    assertThat(JdbcUtils.isAwsWrapperUrl("jdbc:postgresql://h/db")).isFalse();
    assertThat(JdbcUtils.isAwsWrapperUrl("jdbc:aws-wrapperfoo:postgresql://h/db")).isFalse();
    assertThat(JdbcUtils.isAwsWrapperUrl(null)).isFalse();
  }

  @Test
  public void removeAwsWrapperPrefix_ShouldExposeUnderlyingUrl() {
    // Act Assert
    assertThat(JdbcUtils.removeAwsWrapperPrefix("jdbc:aws-wrapper:postgresql://h:5432/db"))
        .isEqualTo("jdbc:postgresql://h:5432/db");
    assertThat(
            JdbcUtils.removeAwsWrapperPrefix(
                "jdbc:aws-wrapper:mysql://h:3306/db?permitMysqlScheme=true"))
        .isEqualTo("jdbc:mysql://h:3306/db?permitMysqlScheme=true");
  }

  /**
   * HikariCP reads {@code hikaricp.configurationFile} in its constructor, so this setting can
   * arrive without ScalarDB configuration being involved -- and AWS documentation recommends
   * setting it when using their JDBC wrapper. It must be refused rather than silently breaking the
   * inference {@link com.scalar.db.transaction.jdbc.JdbcTransaction#commit()} relies on.
   */
  @Test
  public void initDataSource_GivenHikariExceptionOverrideConfigured_ShouldThrowException()
      throws Exception {
    // Arrange
    Path configFile = Files.createTempFile("hikari", ".properties");
    try {
      Files.write(
          configFile,
          "exceptionOverrideClassName=software.amazon.jdbc.util.HikariCPSQLException"
              .getBytes(StandardCharsets.UTF_8));
      System.setProperty("hikaricp.configurationFile", configFile.toString());

      Properties properties = new Properties();
      properties.setProperty(
          DatabaseConfig.CONTACT_POINTS, "jdbc:postgresql://localhost:5432/test");
      properties.setProperty(DatabaseConfig.STORAGE, "jdbc");
      JdbcConfig config = new JdbcConfig(new DatabaseConfig(properties));

      // Act Assert
      assertThatThrownBy(() -> JdbcUtils.initDataSource(config, rdbEngine))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("exceptionOverrideClassName");
    } finally {
      System.clearProperty("hikaricp.configurationFile");
      Files.deleteIfExists(configFile);
    }
  }

  private JdbcConfig createPostgresqlConfig() {
    Properties properties = new Properties();
    properties.setProperty(DatabaseConfig.CONTACT_POINTS, "jdbc:postgresql://localhost:5432/");
    properties.setProperty(DatabaseConfig.STORAGE, "jdbc");
    JdbcConfig config = new JdbcConfig(new DatabaseConfig(properties));
    when(rdbEngine.getDriverClassName()).thenReturn("org.postgresql.Driver");
    when(rdbEngine.getConnectionProperties(config)).thenReturn(Collections.emptyMap());
    when(rdbEngine.adjustJdbcUrl("jdbc:postgresql://localhost:5432/"))
        .thenReturn("jdbc:postgresql://localhost:5432/");
    return config;
  }

  private HikariConfig captureHikariConfig(Runnable initDataSource) {
    AtomicReference<HikariConfig> capturedConfig = new AtomicReference<>();
    try (MockedStatic<JdbcUtils> jdbcUtils =
        Mockito.mockStatic(
            JdbcUtils.class, withSettings().defaultAnswer(Answers.CALLS_REAL_METHODS))) {
      jdbcUtils
          .when(() -> JdbcUtils.createDataSource(Mockito.any(HikariConfig.class)))
          .thenAnswer(
              invocation -> {
                capturedConfig.set(invocation.getArgument(0));
                return Mockito.mock(HikariDataSource.class);
              });
      initDataSource.run();
    }
    assertThat(capturedConfig.get()).isNotNull();
    return capturedConfig.get();
  }
}

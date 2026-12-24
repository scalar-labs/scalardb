package com.scalar.db.storage.jdbc;

import static com.scalar.db.storage.jdbc.JdbcAdmin.withConnection;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.scalar.db.api.DistributedStorageAdminImportTableIntegrationTestBase.TestData;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.InsertBuilder;
import com.scalar.db.api.Put;
import com.scalar.db.api.PutBuilder;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.io.BigIntColumn;
import com.scalar.db.io.BlobColumn;
import com.scalar.db.io.BooleanColumn;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.DateColumn;
import com.scalar.db.io.DoubleColumn;
import com.scalar.db.io.FloatColumn;
import com.scalar.db.io.IntColumn;
import com.scalar.db.io.Key;
import com.scalar.db.io.TextColumn;
import com.scalar.db.io.TimeColumn;
import com.scalar.db.io.TimestampColumn;
import com.scalar.db.io.TimestampTZColumn;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

public class JdbcAdminImportTestUtils {
  static final String SUPPORTED_TABLE_NAME = "supported_table";
  static final List<String> UNSUPPORTED_DATA_TYPES_MYSQL =
      Arrays.asList(
          "BIGINT UNSIGNED",
          "BIT(8)",
          "DECIMAL(8,2)",
          "ENUM('a','b')",
          "SET('a','b')",
          "GEOMETRY",
          "JSON", // we remove this for MariaDB because it is an alias of a supported type, LONGTEXT
          "NUMERIC",
          "YEAR");
  static final List<String> UNSUPPORTED_DATA_TYPES_MYSQL_V9_OR_LATER =
      Collections.singletonList("VECTOR(3)");
  static final List<String> UNSUPPORTED_DATA_TYPES_PGSQL =
      Arrays.asList(
          "bigserial",
          "bit(8)",
          "bit varying(8)",
          "box",
          "cidr",
          "circle",
          "inet",
          "interval",
          "json",
          "jsonb",
          "line",
          "lseg",
          "macaddr",
          "macaddr8",
          "money",
          "numeric(8,2)",
          "path",
          "pg_lsn",
          "point",
          "polygon",
          "serial",
          "smallserial",
          "time with time zone",
          "tsquery",
          "tsvector",
          "txid_snapshot",
          "uuid",
          "xml");
  static final List<String> UNSUPPORTED_DATA_TYPES_PGSQL_V13_OR_LATER =
      Collections.singletonList("pg_snapshot");
  static final List<String> UNSUPPORTED_DATA_TYPES_PGSQL_V19_OR_LATER =
      Collections.singletonList("oid8");
  static final List<String> UNSUPPORTED_DATA_TYPES_ORACLE =
      Arrays.asList(
          "BFILE",
          "FLOAT(54)",
          "INT",
          "INTERVAL YEAR(3) TO MONTH",
          "INTERVAL DAY(2) TO SECOND",
          "NCHAR(3)",
          "NUMBER(19,0)",
          "NVARCHAR2(512)",
          "ROWID",
          "UROWID");
  static final List<String> UNSUPPORTED_DATA_TYPES_ORACLE_V20_OR_LATER =
      Collections.singletonList("JSON");
  static final List<String> UNSUPPORTED_DATA_TYPES_MSSQL =
      Arrays.asList(
          "decimal(8,2)",
          "hierarchyid",
          "money",
          "nchar(3)",
          // text and ntext columns cannot take the UTF-8 collation of the test database
          "ntext COLLATE Latin1_General_100_BIN2",
          "numeric(8,2)",
          "nvarchar(512)",
          "nvarchar(max)",
          "rowversion",
          "smallmoney",
          "sql_variant",
          "text COLLATE Latin1_General_100_BIN2",
          "uniqueidentifier",
          "xml",
          "geometry",
          "geography");
  static final List<String> UNSUPPORTED_DATA_TYPES_MSSQL_2025_OR_LATER =
      Arrays.asList("json", "vector(3)");
  static final List<String> UNSUPPORTED_DATA_TYPES_DB2 =
      Arrays.asList("DECIMAL", "DECFLOAT", "DBCLOB(5)", "GRAPHIC(3)", "VARGRAPHIC(512)", "XML");
  static final List<String> UNSUPPORTED_DATA_TYPES_SPANNER =
      Arrays.asList("int[]", "jsonb", "decimal", "uuid");
  // Generated columns and auto-increment columns cannot be imported even if their data types are
  // supported
  static final List<String> UNSUPPORTED_COLUMN_DEFINITIONS_MYSQL =
      Arrays.asList(
          "INT GENERATED ALWAYS AS (1) VIRTUAL",
          "INT GENERATED ALWAYS AS (1) STORED",
          "INT AUTO_INCREMENT UNIQUE");
  // For invisible columns, which MySQL 8.0.23 or later and MariaDB 10.3 or later support, the
  // EXTRA column of INFORMATION_SCHEMA.COLUMNS has "INVISIBLE" in addition to the other attributes
  static final List<String> UNSUPPORTED_COLUMN_DEFINITIONS_MYSQL_WITH_INVISIBLE =
      Arrays.asList(
          "INT GENERATED ALWAYS AS (1) VIRTUAL INVISIBLE", "INT AUTO_INCREMENT UNIQUE INVISIBLE");
  static final List<String> UNSUPPORTED_COLUMN_DEFINITIONS_PGSQL =
      Arrays.asList(
          "integer GENERATED ALWAYS AS (1) STORED",
          "integer GENERATED ALWAYS AS IDENTITY",
          "integer GENERATED BY DEFAULT AS IDENTITY");
  static final List<String> UNSUPPORTED_COLUMN_DEFINITIONS_PGSQL_V18_OR_LATER =
      Collections.singletonList("integer GENERATED ALWAYS AS (1) VIRTUAL");
  // Identity columns are not included since creating them in another schema requires the
  // CREATE ANY SEQUENCE and SELECT ANY SEQUENCE privileges, which ScalarDB itself does not need
  static final List<String> UNSUPPORTED_COLUMN_DEFINITIONS_ORACLE =
      Collections.singletonList("NUMBER(10) GENERATED ALWAYS AS (1) VIRTUAL");
  static final List<String> UNSUPPORTED_COLUMN_DEFINITIONS_MSSQL =
      Arrays.asList("AS (1)", "AS (1) PERSISTED", "int IDENTITY(1,1)");
  static final List<String> UNSUPPORTED_COLUMN_DEFINITIONS_DB2 =
      Arrays.asList(
          "INT GENERATED ALWAYS AS (1)",
          "INT GENERATED ALWAYS AS IDENTITY",
          "INT GENERATED BY DEFAULT AS IDENTITY");
  static final List<String> UNSUPPORTED_COLUMN_DEFINITIONS_SPANNER =
      Arrays.asList(
          "bigint GENERATED ALWAYS AS (1) STORED",
          "bigint GENERATED BY DEFAULT AS IDENTITY (BIT_REVERSED_POSITIVE)");

  private final JdbcConfig config;
  private final RdbEngineStrategy rdbEngine;
  private final int majorVersion;
  private final HikariDataSource dataSource;
  private final boolean requiresExplicitCommit;

  public JdbcAdminImportTestUtils(Properties properties) {
    config = new JdbcConfig(new DatabaseConfig(properties));
    rdbEngine = RdbEngineFactory.create(config);
    majorVersion = getMajorVersion();
    dataSource = JdbcUtils.initDataSourceForAdmin(config, rdbEngine);
    requiresExplicitCommit = JdbcUtils.requiresExplicitCommit(dataSource, rdbEngine);
  }

  public List<TestData> createExistingDatabaseWithAllDataTypes(String namespace)
      throws SQLException {
    if (JdbcTestUtils.isMysql(rdbEngine)) {
      return createExistingMysqlDatabaseWithAllDataTypes(namespace);
    } else if (JdbcTestUtils.isSpanner(rdbEngine)) {
      return createExistingSpannerDatabaseWithAllDataTypes(namespace);
    } else if (JdbcTestUtils.isPostgresql(rdbEngine)) {
      return createExistingPostgresDatabaseWithAllDataTypes(namespace);
    } else if (JdbcTestUtils.isOracle(rdbEngine)) {
      return createExistingOracleDatabaseWithAllDataTypes(namespace);
    } else if (JdbcTestUtils.isSqlServer(rdbEngine)) {
      return createExistingSqlServerDatabaseWithAllDataTypes(namespace);
    } else if (JdbcTestUtils.isDb2(rdbEngine)) {
      return createExistingDb2DatabaseWithAllDataTypes(namespace);
    } else {
      throw new AssertionError("Unsupported database engine: " + rdbEngine);
    }
  }

  public void createExistingDatabase(String namespace) throws SQLException {
    execute(rdbEngine.createSchemaSqls(namespace));
  }

  public List<String> getIntCompatibleColumnNamesOnExistingDatabase(String table) {
    if (JdbcTestUtils.isMysql(rdbEngine)) {
      return getIntCompatibleColumnNamesOnExistingMysqlDatabase(table);
    } else if (JdbcTestUtils.isPostgresql(rdbEngine)) {
      return getIntCompatibleColumnNamesOnExistingPostgresDatabase(table);
    } else if (JdbcTestUtils.isOracle(rdbEngine)) {
      return getIntCompatibleColumnNamesOnExistingOracleDatabase(table);
    } else if (JdbcTestUtils.isSqlServer(rdbEngine)) {
      return getIntCompatibleColumnNamesOnExistingSqlServerDatabase(table);
    } else if (JdbcTestUtils.isDb2(rdbEngine)) {
      return getIntCompatibleColumnNamesOnExistingDb2Database(table);
    } else {
      throw new AssertionError("Unsupported database engine: " + rdbEngine);
    }
  }

  public List<String> getFloatCompatibleColumnNamesOnExistingDatabase(String table) {
    if (JdbcTestUtils.isMysql(rdbEngine)) {
      return getFloatCompatibleColumnNamesOnExistingMysqlDatabase(table);
    } else if (JdbcTestUtils.isPostgresql(rdbEngine)) {
      return getFloatCompatibleColumnNamesOnExistingPostgresDatabase(table);
    } else if (JdbcTestUtils.isOracle(rdbEngine)) {
      return getFloatCompatibleColumnNamesOnExistingOracleDatabase(table);
    } else if (JdbcTestUtils.isSqlServer(rdbEngine)) {
      return getFloatCompatibleColumnNamesOnExistingSqlServerDatabase(table);
    } else if (JdbcTestUtils.isDb2(rdbEngine)) {
      return getFloatCompatibleColumnNamesOnExistingDb2Database(table);
    } else {
      throw new AssertionError("Unsupported database engine: " + rdbEngine);
    }
  }

  public void dropTable(String namespace, String table) throws SQLException {
    String dropTable = "DROP TABLE " + rdbEngine.encloseFullTableName(namespace, table);
    execute(dropTable);
  }

  public void execute(String sql) throws SQLException {
    withConnection(
        dataSource,
        requiresExplicitCommit,
        connection -> {
          JdbcAdmin.execute(connection, rdbEngine, sql, requiresExplicitCommit);
        });
  }

  /**
   * Creates a table whose {@code c} TEXT column carries a collation that is not binary, where the
   * engine lets a column choose one. Primary key {@code pk} is a plain TEXT column.
   */
  public void createTableWithNonBinaryTextColumn(String namespace, String table)
      throws SQLException {
    String columnDefinition;
    if (JdbcTestUtils.isMysql(rdbEngine) || JdbcTestUtils.isMariaDB(rdbEngine)) {
      columnDefinition = "VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci";
    } else if (JdbcTestUtils.isPostgresql(rdbEngine) || JdbcTestUtils.isYugabyte(rdbEngine)) {
      columnDefinition = "VARCHAR(64) COLLATE \"und-x-icu\"";
    } else if (JdbcTestUtils.isOracle(rdbEngine)) {
      columnDefinition = "VARCHAR2(64) COLLATE BINARY_CI";
    } else if (JdbcTestUtils.isSqlServer(rdbEngine)) {
      columnDefinition = "VARCHAR(64) COLLATE SQL_Latin1_General_CP1_CI_AS";
    } else {
      columnDefinition = "VARCHAR(64)";
    }
    execute(rdbEngine.createSchemaIfNotExistsSqls(namespace));
    execute(
        "CREATE TABLE "
            + rdbEngine.encloseFullTableName(namespace, table)
            + "("
            + rdbEngine.enclose("pk")
            + " VARCHAR(64) NOT NULL PRIMARY KEY, "
            + rdbEngine.enclose("c")
            + " "
            + columnDefinition
            + ")");
  }

  /**
   * Returns a non-binary collation that a TEXT primary key can carry, as the catalog reports it, or
   * null when the engine has no per-column collation.
   */
  @Nullable
  public String getNonBinaryTextKeyCollation() {
    // RdbEngineSpanner extends RdbEnginePostgresql, so it must be ruled out first
    if (JdbcTestUtils.isSpanner(rdbEngine)) {
      return null;
    } else if (JdbcTestUtils.isTidb(rdbEngine)) {
      return "utf8mb4_general_ci";
    } else if (JdbcTestUtils.isMysql(rdbEngine) || JdbcTestUtils.isMariaDB(rdbEngine)) {
      return JdbcTestUtils.isMysql(rdbEngine)
              && rdbEngine.getBinaryTextCollationClause().endsWith("utf8mb4_0900_bin")
          ? "utf8mb4_0900_ai_ci"
          : "utf8mb4_unicode_ci";
    } else if (JdbcTestUtils.isPostgresql(rdbEngine)) {
      return "und-x-icu";
    } else if (JdbcTestUtils.isOracle(rdbEngine)) {
      return "BINARY_CI";
    } else if (JdbcTestUtils.isSqlServer(rdbEngine)) {
      return "Latin1_General_100_CI_AS_SC_UTF8";
    }
    return null;
  }

  /** Creates a table with a BIGINT column {@code col} and a TEXT primary key {@code pk}. */
  public void createTableWithTextKey(String namespace, String table, String collation)
      throws SQLException {
    String keyDefinition;
    if (JdbcTestUtils.isMysql(rdbEngine) || JdbcTestUtils.isMariaDB(rdbEngine)) {
      keyDefinition = "VARCHAR(64) CHARACTER SET utf8mb4 COLLATE " + collation;
    } else if (JdbcTestUtils.isPostgresql(rdbEngine)) {
      keyDefinition = "VARCHAR(64) COLLATE \"" + collation + "\"";
    } else if (JdbcTestUtils.isOracle(rdbEngine)) {
      keyDefinition = "VARCHAR2(64) COLLATE " + collation;
    } else {
      keyDefinition = "VARCHAR(64) COLLATE " + collation;
    }
    execute(rdbEngine.createSchemaIfNotExistsSqls(namespace));
    execute(
        "CREATE TABLE "
            + rdbEngine.encloseFullTableName(namespace, table)
            + "("
            + rdbEngine.enclose("pk")
            + " "
            + keyDefinition
            + " NOT NULL PRIMARY KEY, "
            + rdbEngine.enclose("col")
            + (JdbcTestUtils.isOracle(rdbEngine) ? " NUMBER(18)" : " BIGINT")
            + ")");
  }

  public void execute(String[] sqls) throws SQLException {
    withConnection(
        dataSource,
        requiresExplicitCommit,
        connection -> {
          JdbcAdmin.execute(connection, rdbEngine, sqls, requiresExplicitCommit);
        });
  }

  private LinkedHashMap<String, String> prepareColumnsForMysql() {
    LinkedHashMap<String, String> columns = new LinkedHashMap<>();
    columns.put("pk1", "INT");
    columns.put("pk2", "INT");
    columns.put("col01", "BOOLEAN");
    columns.put("col02", "INT");
    columns.put("col03", "INT UNSIGNED");
    columns.put("col04", "TINYINT");
    columns.put("col05", "SMALLINT");
    columns.put("col06", "MEDIUMINT");
    columns.put("col07", "BIGINT");
    columns.put("col08", "FLOAT");
    columns.put("col09", "DOUBLE");
    columns.put("col10", "CHAR(8)");
    columns.put("col11", "VARCHAR(512)");
    columns.put("col12", "TEXT");
    columns.put("col13", "TINYTEXT");
    columns.put("col14", "MEDIUMTEXT");
    columns.put("col15", "LONGTEXT");
    columns.put("col16", "VARBINARY(1024)");
    columns.put("col17", "BLOB");
    columns.put("col18", "TINYBLOB");
    columns.put("col19", "MEDIUMBLOB");
    columns.put("col20", "LONGBLOB");
    columns.put("col21", "BINARY(5)");
    columns.put("col22", "DATE");
    columns.put("col23", "TIME(6)");
    // A column with an expression default, whose EXTRA column of INFORMATION_SCHEMA.COLUMNS is
    // "DEFAULT_GENERATED" in MySQL 8.0 or later, is not a generated column, so it can be imported
    columns.put("col24", "DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)");
    columns.put("col25", "DATETIME(6)"); // override to TIMESTAMPTZ
    // With MySQL 5.7, if a TIMESTAMP column is not explicitly declared with the NULL attribute, it
    // is declared automatically with the NOT NULL attribute and assigned a default value equal to
    // the current timestamp.
    // cf. the "--explicit-defaults-for-timestamp" option documentation
    columns.put("col26", "TIMESTAMP(6) NULL");
    if (isMariaDB()) {
      columns.put("col27", "JSON");
    }
    return columns;
  }

  private TableMetadata prepareTableMetadataForMysql() {
    TableMetadata.Builder builder =
        TableMetadata.newBuilder()
            .addColumn("pk1", DataType.INT)
            .addColumn("pk2", DataType.INT)
            .addColumn("col01", DataType.BOOLEAN)
            .addColumn("col02", DataType.INT)
            .addColumn("col03", DataType.BIGINT)
            .addColumn("col04", DataType.INT)
            .addColumn("col05", DataType.INT)
            .addColumn("col06", DataType.INT)
            .addColumn("col07", DataType.BIGINT)
            .addColumn("col08", DataType.FLOAT)
            .addColumn("col09", DataType.DOUBLE)
            .addColumn("col10", DataType.TEXT)
            .addColumn("col11", DataType.TEXT)
            .addColumn("col12", DataType.TEXT)
            .addColumn("col13", DataType.TEXT)
            .addColumn("col14", DataType.TEXT)
            .addColumn("col15", DataType.TEXT)
            .addColumn("col16", DataType.BLOB)
            .addColumn("col17", DataType.BLOB)
            .addColumn("col18", DataType.BLOB)
            .addColumn("col19", DataType.BLOB)
            .addColumn("col20", DataType.BLOB)
            .addColumn("col21", DataType.BLOB)
            .addColumn("col22", DataType.DATE)
            .addColumn("col23", DataType.TIME)
            .addColumn("col24", DataType.TIMESTAMP)
            .addColumn("col25", DataType.TIMESTAMPTZ)
            .addColumn("col26", DataType.TIMESTAMPTZ)
            .addPartitionKey("pk1")
            .addPartitionKey("pk2");
    if (isMariaDB()) {
      builder.addColumn("col27", DataType.TEXT);
    }
    return builder.build();
  }

  private Map<String, Column<?>> prepareInsertColumnsForMysql(TableMetadata metadata) {
    ImmutableList.Builder<Column<?>> customColumns = new ImmutableList.Builder<>();
    customColumns.add(
        TimestampTZColumn.of(
            "col26", LocalDateTime.of(2005, 10, 11, 8, 35).toInstant(ZoneOffset.UTC)));
    if (isMariaDB()) {
      customColumns.add(TextColumn.of("col27", "{\"foo\": \"bar\"}"));
    }
    return prepareInsertColumnsWithGenericAndCustomValues(metadata, customColumns.build());
  }

  private Map<String, DataType> prepareOverrideColumnsTypeForMysql() {
    return ImmutableMap.of("col25", DataType.TIMESTAMPTZ);
  }

  private LinkedHashMap<String, String> prepareColumnsForPostgresql() {
    LinkedHashMap<String, String> columns = new LinkedHashMap<>();
    columns.put("pk1", "integer");
    columns.put("pk2", "integer");
    columns.put("col01", "boolean");
    columns.put("col02", "smallint");
    columns.put("col03", "integer");
    columns.put("col04", "bigint");
    columns.put("col05", "real");
    columns.put("col06", "double precision");
    columns.put("col07", "char(3)");
    columns.put("col08", "varchar(512)");
    columns.put("col09", "text");
    columns.put("col10", "bytea");
    columns.put("col11", "date");
    columns.put("col12", "time");
    columns.put("col13", "timestamp");
    columns.put("col14", "timestamp with time zone");
    columns.put("col15", "oid");
    return columns;
  }

  private TableMetadata prepareTableMetadataForPostgresql() {
    return TableMetadata.newBuilder()
        .addColumn("pk1", DataType.INT)
        .addColumn("pk2", DataType.INT)
        .addColumn("col01", DataType.BOOLEAN)
        .addColumn("col02", DataType.INT)
        .addColumn("col03", DataType.INT)
        .addColumn("col04", DataType.BIGINT)
        .addColumn("col05", DataType.FLOAT)
        .addColumn("col06", DataType.DOUBLE)
        .addColumn("col07", DataType.TEXT)
        .addColumn("col08", DataType.TEXT)
        .addColumn("col09", DataType.TEXT)
        .addColumn("col10", DataType.BLOB)
        .addColumn("col11", DataType.DATE)
        .addColumn("col12", DataType.TIME)
        .addColumn("col13", DataType.TIMESTAMP)
        .addColumn("col14", DataType.TIMESTAMPTZ)
        .addColumn("col15", DataType.BIGINT)
        .addPartitionKey("pk1")
        .addPartitionKey("pk2")
        .build();
  }

  private LinkedHashMap<String, String> prepareColumnsForOracle() {
    LinkedHashMap<String, String> columns = new LinkedHashMap<>();
    columns.put("pk1", "CHAR(3)");
    columns.put("pk2", "CHAR(3)");
    columns.put("col01", "NUMERIC(15,0)");
    columns.put("col02", "NUMERIC(15,2)");
    columns.put("col03", "FLOAT(53)");
    columns.put("col04", "BINARY_FLOAT");
    columns.put("col05", "BINARY_DOUBLE");
    columns.put("col06", "CHAR(3)");
    columns.put("col07", "VARCHAR2(512)");
    columns.put("col08", "CLOB");
    columns.put("col09", "NCLOB");
    columns.put("col10", "LONG");
    columns.put("col11", "BLOB");
    columns.put("col12", "RAW(1024)");
    columns.put("col13", "DATE");
    columns.put("col14", "DATE"); // override to TIME
    columns.put("col15", "DATE"); // override to TIMESTAMP
    columns.put("col16", "TIMESTAMP");
    columns.put("col17", "TIMESTAMP"); // override to TIME
    columns.put("col18", "TIMESTAMP WITH TIME ZONE");
    columns.put("col19", "TIMESTAMP WITH LOCAL TIME ZONE");
    columns.put("col20", "NUMBER(1)"); // override to BOOLEAN
    return columns;
  }

  private Map<String, DataType> prepareOverrideColumnsTypeForOracle() {
    return ImmutableMap.of(
        "col14",
        DataType.TIME,
        "col15",
        DataType.TIMESTAMP,
        "col17",
        DataType.TIME,
        "col20",
        DataType.BOOLEAN);
  }

  private TableMetadata prepareTableMetadataForOracle() {
    return TableMetadata.newBuilder()
        .addColumn("pk1", DataType.TEXT)
        .addColumn("pk2", DataType.TEXT)
        .addColumn("col01", DataType.BIGINT)
        .addColumn("col02", DataType.DOUBLE)
        .addColumn("col03", DataType.DOUBLE)
        .addColumn("col04", DataType.FLOAT)
        .addColumn("col05", DataType.DOUBLE)
        .addColumn("col06", DataType.TEXT)
        .addColumn("col07", DataType.TEXT)
        .addColumn("col08", DataType.TEXT)
        .addColumn("col09", DataType.TEXT)
        .addColumn("col10", DataType.TEXT)
        .addColumn("col11", DataType.BLOB)
        .addColumn("col12", DataType.BLOB)
        .addColumn("col13", DataType.DATE)
        .addColumn("col14", DataType.TIME)
        .addColumn("col15", DataType.TIMESTAMP)
        .addColumn("col16", DataType.TIMESTAMP)
        .addColumn("col17", DataType.TIME)
        .addColumn("col18", DataType.TIMESTAMPTZ)
        .addColumn("col19", DataType.TIMESTAMPTZ)
        .addColumn("col20", DataType.BOOLEAN)
        .addPartitionKey("pk1")
        .addPartitionKey("pk2")
        .build();
  }

  private Map<String, Column<?>> prepareInsertColumnsForOracle(TableMetadata metadata) {
    List<Column<?>> customColumns =
        ImmutableList.of(
            TimeColumn.of("col14", LocalTime.of(11, 8, 35)),
            TimestampColumn.of("col15", LocalDateTime.of(1905, 10, 11, 8, 35)));
    return prepareInsertColumnsWithGenericAndCustomValues(metadata, customColumns);
  }

  private LinkedHashMap<String, String> prepareColumnsForOracleLongRaw() {
    LinkedHashMap<String, String> columns = new LinkedHashMap<>();
    columns.put("pk1", "CHAR(3)");
    columns.put("pk2", "CHAR(3)");
    columns.put("col", "LONG RAW");
    return columns;
  }

  private TableMetadata prepareTableMetadataForOracleForLongRaw() {
    return TableMetadata.newBuilder()
        .addColumn("pk1", DataType.TEXT)
        .addColumn("pk2", DataType.TEXT)
        .addColumn("col", DataType.BLOB)
        .addPartitionKey("pk1")
        .addPartitionKey("pk2")
        .build();
  }

  private LinkedHashMap<String, String> prepareColumnsForSqlServer() {
    LinkedHashMap<String, String> columns = new LinkedHashMap<>();
    columns.put("pk1", "int");
    columns.put("pk2", "int");
    columns.put("col01", "bit");
    columns.put("col02", "tinyint");
    columns.put("col03", "smallint");
    columns.put("col04", "int");
    columns.put("col05", "bigint");
    columns.put("col06", "real");
    columns.put("col07", "float");
    columns.put("col08", "char(3)");
    columns.put("col09", "varchar(512)");
    columns.put("col10", "binary(5)");
    columns.put("col11", "varbinary(5)");
    columns.put("col12", "image");
    columns.put("col13", "date");
    columns.put("col14", "time");
    columns.put("col15", "datetime");
    columns.put("col16", "datetime2");
    columns.put("col17", "smalldatetime");
    columns.put("col18", "datetimeoffset");

    return columns;
  }

  private TableMetadata prepareTableMetadataForSqlServer() {
    return TableMetadata.newBuilder()
        .addColumn("pk1", DataType.INT)
        .addColumn("pk2", DataType.INT)
        .addColumn("col01", DataType.BOOLEAN)
        .addColumn("col02", DataType.INT)
        .addColumn("col03", DataType.INT)
        .addColumn("col04", DataType.INT)
        .addColumn("col05", DataType.BIGINT)
        .addColumn("col06", DataType.FLOAT)
        .addColumn("col07", DataType.DOUBLE)
        .addColumn("col08", DataType.TEXT)
        .addColumn("col09", DataType.TEXT)
        .addColumn("col10", DataType.BLOB)
        .addColumn("col11", DataType.BLOB)
        .addColumn("col12", DataType.BLOB)
        .addColumn("col13", DataType.DATE)
        .addColumn("col14", DataType.TIME)
        .addColumn("col15", DataType.TIMESTAMP)
        .addColumn("col16", DataType.TIMESTAMP)
        .addColumn("col17", DataType.TIMESTAMP)
        .addColumn("col18", DataType.TIMESTAMPTZ)
        .addPartitionKey("pk1")
        .addPartitionKey("pk2")
        .build();
  }

  private Map<String, Column<?>> prepareInsertColumnsForSqlServer(TableMetadata metadata) {
    List<Column<?>> customColumns =
        ImmutableList.of(
            TimestampColumn.of("col15", LocalDateTime.of(1905, 10, 11, 8, 35, 14, 123_000_000)),
            TimestampColumn.of("col17", LocalDateTime.of(1905, 10, 11, 8, 35)));
    return prepareInsertColumnsWithGenericAndCustomValues(metadata, customColumns);
  }

  private LinkedHashMap<String, String> prepareColumnsForDb2() {
    LinkedHashMap<String, String> columns = new LinkedHashMap<>();
    columns.put("pk1", "INT NOT NULL");
    columns.put("pk2", "INT NOT NULL");
    columns.put("col01", "SMALLINT");
    columns.put("col02", "INT");
    columns.put("col03", "BIGINT");
    columns.put("col04", "REAL");
    columns.put("col05", "FLOAT(24)"); // Maps to REAL if precision <=24
    columns.put("col06", "DOUBLE");
    columns.put("col07", "FLOAT");
    columns.put("col08", "FLOAT(25)"); // Maps to DOUBLE if precision => 25
    columns.put("col09", "CHAR(3)");
    columns.put("col10", "VARCHAR(512)");
    columns.put("col11", "CLOB");
    columns.put("col12", "NCHAR(3)");
    columns.put("col13", "NVARCHAR(512)");
    columns.put("col14", "NCLOB(512)");
    columns.put("col15", "BINARY(5)");
    columns.put("col16", "VARBINARY(512)");
    columns.put("col17", "BLOB(2G)");
    columns.put("col18", "CHAR(5) FOR BIT DATA");
    columns.put("col19", "VARCHAR(512) FOR BIT DATA");
    columns.put("col20", "DATE");
    columns.put("col21", "TIME");
    columns.put("col22", "TIMESTAMP(6)"); // override to TIME
    columns.put("col23", "TIMESTAMP(3)");
    columns.put("col24", "TIMESTAMP(3)"); // override to TIMESTAMPTZ
    columns.put("col25", "BOOLEAN");

    return columns;
  }

  private Map<String, DataType> prepareOverrideColumnsTypeForDb2() {
    return ImmutableMap.of("col22", DataType.TIME, "col24", DataType.TIMESTAMPTZ);
  }

  private TableMetadata prepareTableMetadataForDb2() {
    return TableMetadata.newBuilder()
        .addColumn("pk1", DataType.INT)
        .addColumn("pk2", DataType.INT)
        .addColumn("col01", DataType.INT)
        .addColumn("col02", DataType.INT)
        .addColumn("col03", DataType.BIGINT)
        .addColumn("col04", DataType.FLOAT)
        .addColumn("col05", DataType.FLOAT)
        .addColumn("col06", DataType.DOUBLE)
        .addColumn("col07", DataType.DOUBLE)
        .addColumn("col08", DataType.DOUBLE)
        .addColumn("col09", DataType.TEXT)
        .addColumn("col10", DataType.TEXT)
        .addColumn("col11", DataType.TEXT)
        .addColumn("col12", DataType.TEXT)
        .addColumn("col13", DataType.TEXT)
        .addColumn("col14", DataType.TEXT)
        .addColumn("col15", DataType.BLOB)
        .addColumn("col16", DataType.BLOB)
        .addColumn("col17", DataType.BLOB)
        .addColumn("col18", DataType.BLOB)
        .addColumn("col19", DataType.BLOB)
        .addColumn("col20", DataType.DATE)
        .addColumn("col21", DataType.TIME)
        .addColumn("col22", DataType.TIME)
        .addColumn("col23", DataType.TIMESTAMP)
        .addColumn("col24", DataType.TIMESTAMPTZ)
        .addColumn("col25", DataType.BOOLEAN)
        .addPartitionKey("pk1")
        .addPartitionKey("pk2")
        .build();
  }

  private LinkedHashMap<String, String> prepareColumnsForSpanner() {
    LinkedHashMap<String, String> columns = new LinkedHashMap<>();
    columns.put("pk1", "bigint");
    columns.put("pk2", "bigint");
    columns.put("col01", "boolean");
    columns.put("col02", "bytea");
    columns.put("col03", "date");
    columns.put("col04", "real");
    columns.put("col05", "double precision");
    columns.put("col06", "int");
    columns.put("col07", "bigint");
    columns.put("col08", "timestamp with time zone"); // override to TIME
    columns.put("col09", "timestamp with time zone"); // override to TIMESTAMP
    columns.put("col10", "timestamp with time zone");
    columns.put("col11", "text");
    columns.put("col12", "varchar(64)");
    return columns;
  }

  private Map<String, DataType> prepareOverrideColumnsTypeForSpanner() {
    return ImmutableMap.of("col08", DataType.TIME, "col09", DataType.TIMESTAMP);
  }

  private TableMetadata prepareTableMetadataForSpanner() {
    return TableMetadata.newBuilder()
        .addColumn("pk1", DataType.BIGINT)
        .addColumn("pk2", DataType.BIGINT)
        .addColumn("col01", DataType.BOOLEAN)
        .addColumn("col02", DataType.BLOB)
        .addColumn("col03", DataType.DATE)
        .addColumn("col04", DataType.FLOAT)
        .addColumn("col05", DataType.DOUBLE)
        .addColumn("col06", DataType.BIGINT)
        .addColumn("col07", DataType.BIGINT)
        .addColumn("col08", DataType.TIME)
        .addColumn("col09", DataType.TIMESTAMP)
        .addColumn("col10", DataType.TIMESTAMPTZ)
        .addColumn("col11", DataType.TEXT)
        .addColumn("col12", DataType.TEXT)
        .addPartitionKey("pk1")
        .addPartitionKey("pk2")
        .build();
  }

  private Map<String, Column<?>> prepareInsertColumnsForDb2(TableMetadata metadata) {
    List<Column<?>> customColumns =
        ImmutableList.of(TimeColumn.of("col21", LocalTime.of(11, 8, 35)));
    return prepareInsertColumnsWithGenericAndCustomValues(metadata, customColumns);
  }

  private List<JdbcTestData> prepareCreateNonImportableTableSql(
      String namespace, List<String> columnDefinitions) {
    ImmutableList.Builder<JdbcTestData> data = new ImmutableList.Builder<>();
    for (int i = 0; i < columnDefinitions.size(); i++) {
      String table = "bad_table" + i;
      data.add(
          JdbcTestData.createNonImportableTable(
              table,
              prepareCreateNonImportableTableSql(namespace, table, columnDefinitions.get(i))));
    }
    return data.build();
  }

  private String prepareCreateNonImportableTableSql(
      String namespace, String table, String columnDefinition) {
    LinkedHashMap<String, String> columns = new LinkedHashMap<>();
    // All storages beside Spanner support CHAR(n)
    String pkType = JdbcTestUtils.isSpanner(rdbEngine) ? "VARCHAR(8) NOT NULL" : "CHAR(8) NOT NULL";
    columns.put("pk", pkType);
    columns.put("col", columnDefinition);
    return prepareCreateTableSql(
        namespace, table, columns, new LinkedHashSet<>(Collections.singletonList("pk")));
  }

  private JdbcTestData prepareCreateNonImportableTableSqlWithPrimaryKeyDefinition(
      String namespace, String table, String primaryKeyColumnDefinition) {
    LinkedHashMap<String, String> columns = new LinkedHashMap<>();
    columns.put("pk", primaryKeyColumnDefinition);
    columns.put("col", "INT");
    return JdbcTestData.createNonImportableTable(
        table,
        prepareCreateTableSql(
            namespace, table, columns, new LinkedHashSet<>(Collections.singletonList("pk"))));
  }

  private String prepareCreateTableSql(
      String namespace,
      String table,
      LinkedHashMap<String, String> columns,
      LinkedHashSet<String> primaryKeys) {
    return "CREATE TABLE "
        + rdbEngine.encloseFullTableName(namespace, table)
        + "("
        + columns.entrySet().stream()
            .map(entry -> rdbEngine.enclose(entry.getKey()) + " " + entry.getValue())
            .collect(Collectors.joining(","))
        + ", PRIMARY KEY("
        + primaryKeys.stream().map(rdbEngine::enclose).collect(Collectors.joining(","))
        + "))";
  }

  private List<TestData> createExistingMysqlDatabaseWithAllDataTypes(String namespace)
      throws SQLException {
    List<JdbcTestData> data = new ArrayList<>();
    TableMetadata tableMetadata = prepareTableMetadataForMysql();
    String sql =
        prepareCreateTableSql(
            namespace,
            SUPPORTED_TABLE_NAME,
            prepareColumnsForMysql(),
            tableMetadata.getPartitionKeyNames());
    data.add(
        JdbcTestData.createImportableTable(
            SUPPORTED_TABLE_NAME,
            sql,
            tableMetadata,
            prepareOverrideColumnsTypeForMysql(),
            prepareInsertColumnsForMysql(tableMetadata)));

    boolean isMariaDB = isMariaDB();
    boolean isTidb = isTidb();
    List<String> nonImportableColumns = new ArrayList<>();
    if (isMariaDB) {
      nonImportableColumns.addAll(
          UNSUPPORTED_DATA_TYPES_MYSQL.stream()
              .filter(type -> !type.equalsIgnoreCase("JSON"))
              .collect(Collectors.toList()));
    } else if (isTidb) {
      nonImportableColumns.addAll(
          UNSUPPORTED_DATA_TYPES_MYSQL.stream()
              .filter(type -> !type.equalsIgnoreCase("GEOMETRY"))
              .collect(Collectors.toList()));
    } else {
      nonImportableColumns.addAll(UNSUPPORTED_DATA_TYPES_MYSQL);
      if (majorVersion >= 9) {
        nonImportableColumns.addAll(UNSUPPORTED_DATA_TYPES_MYSQL_V9_OR_LATER);
      }
    }
    nonImportableColumns.addAll(UNSUPPORTED_COLUMN_DEFINITIONS_MYSQL);
    // TiDB and MySQL 5.7 do not support invisible columns
    if (isMariaDB || (!isTidb && majorVersion >= 8)) {
      nonImportableColumns.addAll(UNSUPPORTED_COLUMN_DEFINITIONS_MYSQL_WITH_INVISIBLE);
    }
    data.addAll(prepareCreateNonImportableTableSql(namespace, nonImportableColumns));
    // A primary key column with the ON UPDATE attribute cannot be imported, while a
    // non-primary-key column with the attribute can be
    data.add(
        prepareCreateNonImportableTableSqlWithPrimaryKeyDefinition(
            namespace,
            "bad_table_on_update_pk",
            "TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"));
    if (isTidb) {
      // An AUTO_RANDOM column, which must be the first column of the primary key, cannot be
      // imported as well as an auto-increment column
      data.add(
          prepareCreateNonImportableTableSqlWithPrimaryKeyDefinition(
              namespace, "bad_table_auto_random", "BIGINT AUTO_RANDOM"));
    }

    executeCreateTableSql(data);

    return ImmutableList.copyOf(data);
  }

  /**
   * Creates a table that has a column with the ON UPDATE attribute in MySQL, MariaDB, or TiDB. The
   * table can be imported, but the underlying database updates the value of the column whenever the
   * record is updated, so it is separated from the tables that {@link
   * #createExistingDatabaseWithAllDataTypes(String)} creates, with which the tests compare the
   * written values and the read values.
   *
   * @param namespace the namespace
   * @return the test data of the table
   * @throws SQLException if creating the table fails
   */
  public TestData createExistingMysqlTableWithOnUpdateColumn(String namespace) throws SQLException {
    execute(rdbEngine.createSchemaSqls(namespace));

    String table = "on_update_table";
    LinkedHashMap<String, String> columns = new LinkedHashMap<>();
    columns.put("pk", "INT");
    columns.put(
        "col", "TIMESTAMP(6) NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)");
    TableMetadata tableMetadata =
        TableMetadata.newBuilder()
            .addColumn("pk", DataType.INT)
            .addColumn("col", DataType.TIMESTAMPTZ)
            .addPartitionKey("pk")
            .build();
    JdbcTestData data =
        JdbcTestData.createImportableTable(
            table,
            prepareCreateTableSql(namespace, table, columns, tableMetadata.getPartitionKeyNames()),
            tableMetadata,
            Collections.emptyMap(),
            prepareInsertColumnsWithGenericValues(tableMetadata));
    executeCreateTableSql(Collections.singletonList(data));

    return data;
  }

  private ImmutableList<String> getIntCompatibleColumnNamesOnExistingMysqlDatabase(String table) {
    if (table.equals(SUPPORTED_TABLE_NAME)) {
      return ImmutableList.of("col02", "col04", "col05", "col06");
    } else {
      throw new IllegalArgumentException("Table does not exist: " + table);
    }
  }

  private ImmutableList<String> getFloatCompatibleColumnNamesOnExistingMysqlDatabase(String table) {
    if (table.equals(SUPPORTED_TABLE_NAME)) {
      return ImmutableList.of("col08");
    } else {
      throw new IllegalArgumentException("Table does not exist: " + table);
    }
  }

  private List<TestData> createExistingPostgresDatabaseWithAllDataTypes(String namespace)
      throws SQLException {
    List<JdbcTestData> data = new ArrayList<>();

    TableMetadata tableMetadata = prepareTableMetadataForPostgresql();
    String sql =
        prepareCreateTableSql(
            namespace,
            SUPPORTED_TABLE_NAME,
            prepareColumnsForPostgresql(),
            tableMetadata.getPartitionKeyNames());
    data.add(
        JdbcTestData.createImportableTable(
            SUPPORTED_TABLE_NAME,
            sql,
            tableMetadata,
            Collections.emptyMap(),
            prepareInsertColumnsWithGenericValues(tableMetadata)));

    List<String> nonImportableColumns = new ArrayList<>(UNSUPPORTED_DATA_TYPES_PGSQL);
    if (majorVersion >= 13) {
      nonImportableColumns.addAll(UNSUPPORTED_DATA_TYPES_PGSQL_V13_OR_LATER);
    }
    if (majorVersion >= 19) {
      nonImportableColumns.addAll(UNSUPPORTED_DATA_TYPES_PGSQL_V19_OR_LATER);
    }
    nonImportableColumns.addAll(UNSUPPORTED_COLUMN_DEFINITIONS_PGSQL);
    if (majorVersion >= 18) {
      nonImportableColumns.addAll(UNSUPPORTED_COLUMN_DEFINITIONS_PGSQL_V18_OR_LATER);
    }
    data.addAll(prepareCreateNonImportableTableSql(namespace, nonImportableColumns));

    executeCreateTableSql(data);

    return ImmutableList.copyOf(data);
  }

  private ImmutableList<String> getIntCompatibleColumnNamesOnExistingPostgresDatabase(
      String table) {
    if (table.equals(SUPPORTED_TABLE_NAME)) {
      return ImmutableList.of("col02", "col03");
    } else {
      throw new IllegalArgumentException("Table does not exist: " + table);
    }
  }

  private ImmutableList<String> getFloatCompatibleColumnNamesOnExistingPostgresDatabase(
      String table) {
    if (table.equals(SUPPORTED_TABLE_NAME)) {
      return ImmutableList.of("col05");
    } else {
      throw new IllegalArgumentException("Table does not exist: " + table);
    }
  }

  private List<TestData> createExistingOracleDatabaseWithAllDataTypes(String namespace)
      throws SQLException {
    List<JdbcTestData> data = new ArrayList<>();

    TableMetadata tableMetadata = prepareTableMetadataForOracle();
    String sql =
        prepareCreateTableSql(
            namespace,
            SUPPORTED_TABLE_NAME,
            prepareColumnsForOracle(),
            tableMetadata.getPartitionKeyNames());
    data.add(
        JdbcTestData.createImportableTable(
            SUPPORTED_TABLE_NAME,
            sql,
            tableMetadata,
            prepareOverrideColumnsTypeForOracle(),
            prepareInsertColumnsForOracle(tableMetadata)));

    // LONG columns must be tested with separated tables since they cannot be coexisted
    TableMetadata longRawTableMetadata = prepareTableMetadataForOracleForLongRaw();
    String longRawSupportedTable = SUPPORTED_TABLE_NAME + "_long_raw";
    String longRawSql =
        prepareCreateTableSql(
            namespace,
            longRawSupportedTable,
            prepareColumnsForOracleLongRaw(),
            longRawTableMetadata.getPartitionKeyNames());
    data.add(
        JdbcTestData.createImportableTable(
            longRawSupportedTable,
            longRawSql,
            longRawTableMetadata,
            Collections.emptyMap(),
            prepareInsertColumnsWithGenericValues(longRawTableMetadata)));

    List<String> nonImportableColumns = new ArrayList<>(UNSUPPORTED_DATA_TYPES_ORACLE);
    if (majorVersion >= 20) {
      nonImportableColumns.addAll(UNSUPPORTED_DATA_TYPES_ORACLE_V20_OR_LATER);
    }
    nonImportableColumns.addAll(UNSUPPORTED_COLUMN_DEFINITIONS_ORACLE);
    data.addAll(prepareCreateNonImportableTableSql(namespace, nonImportableColumns));

    executeCreateTableSql(data);

    return ImmutableList.copyOf(data);
  }

  private ImmutableList<String> getIntCompatibleColumnNamesOnExistingOracleDatabase(String table) {
    if (table.equals(SUPPORTED_TABLE_NAME)) {
      return ImmutableList.of();
    } else if (table.equals(SUPPORTED_TABLE_NAME + "_long_raw")) {
      return ImmutableList.of();
    } else {
      throw new IllegalArgumentException("Table does not exist: " + table);
    }
  }

  private ImmutableList<String> getFloatCompatibleColumnNamesOnExistingOracleDatabase(
      String table) {
    if (table.equals(SUPPORTED_TABLE_NAME)) {
      return ImmutableList.of("col04");
    } else if (table.equals(SUPPORTED_TABLE_NAME + "_long_raw")) {
      return ImmutableList.of();
    } else {
      throw new IllegalArgumentException("Table does not exist: " + table);
    }
  }

  private List<TestData> createExistingSqlServerDatabaseWithAllDataTypes(String namespace)
      throws SQLException {
    List<JdbcTestData> data = new ArrayList<>();

    TableMetadata tableMetadata = prepareTableMetadataForSqlServer();
    String sql =
        prepareCreateTableSql(
            namespace,
            SUPPORTED_TABLE_NAME,
            prepareColumnsForSqlServer(),
            tableMetadata.getPartitionKeyNames());
    data.add(
        JdbcTestData.createImportableTable(
            SUPPORTED_TABLE_NAME,
            sql,
            tableMetadata,
            Collections.emptyMap(),
            prepareInsertColumnsForSqlServer(tableMetadata)));

    List<String> nonImportableColumns = new ArrayList<>(UNSUPPORTED_DATA_TYPES_MSSQL);
    if (majorVersion >= 17) { // SQL Server 2025
      nonImportableColumns.addAll(UNSUPPORTED_DATA_TYPES_MSSQL_2025_OR_LATER);
    }
    nonImportableColumns.addAll(UNSUPPORTED_COLUMN_DEFINITIONS_MSSQL);
    data.addAll(prepareCreateNonImportableTableSql(namespace, nonImportableColumns));

    executeCreateTableSql(data);

    return ImmutableList.copyOf(data);
  }

  private ImmutableList<String> getIntCompatibleColumnNamesOnExistingSqlServerDatabase(
      String table) {
    if (table.equals(SUPPORTED_TABLE_NAME)) {
      return ImmutableList.of("col02", "col03", "col04");
    } else {
      throw new IllegalArgumentException("Table does not exist: " + table);
    }
  }

  private ImmutableList<String> getFloatCompatibleColumnNamesOnExistingSqlServerDatabase(
      String table) {
    if (table.equals(SUPPORTED_TABLE_NAME)) {
      return ImmutableList.of("col06");
    } else {
      throw new IllegalArgumentException("Table does not exist: " + table);
    }
  }

  private List<TestData> createExistingDb2DatabaseWithAllDataTypes(String namespace)
      throws SQLException {
    List<JdbcTestData> data = new ArrayList<>();

    TableMetadata tableMetadata = prepareTableMetadataForDb2();
    String sql =
        prepareCreateTableSql(
            namespace,
            SUPPORTED_TABLE_NAME,
            prepareColumnsForDb2(),
            tableMetadata.getPartitionKeyNames());
    data.add(
        JdbcTestData.createImportableTable(
            SUPPORTED_TABLE_NAME,
            sql,
            tableMetadata,
            prepareOverrideColumnsTypeForDb2(),
            prepareInsertColumnsForDb2(tableMetadata)));

    List<String> nonImportableColumns = new ArrayList<>(UNSUPPORTED_DATA_TYPES_DB2);
    nonImportableColumns.addAll(UNSUPPORTED_COLUMN_DEFINITIONS_DB2);
    data.addAll(prepareCreateNonImportableTableSql(namespace, nonImportableColumns));

    executeCreateTableSql(data);

    return ImmutableList.copyOf(data);
  }

  private List<TestData> createExistingSpannerDatabaseWithAllDataTypes(String namespace)
      throws SQLException {
    List<JdbcTestData> data = new ArrayList<>();

    TableMetadata tableMetadata = prepareTableMetadataForSpanner();
    String sql =
        prepareCreateTableSql(
            namespace,
            SUPPORTED_TABLE_NAME,
            prepareColumnsForSpanner(),
            tableMetadata.getPartitionKeyNames());
    data.add(
        JdbcTestData.createImportableTable(
            SUPPORTED_TABLE_NAME,
            sql,
            tableMetadata,
            prepareOverrideColumnsTypeForSpanner(),
            prepareInsertColumnsWithGenericValues(tableMetadata)));

    List<String> nonImportableColumns = new ArrayList<>(UNSUPPORTED_DATA_TYPES_SPANNER);
    nonImportableColumns.addAll(UNSUPPORTED_COLUMN_DEFINITIONS_SPANNER);
    data.addAll(prepareCreateNonImportableTableSql(namespace, nonImportableColumns));

    executeCreateTableSql(data);

    return ImmutableList.copyOf(data);
  }

  private ImmutableList<String> getIntCompatibleColumnNamesOnExistingDb2Database(String table) {
    if (table.equals(SUPPORTED_TABLE_NAME)) {
      return ImmutableList.of("col01", "col02");
    } else {
      throw new IllegalArgumentException("Table does not exist: " + table);
    }
  }

  private ImmutableList<String> getFloatCompatibleColumnNamesOnExistingDb2Database(String table) {
    if (table.equals(SUPPORTED_TABLE_NAME)) {
      return ImmutableList.of("col04", "col05");
    } else {
      throw new IllegalArgumentException("Table does not exist: " + table);
    }
  }

  private void executeCreateTableSql(List<JdbcTestData> data) throws SQLException {
    String[] sqls = data.stream().map(JdbcTestData::getCreateTableSql).toArray(String[]::new);
    execute(sqls);
  }

  private boolean isMariaDB() {
    try (HikariDataSource dataSource = JdbcUtils.initDataSourceForAdmin(config, rdbEngine);
        Connection connection = dataSource.getConnection()) {
      String version = connection.getMetaData().getDatabaseProductVersion();
      return version.contains("MariaDB");
    } catch (SQLException e) {
      throw new RuntimeException("Get database product version failed", e);
    }
  }

  boolean isTidb() {
    try (HikariDataSource dataSource = JdbcUtils.initDataSourceForAdmin(config, rdbEngine);
        Connection connection = dataSource.getConnection()) {
      String version = connection.getMetaData().getDatabaseProductVersion();
      return version.contains("TiDB");
    } catch (SQLException e) {
      throw new RuntimeException("Get database product version failed", e);
    }
  }

  private int getMajorVersion() {
    try (HikariDataSource dataSource = JdbcUtils.initDataSourceForAdmin(config, rdbEngine);
        Connection connection = dataSource.getConnection()) {
      return connection.getMetaData().getDatabaseMajorVersion();
    } catch (SQLException e) {
      throw new RuntimeException("Get database major version failed", e);
    }
  }

  private Map<String, Column<?>> prepareInsertColumnsWithGenericAndCustomValues(
      TableMetadata tableMetadata, List<Column<?>> customColumns) {
    Map<String, Column<?>> genericColumnValuesByName =
        prepareInsertColumnsWithGenericValues(tableMetadata);
    customColumns.forEach(column -> genericColumnValuesByName.put(column.getName(), column));

    return genericColumnValuesByName;
  }

  private Map<String, Column<?>> prepareInsertColumnsWithGenericValues(
      TableMetadata tableMetadata) {
    return tableMetadata.getColumnNames().stream()
        .map(
            columnName ->
                prepareGenericColumnValue(columnName, tableMetadata.getColumnDataType(columnName)))
        .collect(Collectors.toMap(Column::getName, column -> column));
  }

  private Column<?> prepareGenericColumnValue(String columnName, DataType columnType) {
    switch (columnType) {
      case INT:
        return IntColumn.of(columnName, 1);
      case TEXT:
        return TextColumn.of(columnName, "foo");
      case BLOB:
        return BlobColumn.of(columnName, "ABCDE".getBytes(StandardCharsets.UTF_8));
      case FLOAT:
        return FloatColumn.of(columnName, 1.2F);
      case DOUBLE:
        return DoubleColumn.of(columnName, 4.23);
      case BIGINT:
        return BigIntColumn.of(columnName, 101);
      case BOOLEAN:
        return BooleanColumn.of(columnName, true);
      case DATE:
        return DateColumn.of(columnName, LocalDate.of(1003, 7, 14));
      case TIME:
        return TimeColumn.of(columnName, LocalTime.of(5, 45, 33, 123_456_000));
      case TIMESTAMP:
        return TimestampColumn.of(columnName, LocalDateTime.of(1003, 3, 2, 8, 35, 12, 123_000_000));
      case TIMESTAMPTZ:
        return TimestampTZColumn.of(
            columnName,
            LocalDateTime.of(1003, 3, 2, 8, 35, 12, 123_000_000).toInstant(ZoneOffset.UTC));
      default:
        throw new AssertionError();
    }
  }

  /**
   * Returns the supported data types for primary key columns in the current database engine.
   *
   * <p>Currently, this method returns only those data types that are mapped to the ScalarDB
   * primitive types: BOOLEAN, INT, BIGINT, FLOAT, DOUBLE, and TEXT.
   *
   * @return a map of supported data types for primary key columns
   */
  public Map<String, DataType> getSupportedDataTypeMapForPrimaryKey() {
    if (JdbcTestUtils.isMysql(rdbEngine)) {
      return ImmutableMap.<String, DataType>builder()
          .put("BOOLEAN", DataType.BOOLEAN)
          .put("INT", DataType.INT)
          .put("INT UNSIGNED", DataType.BIGINT)
          .put("TINYINT", DataType.INT)
          .put("SMALLINT", DataType.INT)
          .put("MEDIUMINT", DataType.INT)
          .put("BIGINT", DataType.BIGINT)
          .put("FLOAT", DataType.FLOAT)
          .put("DOUBLE", DataType.DOUBLE)
          .put("CHAR(8)", DataType.TEXT)
          .put("VARCHAR(512)", DataType.TEXT)
          .build();
    } else if (JdbcTestUtils.isSpanner(rdbEngine)) {
      return ImmutableMap.<String, DataType>builder()
          .put("boolean", DataType.BOOLEAN)
          .put("double precision", DataType.DOUBLE)
          .put("int", DataType.BIGINT)
          .put("bigint", DataType.BIGINT)
          .put("text", DataType.TEXT)
          .put("varchar(512)", DataType.TEXT)
          .build();
    } else if (JdbcTestUtils.isPostgresql(rdbEngine)) {
      return ImmutableMap.<String, DataType>builder()
          .put("boolean", DataType.BOOLEAN)
          .put("smallint", DataType.INT)
          .put("integer", DataType.INT)
          .put("bigint", DataType.BIGINT)
          .put("real", DataType.FLOAT)
          .put("double precision", DataType.DOUBLE)
          .put("char(3)", DataType.TEXT)
          .put("varchar(512)", DataType.TEXT)
          .put("text", DataType.TEXT)
          .build();
    } else if (JdbcTestUtils.isOracle(rdbEngine)) {
      return ImmutableMap.<String, DataType>builder()
          .put("NUMERIC(15,0)", DataType.BIGINT)
          .put("NUMERIC(15,2)", DataType.DOUBLE)
          .put("FLOAT(53)", DataType.DOUBLE)
          .put("BINARY_FLOAT", DataType.FLOAT)
          .put("BINARY_DOUBLE", DataType.DOUBLE)
          .put("CHAR(3)", DataType.TEXT)
          .put("VARCHAR2(512)", DataType.TEXT)
          .build();
    } else if (JdbcTestUtils.isSqlServer(rdbEngine)) {
      return ImmutableMap.<String, DataType>builder()
          .put("bit", DataType.BOOLEAN)
          .put("tinyint", DataType.INT)
          .put("smallint", DataType.INT)
          .put("int", DataType.INT)
          .put("bigint", DataType.BIGINT)
          .put("real", DataType.FLOAT)
          .put("float", DataType.DOUBLE)
          .put("char(3)", DataType.TEXT)
          .put("varchar(512)", DataType.TEXT)
          .build();
    } else if (JdbcTestUtils.isDb2(rdbEngine)) {
      return ImmutableMap.<String, DataType>builder()
          .put("SMALLINT", DataType.INT)
          .put("INT", DataType.INT)
          .put("BIGINT", DataType.BIGINT)
          .put("REAL", DataType.FLOAT)
          .put("FLOAT(24)", DataType.FLOAT)
          .put("DOUBLE", DataType.DOUBLE)
          .put("FLOAT", DataType.DOUBLE)
          .put("FLOAT(25)", DataType.DOUBLE)
          .put("CHAR(3)", DataType.TEXT)
          .put("VARCHAR(512)", DataType.TEXT)
          .put("NCHAR(3)", DataType.TEXT)
          .put("NVARCHAR(32)", DataType.TEXT)
          .build();
    } else {
      throw new AssertionError("Unsupported database engine: " + rdbEngine);
    }
  }

  @SuppressWarnings("UseCorrectAssertInTests")
  public static class JdbcTestData implements TestData {

    private final String tableName;
    private final String createTableSql;
    private final @Nullable Map<String, DataType> overrideColumnsType;
    private final @Nullable TableMetadata tableMetadata;
    private final @Nullable Map<String, Column<?>> columns;

    private JdbcTestData(
        String tableName,
        String createTableSql,
        @Nullable Map<String, DataType> overrideColumnsType,
        @Nullable TableMetadata tableMetadata,
        @Nullable Map<String, Column<?>> columns) {
      this.tableName = tableName;
      this.createTableSql = createTableSql;
      this.tableMetadata = tableMetadata;
      this.overrideColumnsType = overrideColumnsType;
      this.columns = columns;
    }

    /**
     * Create test data for a table that can be imported.
     *
     * @param tableName the table name
     * @param createTableSql the sql statement to create the table
     * @param tableMetadata the expected table metadata of the table once imported
     * @param overrideColumnsType the columns that needs to override the default data type mapping
     *     when importing the table
     * @param columns the values of columns to perform write-read operation
     * @return the test data
     */
    public static JdbcTestData createImportableTable(
        String tableName,
        String createTableSql,
        TableMetadata tableMetadata,
        Map<String, DataType> overrideColumnsType,
        Map<String, Column<?>> columns) {
      return new JdbcTestData(
          tableName, createTableSql, overrideColumnsType, tableMetadata, columns);
    }

    /**
     * Create test data for a table that cannot be imported.
     *
     * @param tableName the table name
     * @param createTableSql the sql statement to create the table
     * @return the test data
     */
    public static JdbcTestData createNonImportableTable(String tableName, String createTableSql) {
      return new JdbcTestData(tableName, createTableSql, null, null, null);
    }

    @Override
    public boolean isImportableTable() {
      return tableMetadata != null;
    }

    @Override
    public String getTableName() {
      return tableName;
    }

    private String getCreateTableSql() {
      return createTableSql;
    }

    @Override
    public Map<String, DataType> getOverrideColumnsType() {
      assert overrideColumnsType != null;
      return ImmutableMap.copyOf(overrideColumnsType);
    }

    @Override
    public TableMetadata getTableMetadata() {
      assert tableMetadata != null;
      return tableMetadata;
    }

    @Override
    public Insert getInsert(String namespace, String table) {
      assert columns != null;
      assert tableMetadata != null;

      InsertBuilder.Buildable insert =
          Insert.newBuilder().namespace(namespace).table(table).partitionKey(preparePartitionKey());
      columns.forEach(
          (name, column) -> {
            if (!tableMetadata.getPartitionKeyNames().contains(name)) {
              insert.value(column);
            }
          });

      return insert.build();
    }

    @Override
    public Put getPut(String namespace, String table) {
      assert columns != null;
      assert tableMetadata != null;

      PutBuilder.Buildable put =
          Put.newBuilder().namespace(namespace).table(table).partitionKey(preparePartitionKey());
      columns.forEach(
          (name, column) -> {
            if (!tableMetadata.getPartitionKeyNames().contains(name)) {
              put.value(column);
            }
          });

      return put.build();
    }

    @Override
    public Get getGet(String namespace, String table) {
      assert columns != null;

      return Get.newBuilder()
          .namespace(namespace)
          .table(table)
          .partitionKey(preparePartitionKey())
          .build();
    }

    private Key preparePartitionKey() {
      assert tableMetadata != null;
      Key.Builder key = Key.newBuilder();
      tableMetadata
          .getPartitionKeyNames()
          .forEach(
              col -> {
                assert columns != null;
                key.add(columns.get(col));
              });

      return key.build();
    }
  }
}

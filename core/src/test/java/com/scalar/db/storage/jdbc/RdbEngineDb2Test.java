package com.scalar.db.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.scalar.db.api.Scan;
import com.scalar.db.api.ScanAll;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.io.DataType;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class RdbEngineDb2Test {

  @Mock private ScanAll scanAll;
  @Mock private TableMetadata metadata;

  private RdbEngineDb2 rdbEngineDb2;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
    rdbEngineDb2 = new RdbEngineDb2();
  }

  @Test
  public void
      throwIfCrossPartitionScanOrderingOnBlobColumnNotSupported_WithBlobOrdering_ShouldThrowException() {
    // Arrange
    Scan.Ordering blobOrdering = Scan.Ordering.asc("blob_column");
    Scan.Ordering intOrdering = Scan.Ordering.desc("int_column");

    when(scanAll.getOrderings()).thenReturn(Arrays.asList(intOrdering, blobOrdering));
    when(metadata.getColumnDataType("blob_column")).thenReturn(DataType.BLOB);
    when(metadata.getColumnDataType("int_column")).thenReturn(DataType.INT);

    // Act & Assert
    assertThatThrownBy(
            () ->
                rdbEngineDb2.throwIfCrossPartitionScanOrderingOnBlobColumnNotSupported(
                    scanAll, metadata))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("blob_column");
  }

  @Test
  public void
      throwIfCrossPartitionScanOrderingOnBlobColumnNotSupported_WithoutBlobOrdering_ShouldNotThrowException() {
    // Arrange
    Scan.Ordering intOrdering = Scan.Ordering.asc("int_column");
    Scan.Ordering textOrdering = Scan.Ordering.desc("text_column");

    when(scanAll.getOrderings()).thenReturn(Arrays.asList(intOrdering, textOrdering));
    when(metadata.getColumnDataType("int_column")).thenReturn(DataType.INT);
    when(metadata.getColumnDataType("text_column")).thenReturn(DataType.TEXT);

    // Act & Assert
    assertThatCode(
            () ->
                rdbEngineDb2.throwIfCrossPartitionScanOrderingOnBlobColumnNotSupported(
                    scanAll, metadata))
        .doesNotThrowAnyException();
  }

  @Test
  public void
      throwIfCrossPartitionScanOrderingOnBlobColumnNotSupported_WithNoOrderings_ShouldNotThrowException() {
    // Arrange
    when(scanAll.getOrderings()).thenReturn(Arrays.asList());

    // Act & Assert
    assertThatCode(
            () ->
                rdbEngineDb2.throwIfCrossPartitionScanOrderingOnBlobColumnNotSupported(
                    scanAll, metadata))
        .doesNotThrowAnyException();
  }

  @Test
  public void
      throwIfCrossPartitionScanOrderingOnBlobColumnNotSupported_WithMultipleBlobOrderings_ShouldThrowForFirst() {
    // Arrange
    Scan.Ordering blobOrdering1 = Scan.Ordering.asc("blob_column1");
    Scan.Ordering blobOrdering2 = Scan.Ordering.desc("blob_column2");

    when(scanAll.getOrderings()).thenReturn(Arrays.asList(blobOrdering1, blobOrdering2));
    when(metadata.getColumnDataType("blob_column1")).thenReturn(DataType.BLOB);
    when(metadata.getColumnDataType("blob_column2")).thenReturn(DataType.BLOB);

    // Act & Assert
    assertThatThrownBy(
            () ->
                rdbEngineDb2.throwIfCrossPartitionScanOrderingOnBlobColumnNotSupported(
                    scanAll, metadata))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("blob_column1");
  }

  @Test
  void getBinaryTextCollationClause_ShouldReturnEmpty() {
    // Arrange
    RdbEngineStrategy strategy = rdbEngineDb2;

    // Act
    String clause = strategy.getBinaryTextCollationClause();

    // Assert
    assertThat(clause).isEqualTo("");
  }

  @Test
  void getCollationClause_ShouldReturnEmpty() {
    // Arrange
    TextColumnCollation collation = new TextColumnCollation("IDENTITY", "utf-8");

    // Act
    String clause = rdbEngineDb2.getCollationClause(collation);

    // Assert
    assertThat(clause).isEmpty();
  }

  @Test
  void classify_IdentityOnLowerCaseUtf8_ShouldReturnCodePointOrder() {
    // Arrange
    TextColumnCollation collation = new TextColumnCollation("IDENTITY", "utf-8");

    // Act
    TextColumnCollationKind actual = rdbEngineDb2.classify(collation);

    // Assert
    assertThat(actual).isEqualTo(TextColumnCollationKind.CODE_POINT_ORDER);
  }

  @Test
  void classify_UcaCollation_ShouldReturnOtherOrder() {
    // Arrange
    TextColumnCollation collation = new TextColumnCollation("UCA400_NO", "utf-8");

    // Act
    TextColumnCollationKind actual = rdbEngineDb2.classify(collation);

    // Assert
    assertThat(actual).isEqualTo(TextColumnCollationKind.OTHER_ORDER);
  }

  @Test
  void classify_Iso88591_ShouldReturnPartialCharacterSet() {
    // Arrange
    TextColumnCollation collation = new TextColumnCollation("IDENTITY", "iso8859-1");

    // Act
    TextColumnCollationKind actual = rdbEngineDb2.classify(collation);

    // Assert
    assertThat(actual).isEqualTo(TextColumnCollationKind.PARTIAL_CHARACTER_SET);
  }

  @Test
  void classify_Identity16Bit_ShouldReturnOtherOrder() {
    // Arrange
    TextColumnCollation collation = new TextColumnCollation("IDENTITY_16BIT", "UTF-8");

    // Act
    TextColumnCollationKind actual = rdbEngineDb2.classify(collation);

    // Assert
    assertThat(actual).isEqualTo(TextColumnCollationKind.OTHER_ORDER);
  }

  @Test
  void classify_Unknown_ShouldReturnOtherOrder() {
    // Arrange
    TextColumnCollation collation = new TextColumnCollation("UNKNOWN", "UTF-8");

    // Act
    TextColumnCollationKind actual = rdbEngineDb2.classify(collation);

    // Assert
    assertThat(actual).isEqualTo(TextColumnCollationKind.OTHER_ORDER);
  }

  private static Connection connectionWithDatabaseSettings(String... namesAndValues)
      throws SQLException {
    Connection connection = mock(Connection.class);
    Statement statement = mock(Statement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(connection.createStatement()).thenReturn(statement);
    when(statement.executeQuery(
            "SELECT NAME, VALUE FROM SYSIBMADM.DBCFG WHERE NAME IN ('codeset', 'db_collname')"))
        .thenReturn(resultSet);
    int rows = namesAndValues.length / 2;
    Boolean[] next = new Boolean[rows];
    String[] names = new String[rows];
    String[] values = new String[rows];
    for (int i = 0; i < rows; i++) {
      next[i] = i < rows - 1;
      names[i] = namesAndValues[2 * i];
      values[i] = namesAndValues[2 * i + 1];
    }
    when(resultSet.next()).thenReturn(true, next);
    when(resultSet.getString(1)).thenReturn(names[0], Arrays.copyOfRange(names, 1, rows));
    when(resultSet.getString(2)).thenReturn(values[0], Arrays.copyOfRange(values, 1, rows));
    return connection;
  }

  @Test
  void getDatabaseTextIssues_Utf8AndIdentity_ShouldReturnEmpty() throws SQLException {
    // Arrange
    Connection connection =
        connectionWithDatabaseSettings("codeset", "UTF-8", "db_collname", "IDENTITY");

    // Act
    List<DatabaseTextIssue> actual = rdbEngineDb2.getDatabaseTextIssues(connection);

    // Assert
    assertThat(actual).isEmpty();
  }

  @Test
  void getDatabaseTextIssues_UcaCollation_ShouldReturnNonBinaryCollation() throws SQLException {
    // Arrange
    Connection connection = connectionWithDatabaseSettings("db_collname", "UCA400_NO");

    // Act
    List<DatabaseTextIssue> actual = rdbEngineDb2.getDatabaseTextIssues(connection);

    // Assert
    assertThat(actual)
        .containsExactly(
            new DatabaseTextIssue("UCA400_NO", DatabaseTextIssue.Kind.NON_BINARY_COLLATION));
  }

  @Test
  void getDatabaseTextIssues_CollationNotReadable_ShouldReturnEmpty() throws SQLException {
    // Arrange
    Connection connection = connectionWithDatabaseSettings("codeset", "UTF-8");

    // Act
    List<DatabaseTextIssue> actual = rdbEngineDb2.getDatabaseTextIssues(connection);

    // Assert
    assertThat(actual).isEmpty();
  }

  @Test
  void getDatabaseTextIssues_Iso88591_ShouldReturnPartialCharacterSet() throws SQLException {
    // Arrange
    Connection connection = connectionWithDatabaseSettings("codeset", "ISO8859-1");

    // Act
    List<DatabaseTextIssue> actual = rdbEngineDb2.getDatabaseTextIssues(connection);

    // Assert
    assertThat(actual)
        .containsExactly(
            new DatabaseTextIssue("ISO8859-1", DatabaseTextIssue.Kind.PARTIAL_CHARACTER_SET));
  }

  @Test
  void getDatabaseTextIssues_Iso88591AndUcaCollation_ShouldReturnBothFromOneQuery()
      throws SQLException {
    // Arrange
    Connection connection =
        connectionWithDatabaseSettings("codeset", "ISO8859-1", "db_collname", "UCA400_NO");

    // Act
    List<DatabaseTextIssue> actual = rdbEngineDb2.getDatabaseTextIssues(connection);

    // Assert
    assertThat(actual)
        .containsExactly(
            new DatabaseTextIssue("ISO8859-1", DatabaseTextIssue.Kind.PARTIAL_CHARACTER_SET),
            new DatabaseTextIssue("UCA400_NO", DatabaseTextIssue.Kind.NON_BINARY_COLLATION));
    verify(connection, times(1)).createStatement();
  }

  @Test
  public void isDuplicateKeyError_WithDuplicateKeyErrorInBatch_ShouldReturnTrue() {
    // Arrange
    SQLException e = prepareBatchException(new SQLException("duplicate key", "23505", -803));

    // Act Assert
    assertThat(rdbEngineDb2.isDuplicateKeyError(e)).isTrue();
    assertThat(rdbEngineDb2.isConflict(e)).isFalse();
  }

  @Test
  public void isConflict_WithDeadlockErrorInBatch_ShouldReturnTrue() {
    // Arrange
    SQLException e = prepareBatchException(new SQLException("deadlock", "40001", -911));

    // Act Assert
    assertThat(rdbEngineDb2.isConflict(e)).isTrue();
    assertThat(rdbEngineDb2.isDuplicateKeyError(e)).isFalse();
  }

  private SQLException prepareBatchException(SQLException cause) {
    // The driver reports the failure of a batch with its own error code and chains the errors of
    // the statements to it
    BatchUpdateException e = new BatchUpdateException("batch failure", null, -4229, new int[0]);
    e.setNextException(cause);
    return e;
  }
}

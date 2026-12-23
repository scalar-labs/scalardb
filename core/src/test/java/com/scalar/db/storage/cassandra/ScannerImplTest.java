package com.scalar.db.storage.cassandra;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.ReadTimeoutException;
import com.scalar.db.api.Result;
import com.scalar.db.common.CoreError;
import com.scalar.db.exception.storage.ExecutionException;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

class ScannerImplTest {

  @Mock private ResultSet resultSet;
  @Mock private ResultInterpreter resultInterpreter;
  @Mock private Row row1;
  @Mock private Row row2;
  @Mock private Result result1;
  @Mock private Result result2;

  @BeforeEach
  void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();

    when(resultInterpreter.interpret(row1)).thenReturn(result1);
    when(resultInterpreter.interpret(row2)).thenReturn(result2);
  }

  @Test
  void one_WithRows_ShouldReturnResultsInOrder() throws Exception {
    // Arrange
    when(resultSet.one()).thenReturn(row1, row2, null);
    ScannerImpl scanner = new ScannerImpl(resultSet, resultInterpreter);

    // Act
    Optional<Result> actual1 = scanner.one();
    Optional<Result> actual2 = scanner.one();
    Optional<Result> actual3 = scanner.one();

    // Assert
    assertThat(actual1).contains(result1);
    assertThat(actual2).contains(result2);
    assertThat(actual3).isEmpty();
  }

  @Test
  void all_WithRows_ShouldReturnAllResults() throws Exception {
    // Arrange
    when(resultSet.one()).thenReturn(row1, row2, null);
    ScannerImpl scanner = new ScannerImpl(resultSet, resultInterpreter);

    // Act
    List<Result> actual = scanner.all();

    // Assert
    assertThat(actual).containsExactly(result1, result2);
  }

  @Test
  void oneAndAll_WithRows_ShouldReturnAllResults() throws Exception {
    // Arrange
    when(resultSet.one()).thenReturn(row1, row2, null);
    ScannerImpl scanner = new ScannerImpl(resultSet, resultInterpreter);

    // Act
    Optional<Result> actualOne = scanner.one();
    List<Result> actualAll = scanner.all();

    // Assert
    assertThat(actualOne).contains(result1);
    assertThat(actualAll).containsExactly(result2);
  }

  @Test
  void one_WhenFetchingNextPageThrowsDriverException_ShouldThrowExecutionException()
      throws Exception {
    // Arrange
    // The rows are fetched lazily page by page, so ResultSet.one() can throw a DriverException
    // while fetching the next page
    ReadTimeoutException toThrow = new ReadTimeoutException(ConsistencyLevel.QUORUM, 1, 2, true);
    when(resultSet.one()).thenReturn(row1).thenThrow(toThrow);
    ScannerImpl scanner = new ScannerImpl(resultSet, resultInterpreter);

    // Act
    Optional<Result> actual = scanner.one();

    // Assert
    assertThat(actual).contains(result1);
    assertThatThrownBy(scanner::one)
        .isInstanceOf(ExecutionException.class)
        .hasMessage(
            CoreError.CASSANDRA_ERROR_OCCURRED_IN_SELECTION.buildMessage(toThrow.getMessage()))
        .hasCause(toThrow);
  }

  @Test
  void all_WhenFetchingNextPageThrowsDriverException_ShouldThrowExecutionException() {
    // Arrange
    ReadTimeoutException toThrow = new ReadTimeoutException(ConsistencyLevel.QUORUM, 1, 2, true);
    when(resultSet.one()).thenReturn(row1).thenThrow(toThrow);
    ScannerImpl scanner = new ScannerImpl(resultSet, resultInterpreter);

    // Act Assert
    assertThatThrownBy(scanner::all)
        .isInstanceOf(ExecutionException.class)
        .hasMessage(
            CoreError.CASSANDRA_ERROR_OCCURRED_IN_SELECTION.buildMessage(toThrow.getMessage()))
        .hasCause(toThrow);
  }
}

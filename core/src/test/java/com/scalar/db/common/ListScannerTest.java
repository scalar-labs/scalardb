package com.scalar.db.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.scalar.db.api.Result;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import org.junit.jupiter.api.Test;

class ListScannerTest {

  @Test
  void one_ResultsGiven_ShouldReturnThemInOrderAndThenEmpty() {
    // Arrange
    Result result1 = mock(Result.class);
    Result result2 = mock(Result.class);
    ListScanner scanner = new ListScanner(Arrays.asList(result1, result2));

    // Act Assert
    assertThat(scanner.one()).containsSame(result1);
    assertThat(scanner.one()).containsSame(result2);
    assertThat(scanner.one()).isEmpty();
  }

  @Test
  void all_AfterOne_ShouldReturnRemainingResults() {
    // Arrange
    Result result1 = mock(Result.class);
    Result result2 = mock(Result.class);
    Result result3 = mock(Result.class);
    ListScanner scanner = new ListScanner(Arrays.asList(result1, result2, result3));
    scanner.one();

    // Act Assert
    assertThat(scanner.all()).containsExactly(result2, result3);
    assertThat(scanner.all()).isEmpty();
  }

  @Test
  void iterator_ResultsGiven_ShouldIterateThemInOrder() {
    // Arrange
    Result result1 = mock(Result.class);
    Result result2 = mock(Result.class);
    ListScanner scanner = new ListScanner(Arrays.asList(result1, result2));

    // Act
    Iterator<Result> iterator = scanner.iterator();

    // Assert
    assertThat(iterator.next()).isSameAs(result1);
    assertThat(iterator.next()).isSameAs(result2);
    assertThat(iterator.hasNext()).isFalse();
  }

  @Test
  void one_NoResultsGiven_ShouldReturnEmpty() {
    // Arrange
    ListScanner scanner = new ListScanner(Collections.emptyList());

    // Act Assert
    assertThat(scanner.one()).isEmpty();
    assertThat(scanner.all()).isEmpty();
  }
}

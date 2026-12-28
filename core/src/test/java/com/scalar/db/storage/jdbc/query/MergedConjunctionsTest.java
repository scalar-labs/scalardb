package com.scalar.db.storage.jdbc.query;

import static com.scalar.db.api.ConditionBuilder.column;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.Selection.Conjunction;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.DoubleColumn;
import com.scalar.db.io.IntColumn;
import com.scalar.db.storage.jdbc.RdbEngineStrategy;
import com.scalar.db.util.ScalarDbUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MergedConjunctionsTest {

  private static final ConditionalExpression A1 = column("a").isEqualToInt(1);
  private static final ConditionalExpression A2 = column("a").isEqualToInt(2);
  private static final ConditionalExpression A3 = column("a").isEqualToInt(3);
  private static final ConditionalExpression B1 = column("b").isEqualToInt(1);
  private static final ConditionalExpression B2 = column("b").isEqualToInt(2);
  private static final ConditionalExpression D1 = column("d").isEqualToDouble(1);
  private static final ConditionalExpression D2 = column("d").isEqualToDouble(2);
  private static final ConditionalExpression Q_LT_1 = column("q").isLessThanInt(1);
  private static final ConditionalExpression Q_LT_2 = column("q").isLessThanInt(2);
  private static final ConditionalExpression R_LT_1 = column("r").isLessThanInt(1);

  private RdbEngineStrategy rdbEngine;

  @BeforeEach
  void setUp() {
    rdbEngine = mock(RdbEngineStrategy.class);
    when(rdbEngine.supportsComparisonWithArray(DataType.INT)).thenReturn(true);
  }

  @Test
  void of_ValuesOfOneColumnGiven_ShouldMergeThem() {
    // Act
    MergedConjunctions actual = merge(Conjunction.of(A1), Conjunction.of(A2), Conjunction.of(A3));

    // Assert
    assertThat(actual.getCommonConditions()).containsExactly(ImmutableSet.of(A1, A2, A3));
    assertThat(actual.getDisjuncts()).isEmpty();
  }

  @Test
  void of_ValuesOfOneColumnWithDifferentConditionsGiven_ShouldMakeThemCommon() {
    // Act
    MergedConjunctions actual =
        merge(
            Conjunction.of(B1, A1, Q_LT_1),
            Conjunction.of(B1, A2, Q_LT_1),
            Conjunction.of(B1, A1, R_LT_1),
            Conjunction.of(B1, A2, R_LT_1));

    // Assert
    assertThat(actual.getCommonConditions())
        .containsExactly(ImmutableSet.of(B1), ImmutableSet.of(A1, A2));
    assertThat(actual.getDisjuncts())
        .containsExactly(
            ImmutableList.of(ImmutableSet.of(Q_LT_1)), ImmutableList.of(ImmutableSet.of(R_LT_1)));
  }

  @Test
  void of_ValuesOfDifferentColumnsGiven_ShouldMergeThemPerColumn() {
    // Act
    MergedConjunctions actual =
        merge(
            Conjunction.of(A1, Q_LT_1),
            Conjunction.of(A2, Q_LT_1),
            Conjunction.of(B1, R_LT_1),
            Conjunction.of(B2, R_LT_1));

    // Assert
    assertThat(actual.getCommonConditions()).isEmpty();
    assertThat(actual.getDisjuncts())
        .containsExactly(
            ImmutableList.of(ImmutableSet.of(A1, A2), ImmutableSet.of(Q_LT_1)),
            ImmutableList.of(ImmutableSet.of(B1, B2), ImmutableSet.of(R_LT_1)));
  }

  @Test
  void of_AllCombinationsOfValuesOfTwoColumnsGiven_ShouldMergeBoth() {
    // Act
    MergedConjunctions actual =
        merge(
            Conjunction.of(A1, B1),
            Conjunction.of(A1, B2),
            Conjunction.of(A2, B1),
            Conjunction.of(A2, B2));

    // Assert
    assertThat(actual.getCommonConditions())
        .containsExactly(ImmutableSet.of(A1, A2), ImmutableSet.of(B1, B2));
    assertThat(actual.getDisjuncts()).isEmpty();
  }

  @Test
  void of_SomeConjunctionsNotMergeable_ShouldMergeOnlyOthers() {
    // Act
    MergedConjunctions actual =
        merge(
            Conjunction.of(A1),
            Conjunction.of(D1, Q_LT_1),
            Conjunction.of(A2),
            Conjunction.of(D2, Q_LT_1));

    // Assert
    assertThat(actual.getCommonConditions()).isEmpty();
    assertThat(actual.getDisjuncts())
        .containsExactly(
            ImmutableList.of(ImmutableSet.of(A1, A2)),
            ImmutableList.of(ImmutableSet.of(D1), ImmutableSet.of(Q_LT_1)),
            ImmutableList.of(ImmutableSet.of(D2), ImmutableSet.of(Q_LT_1)));
  }

  @Test
  void of_DisjunctWithOnlyCommonConditions_ShouldHaveNoDisjuncts() {
    // Act
    MergedConjunctions actual =
        merge(
            Conjunction.of(A1),
            Conjunction.of(A2),
            Conjunction.of(A1, Q_LT_1),
            Conjunction.of(A2, Q_LT_1));

    // Assert
    assertThat(actual.getCommonConditions()).containsExactly(ImmutableSet.of(A1, A2));
    assertThat(actual.getDisjuncts()).isEmpty();
  }

  @Test
  void of_SomeCombinationsOfValuesMissing_ShouldNotMerge() {
    assertNotMerged(Conjunction.of(A1, B1), Conjunction.of(A2, B2));
    assertNotMerged(Conjunction.of(A1, B1), Conjunction.of(A1, B2), Conjunction.of(A2, B1));
  }

  @Test
  void of_OtherConditionsWithDifferentValues_ShouldNotMerge() {
    assertNotMerged(Conjunction.of(Q_LT_1), Conjunction.of(Q_LT_2));
    assertNotMerged(Conjunction.of(A1, Q_LT_1), Conjunction.of(A2, Q_LT_2));
    assertNotMerged(
        Conjunction.of(A1, Q_LT_1),
        Conjunction.of(A1, Q_LT_2),
        Conjunction.of(A2, Q_LT_1),
        Conjunction.of(A2, Q_LT_2));
    assertNotMerged(
        Conjunction.of(column("a").isNotEqualToInt(1)),
        Conjunction.of(column("a").isNotEqualToInt(2)));
  }

  @Test
  void of_DataTypeNotSupported_ShouldNotMerge() {
    assertNotMerged(Conjunction.of(D1), Conjunction.of(D2));
  }

  @Test
  void of_DataTypeSupportedOnlyWithList_ShouldMergeThem() {
    // Arrange
    when(rdbEngine.supportsComparisonWithList(DataType.DOUBLE)).thenReturn(true);

    // Act
    MergedConjunctions actual = merge(Conjunction.of(D1), Conjunction.of(D2));

    // Assert
    assertThat(actual.getCommonConditions()).containsExactly(ImmutableSet.of(D1, D2));
    assertThat(actual.getDisjuncts()).isEmpty();
  }

  @Test
  void of_ConjunctionWithSeveralEqualityConditionsOnSameColumn_ShouldNotMerge() {
    // A record can't match a = 1 AND a = 2, so these are not alternatives
    assertNotMerged(Conjunction.of(A1), Conjunction.of(A1, A2));
    assertNotMerged(Conjunction.of(A1, A2), Conjunction.of(A1, A3), Conjunction.of(A2, A3));
  }

  @Test
  void of_NoOrOneConjunctionGiven_ShouldNotMerge() {
    assertNotMerged();
    assertNotMerged(Conjunction.of(A1, Q_LT_1));
  }

  @Test
  void of_RandomConjunctionsGiven_ShouldMatchSameRecords() {
    // Arrange
    Random random = new Random(0);
    List<Map<String, Column<?>>> records = createRecords();
    int numMerged = 0;

    for (int i = 0; i < 3000; i++) {
      Set<Conjunction> conjunctions = createRandomConjunctions(random);

      // Act
      MergedConjunctions actual = MergedConjunctions.of(conjunctions, rdbEngine);

      // Assert
      for (Map<String, Column<?>> record : records) {
        assertThat(matches(record, actual))
            .describedAs("conjunctions: %s, record: %s", conjunctions, record)
            .isEqualTo(ScalarDbUtils.columnsMatchAnyOfConjunctions(record, conjunctions));
      }
      if (!isNotMerged(actual, conjunctions)) {
        numMerged++;
      }
    }
    assertThat(numMerged).isGreaterThan(500).isLessThan(2500);
  }

  private MergedConjunctions merge(Conjunction... conjunctions) {
    return MergedConjunctions.of(new LinkedHashSet<>(Arrays.asList(conjunctions)), rdbEngine);
  }

  private void assertNotMerged(Conjunction... conjunctions) {
    assertThat(isNotMerged(merge(conjunctions), new LinkedHashSet<>(Arrays.asList(conjunctions))))
        .isTrue();
  }

  private static boolean isNotMerged(MergedConjunctions actual, Set<Conjunction> conjunctions) {
    return actual.getCommonConditions().isEmpty()
        && actual
            .getDisjuncts()
            .equals(
                conjunctions.stream()
                    .map(
                        c ->
                            c.getConditions().stream()
                                .map(Collections::singleton)
                                .collect(Collectors.toList()))
                    .collect(Collectors.toList()));
  }

  private static Set<Conjunction> createRandomConjunctions(Random random) {
    List<Set<ConditionalExpression>> valuesOfA = powerSet(A1, A2, A3);
    List<Set<ConditionalExpression>> valuesOfB = powerSet(B1, B2);
    List<Set<ConditionalExpression>> valuesOfD = powerSet(D1, D2);
    List<Set<ConditionalExpression>> others =
        ImmutableList.of(
            ImmutableSet.of(),
            ImmutableSet.of(Q_LT_1),
            ImmutableSet.of(Q_LT_2),
            ImmutableSet.of(column("q").isNullInt()),
            ImmutableSet.of(column("a").isGreaterThanInt(1), Q_LT_2));

    List<Conjunction> conjunctions = new ArrayList<>();
    for (int i = 0; i <= random.nextInt(3); i++) {
      // Add all the combinations of some conditions
      List<Set<ConditionalExpression>> factors = new ArrayList<>();
      factors.add(valuesOfA.get(random.nextInt(valuesOfA.size())));
      if (random.nextInt(3) == 0) {
        factors.add(valuesOfB.get(random.nextInt(valuesOfB.size())));
      }
      if (random.nextInt(5) == 0) {
        factors.add(valuesOfD.get(random.nextInt(valuesOfD.size())));
      }
      Set<ConditionalExpression> other = others.get(random.nextInt(others.size()));
      Sets.cartesianProduct(factors)
          .forEach(
              c -> conjunctions.add(Conjunction.of(Sets.union(ImmutableSet.copyOf(c), other))));
    }
    Collections.shuffle(conjunctions, random);
    if (conjunctions.size() > 1 && random.nextInt(3) == 0) {
      conjunctions.remove(0);
    }
    return new LinkedHashSet<>(conjunctions);
  }

  private static List<Set<ConditionalExpression>> powerSet(ConditionalExpression... conditions) {
    return Sets.powerSet(ImmutableSet.copyOf(conditions)).stream()
        .filter(s -> !s.isEmpty())
        .collect(Collectors.toList());
  }

  private static List<Map<String, Column<?>>> createRecords() {
    List<Map<String, Column<?>>> records = new ArrayList<>();
    for (int a = 0; a <= 3; a++) {
      for (int b = 0; b <= 2; b++) {
        for (int d = 0; d <= 2; d++) {
          for (int q = 0; q <= 2; q++) {
            // Use NULL instead of 0, except for q, for which NULL replaces 2 because only 0 matches
            // q < 1
            records.add(
                ImmutableMap.of(
                    "a", a == 0 ? IntColumn.ofNull("a") : IntColumn.of("a", a),
                    "b", b == 0 ? IntColumn.ofNull("b") : IntColumn.of("b", b),
                    "d", d == 0 ? DoubleColumn.ofNull("d") : DoubleColumn.of("d", d),
                    "q", q == 2 ? IntColumn.ofNull("q") : IntColumn.of("q", q)));
          }
        }
      }
    }
    return records;
  }

  private static boolean matches(Map<String, Column<?>> record, MergedConjunctions conjunctions) {
    return matchesAll(record, conjunctions.getCommonConditions())
        && (conjunctions.getDisjuncts().isEmpty()
            || conjunctions.getDisjuncts().stream().anyMatch(d -> matchesAll(record, d)));
  }

  private static boolean matchesAll(
      Map<String, Column<?>> record, List<Set<ConditionalExpression>> conditions) {
    return conditions.stream()
        .allMatch(
            alternatives ->
                ScalarDbUtils.columnsMatchAnyOfConjunctions(
                    record,
                    alternatives.stream().map(Conjunction::of).collect(Collectors.toSet())));
  }
}

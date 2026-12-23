package com.scalar.db.storage.jdbc.query;

import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.ConditionalExpression.Operator;
import com.scalar.db.api.Selection.Conjunction;
import com.scalar.db.io.DataType;
import com.scalar.db.storage.jdbc.RdbEngineStrategy;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.concurrent.Immutable;

/**
 * The conjunctions of a selection, with the equality conditions that differ only in their values
 * merged where the database can compare a column with an array or a list of the values. The merged
 * form matches the same records. For example:
 *
 * <pre>
 *   {@code (c = 1 AND v < 10) OR (c = 2 AND v < 10) OR (c = 1 AND w < 10) OR (c = 2 AND w < 10)}
 * </pre>
 *
 * becomes:
 *
 * <pre>
 *   {@code c = ANY(1, 2) AND (v < 10 OR w < 10)}
 * </pre>
 *
 * <p>A condition is represented by a set of its alternatives. A set of one is the condition itself,
 * and a larger one is the equality conditions on a column of which a record has to match any.
 *
 * <p>A record has to match all the common conditions and, if there are disjuncts, all the
 * conditions of at least one of them. When nothing is merged, there are no common conditions, and
 * the disjuncts are the conjunctions as they are.
 */
@Immutable
final class MergedConjunctions {

  private final List<Set<ConditionalExpression>> commonConditions;
  private final List<List<Set<ConditionalExpression>>> disjuncts;

  private MergedConjunctions(
      List<Set<ConditionalExpression>> commonConditions,
      List<List<Set<ConditionalExpression>>> disjuncts) {
    this.commonConditions = Collections.unmodifiableList(commonConditions);
    this.disjuncts = Collections.unmodifiableList(disjuncts);
  }

  List<Set<ConditionalExpression>> getCommonConditions() {
    return commonConditions;
  }

  List<List<Set<ConditionalExpression>>> getDisjuncts() {
    return disjuncts;
  }

  static MergedConjunctions of(Set<Conjunction> conjunctions, RdbEngineStrategy rdbEngine) {
    // Group the conjunctions by their columns and operators, and merge each group as a whole or not
    // at all. Merging some of the conjunctions depending on their values would produce different
    // statements for selections that differ only in the values
    Map<Set<Entry<String, Operator>>, List<Conjunction>> conjunctionsByShape =
        new LinkedHashMap<>();
    for (Conjunction conjunction : conjunctions) {
      conjunctionsByShape
          .computeIfAbsent(getShape(conjunction), s -> new ArrayList<>())
          .add(conjunction);
    }

    List<List<Set<ConditionalExpression>>> disjuncts = new ArrayList<>();
    boolean merged = false;
    for (List<Conjunction> sameShapeConjunctions : conjunctionsByShape.values()) {
      Optional<List<Set<ConditionalExpression>>> disjunct = merge(sameShapeConjunctions, rdbEngine);
      if (disjunct.isPresent()) {
        disjuncts.add(disjunct.get());
        merged = true;
      } else {
        sameShapeConjunctions.forEach(c -> disjuncts.add(toDisjunct(c)));
      }
    }

    if (!merged) {
      return new MergedConjunctions(
          Collections.emptyList(),
          conjunctions.stream().map(MergedConjunctions::toDisjunct).collect(Collectors.toList()));
    }

    List<Set<ConditionalExpression>> commonConditions = new ArrayList<>(disjuncts.get(0));
    disjuncts.forEach(commonConditions::retainAll);
    disjuncts.forEach(d -> d.removeAll(commonConditions));
    if (disjuncts.stream().anyMatch(List::isEmpty)) {
      // A record that matches the common conditions matches this disjunct
      disjuncts.clear();
    }
    return new MergedConjunctions(commonConditions, disjuncts);
  }

  /**
   * Merges the given conjunctions, which have the same columns and operators, into one. They can be
   * merged only when they are all the combinations of the values of the equality conditions, and
   * their other conditions are the same.
   *
   * @param conjunctions the conjunctions to merge
   * @param rdbEngine the RDB engine
   * @return the conditions of the merged conjunction, or empty if the conjunctions can't be merged
   */
  private static Optional<List<Set<ConditionalExpression>>> merge(
      List<Conjunction> conjunctions, RdbEngineStrategy rdbEngine) {
    if (conjunctions.size() == 1) {
      return Optional.empty();
    }

    Map<Entry<String, Operator>, Set<ConditionalExpression>> alternatives = new LinkedHashMap<>();
    for (Conjunction conjunction : conjunctions) {
      for (ConditionalExpression condition : conjunction.getConditions()) {
        alternatives
            .computeIfAbsent(getShape(condition), s -> new LinkedHashSet<>())
            .add(condition);
      }
      if (conjunction.getConditions().size() != alternatives.size()) {
        // The conjunction has several conditions with the same column and operator. They are not
        // alternatives, since a record has to match all of them
        return Optional.empty();
      }
    }

    long combinations = 1;
    for (Set<ConditionalExpression> conditions : alternatives.values()) {
      if (conditions.size() > 1 && !isMergeable(conditions.iterator().next(), rdbEngine)) {
        return Optional.empty();
      }
      combinations *= conditions.size();
      if (combinations > conjunctions.size()) {
        // The conjunctions are distinct, so some of the combinations are missing
        return Optional.empty();
      }
    }
    return Optional.of(new ArrayList<>(alternatives.values()));
  }

  private static boolean isMergeable(ConditionalExpression condition, RdbEngineStrategy rdbEngine) {
    DataType dataType = condition.getColumn().getDataType();
    return condition.getOperator() == Operator.EQ
        && (rdbEngine.supportsComparisonWithArray(dataType)
            || rdbEngine.supportsComparisonWithList(dataType));
  }

  private static Set<Entry<String, Operator>> getShape(Conjunction conjunction) {
    return conjunction.getConditions().stream()
        .map(MergedConjunctions::getShape)
        .collect(Collectors.toSet());
  }

  private static Entry<String, Operator> getShape(ConditionalExpression condition) {
    return new SimpleImmutableEntry<>(condition.getColumn().getName(), condition.getOperator());
  }

  private static List<Set<ConditionalExpression>> toDisjunct(Conjunction conjunction) {
    return conjunction.getConditions().stream()
        .map(Collections::singleton)
        .collect(Collectors.toCollection(ArrayList::new));
  }
}

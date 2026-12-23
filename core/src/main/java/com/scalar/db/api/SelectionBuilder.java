package com.scalar.db.api;

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.scalar.db.api.Selection.Conjunction;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

abstract class SelectionBuilder {

  static class Where {

    @Nullable ConditionalExpression condition;

    // Keep the order in which the conditions are specified, so that selections that differ only in
    // the values in their conditions return the conditions in the same order. A storage that
    // converts the conditions to a statement can then reuse the statement. A hash set would order
    // them depending on the values
    final Set<Set<ConditionalExpression>> conjunctions = new LinkedHashSet<>();
    final Set<Set<ConditionalExpression>> disjunctions = new LinkedHashSet<>();

    Where(ConditionalExpression condition) {
      this.condition = condition;
    }

    void and(ConditionalExpression condition) {
      checkNotNull(condition);
      if (this.condition != null) {
        disjunctions.add(ImmutableSet.of(this.condition));
        this.condition = null;
      }
      disjunctions.add(ImmutableSet.of(condition));
    }

    void and(OrConditionSet orConditionSet) {
      checkNotNull(orConditionSet);
      if (this.condition != null) {
        disjunctions.add(ImmutableSet.of(this.condition));
        this.condition = null;
      }
      disjunctions.add(orConditionSet.getConditions());
    }

    void and(Set<OrConditionSet> orConditionSets) {
      disjunctions.addAll(
          orConditionSets.stream()
              .map(OrConditionSet::getConditions)
              .collect(Collectors.toCollection(LinkedHashSet::new)));
    }

    void or(ConditionalExpression condition) {
      if (this.condition != null) {
        conjunctions.add(ImmutableSet.of(this.condition));
        this.condition = null;
      }
      conjunctions.add(ImmutableSet.of(condition));
    }

    void or(AndConditionSet andConditionSet) {
      if (this.condition != null) {
        conjunctions.add(ImmutableSet.of(this.condition));
        this.condition = null;
      }
      conjunctions.add(andConditionSet.getConditions());
    }

    void or(Set<AndConditionSet> andConditionSets) {
      conjunctions.addAll(
          andConditionSets.stream()
              .map(AndConditionSet::getConditions)
              .collect(Collectors.toCollection(LinkedHashSet::new)));
    }
  }

  static ImmutableSet<Conjunction> getConjunctions(Where where) {
    if (where.condition != null) {
      assert where.conjunctions.isEmpty() && where.disjunctions.isEmpty();
      return ImmutableSet.of(Conjunction.of(where.condition));
    } else if (where.conjunctions.isEmpty()) {
      if (where.disjunctions.stream().allMatch(conditions -> conditions.size() == 1)) {
        // The conditions are connected only with AND, so they make up a single conjunction
        ImmutableSet.Builder<ConditionalExpression> builder = ImmutableSet.builder();
        where.disjunctions.forEach(builder::addAll);
        ImmutableSet<ConditionalExpression> conditions = builder.build();
        return conditions.isEmpty()
            ? ImmutableSet.of()
            : ImmutableSet.of(Conjunction.of(conditions));
      }
      return Sets.cartesianProduct(new ArrayList<>(where.disjunctions)).stream()
          .filter(conditions -> !conditions.isEmpty())
          .map(Conjunction::of)
          .collect(ImmutableSet.toImmutableSet());
    } else {
      return where.conjunctions.stream()
          .filter(conditions -> !conditions.isEmpty())
          .map(Conjunction::of)
          .collect(ImmutableSet.toImmutableSet());
    }
  }
}

package com.scalar.db.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.scalar.db.api.Selection.Conjunction;
import com.scalar.db.io.Key;
import java.util.Arrays;
import java.util.Collections;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class GetBuilderTest {
  private static final String NAMESPACE_1 = "namespace1";
  private static final String NAMESPACE_2 = "namespace2";

  private static final String TABLE_1 = "table1";
  private static final String TABLE_2 = "table2";
  @Mock private Key partitionKey1;
  @Mock private Key partitionKey2;
  @Mock private Key clusteringKey1;
  @Mock private Key clusteringKey2;
  @Mock private Key indexKey1;
  @Mock private Key indexKey2;
  @Mock private ConditionalExpression condition;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
  }

  @Test
  public void buildGet_WithMandatoryParameters_ShouldBuildGetWithMandatoryParameters() {
    // Arrange Act
    Get actual = Get.newBuilder().table(TABLE_1).partitionKey(partitionKey1).build();

    // Assert
    assertThat(actual)
        .isEqualTo(
            new Get(
                null,
                TABLE_1,
                partitionKey1,
                null,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void buildGet_WithClusteringKey_ShouldBuildGetWithClusteringKey() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                clusteringKey1,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void
      buildGet_WithAllParametersExceptForConjunctions_ShouldBuildGetWithAllParametersExceptForConjunctions() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .consistency(Consistency.EVENTUAL)
            .projection("c1")
            .projection("c2")
            .projections(Arrays.asList("c3", "c4"))
            .projections("c5", "c6")
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .readTag("policyName1", "readTag")
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                clusteringKey1,
                Consistency.EVENTUAL,
                ImmutableMap.of(
                    "a1",
                    "v1",
                    "a2",
                    "v2",
                    "a3",
                    "v3",
                    AbacOperationAttributes.READ_TAG_PREFIX + "policyName1",
                    "readTag"),
                Arrays.asList("c1", "c2", "c3", "c4", "c5", "c6"),
                ImmutableSet.of()));
  }

  @Test
  public void buildGet_BuilderReusedAfterBuild_ShouldNotChangeBuiltGet() {
    // Arrange
    GetBuilder.BuildableGetWithPartitionKey builder =
        Get.newBuilder().table(TABLE_1).partitionKey(partitionKey1);
    builder.projection("c1");

    // Act
    Get get1 = builder.build();
    Get get2 = builder.projection("c2").build();

    // Assert
    assertThat(get1.getProjections()).containsExactly("c1");
    assertThat(get2.getProjections()).containsExactly("c1", "c2");
  }

  @Test
  public void buildGet_WithAttributesSpecifiedBeforeWhere_ShouldBuildGetWithAttributes() {
    // Arrange Act
    Get actual =
        Get.newBuilder()
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2"))
            .where(ConditionBuilder.column("c1").isEqualToInt(1))
            .and(ConditionBuilder.column("c2").isEqualToInt(2))
            .build();

    // Assert
    assertThat(actual.getAttributes()).isEqualTo(ImmutableMap.of("a1", "v1", "a2", "v2"));
  }

  @Test
  public void buildGet_WithConjunctiveNormalForm_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get1 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .clusteringKey(clusteringKey1)
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .build();
    Get get2 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .build();
    Get get3 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .consistency(Consistency.EVENTUAL)
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .build();
    Get get4 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .build();

    // Assert
    Get expected =
        new Get(
            NAMESPACE_1,
            TABLE_1,
            partitionKey1,
            clusteringKey1,
            Consistency.EVENTUAL,
            ImmutableMap.of("a1", "v1", "a2", "v2", "a3", "v3"),
            Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
            ImmutableSet.of(
                Conjunction.of(
                    ConditionBuilder.column("ck1").isGreaterThanInt(10),
                    ConditionBuilder.column("ck2").isGreaterThanInt(10),
                    ConditionBuilder.column("ck3").isGreaterThanInt(10),
                    ConditionBuilder.column("col1").isGreaterThanInt(10)),
                Conjunction.of(
                    ConditionBuilder.column("ck1").isGreaterThanInt(10),
                    ConditionBuilder.column("ck2").isGreaterThanInt(10),
                    ConditionBuilder.column("ck4").isGreaterThanInt(10),
                    ConditionBuilder.column("col1").isGreaterThanInt(10))));

    assertThat(get1).isEqualTo(expected);
    assertThat(get2).isEqualTo(expected);
    assertThat(get3).isEqualTo(expected);
    assertThat(get4).isEqualTo(expected);
  }

  @Test
  public void buildGet_WithConditionAndConditionSet_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.EVENTUAL,
                ImmutableMap.of(),
                Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("col1").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck4").isGreaterThanInt(10),
                        ConditionBuilder.column("col1").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_WithDisjunctiveNormalForm_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get1 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .or(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .clusteringKey(clusteringKey1)
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();
    Get get2 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .or(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();
    Get get3 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .or(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .consistency(Consistency.EVENTUAL)
            .build();
    Get get4 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .or(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .build();

    // Assert
    Get expected =
        new Get(
            NAMESPACE_1,
            TABLE_1,
            partitionKey1,
            clusteringKey1,
            Consistency.EVENTUAL,
            ImmutableMap.of(),
            Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
            ImmutableSet.of(
                Conjunction.of(ConditionBuilder.column("ck1").isGreaterThanInt(10)),
                Conjunction.of(ConditionBuilder.column("ck2").isGreaterThanInt(10)),
                Conjunction.of(
                    ConditionBuilder.column("ck3").isGreaterThanInt(10),
                    ConditionBuilder.column("ck4").isGreaterThanInt(10)),
                Conjunction.of(ConditionBuilder.column("col1").isGreaterThanInt(10))));

    assertThat(get1).isEqualTo(expected);
    assertThat(get2).isEqualTo(expected);
    assertThat(get3).isEqualTo(expected);
    assertThat(get4).isEqualTo(expected);
  }

  @Test
  public void buildGet_FromExistingAndAddTwoOrConditions_ShouldBuildGetWithUpdatedParameters() {
    // Arrange
    Get get =
        Get.newBuilder().namespace(NAMESPACE_1).table(TABLE_1).partitionKey(partitionKey1).build();

    // Act
    Get newGet =
        Get.newBuilder(get)
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .or(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.SEQUENTIAL,
                ImmutableMap.of(),
                ImmutableList.of(),
                ImmutableSet.of(
                    Conjunction.of(ConditionBuilder.column("ck1").isGreaterThanInt(10)),
                    Conjunction.of(ConditionBuilder.column("ck2").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_WithConditionOrConditionSet_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.EVENTUAL,
                ImmutableMap.of(),
                Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
                ImmutableSet.of(
                    Conjunction.of(ConditionBuilder.column("ck1").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("ck4").isGreaterThanInt(10)),
                    Conjunction.of(ConditionBuilder.column("col1").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_WithTwoOrConditionSet_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .where(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("col1").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("col2").isGreaterThanInt(10))
                    .build())
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.EVENTUAL,
                ImmutableMap.of(),
                Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("ck4").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("col1").isGreaterThanInt(10),
                        ConditionBuilder.column("col2").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_WithOrConditionSets_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .whereAnd(
                ImmutableSet.of(
                    ConditionSetBuilder.orConditionSet(
                            ImmutableSet.of(
                                ConditionBuilder.column("ck1").isGreaterThanInt(10),
                                ConditionBuilder.column("ck2").isGreaterThanInt(10)))
                        .build(),
                    ConditionSetBuilder.orConditionSet(
                            ImmutableSet.of(ConditionBuilder.column("ck3").isGreaterThanInt(10)))
                        .build()))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.EVENTUAL,
                ImmutableMap.of(),
                Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck3").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck2").isGreaterThanInt(10),
                        ConditionBuilder.column("ck3").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_WithAndConditionSets_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .whereOr(
                ImmutableSet.of(
                    ConditionSetBuilder.andConditionSet(
                            ImmutableSet.of(
                                ConditionBuilder.column("ck1").isGreaterThanInt(10),
                                ConditionBuilder.column("ck2").isGreaterThanInt(10)))
                        .build(),
                    ConditionSetBuilder.andConditionSet(
                            ImmutableSet.of(ConditionBuilder.column("ck3").isGreaterThanInt(10)))
                        .build()))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.EVENTUAL,
                ImmutableMap.of(),
                Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck2").isGreaterThanInt(10)),
                    Conjunction.of(ConditionBuilder.column("ck3").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_WithEmptyOrConditionSet_ShouldBuildGetWithoutConjunctionCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .where(ConditionSetBuilder.orConditionSet(ImmutableSet.of()).build())
            .and(ConditionSetBuilder.orConditionSet(ImmutableSet.of()).build())
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void buildGet_WithEmptyAndConditionSet_ShouldBuildGetWithoutConjunctionCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .where(ConditionSetBuilder.andConditionSet(ImmutableSet.of()).build())
            .or(ConditionSetBuilder.andConditionSet(ImmutableSet.of()).build())
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void buildGet_WithEmptyOrConditionSets_ShouldBuildGetWithoutConjunctionCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .whereAnd(ImmutableSet.of())
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void buildGet_WithEmptyAndConditionSets_ShouldBuildGetWithoutConjunctionCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .whereOr(ImmutableSet.of())
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void buildGet_FromExistingWithoutChange_ShouldCopy() {
    // Arrange
    Get existingGet =
        new Get(
            NAMESPACE_1,
            TABLE_1,
            partitionKey1,
            clusteringKey1,
            Consistency.LINEARIZABLE,
            ImmutableMap.of(),
            Arrays.asList("c1", "c2"),
            ImmutableSet.of());

    // Act
    Get newGet = Get.newBuilder(existingGet).build();

    // Assert
    assertThat(newGet).isEqualTo(existingGet);
  }

  @Test
  public void
      buildGet_FromExistingAndUpdateAllParametersExceptConjunctions_ShouldBuildGetWithUpdatedParameters() {
    // Arrange
    Get existingGet1 =
        new Get(
            NAMESPACE_1,
            TABLE_1,
            partitionKey1,
            clusteringKey1,
            Consistency.LINEARIZABLE,
            ImmutableMap.of("a1", "v1", "a2", "v2", "a3", "v3"),
            Arrays.asList("c1", "c2"),
            ImmutableSet.of(
                Conjunction.of(
                    ConditionBuilder.column("ck3").isGreaterThanInt(10),
                    ConditionBuilder.column("col1").isGreaterThanInt(10)),
                Conjunction.of(
                    ConditionBuilder.column("ck4").isGreaterThanInt(10),
                    ConditionBuilder.column("col1").isGreaterThanInt(10))));
    Get existingGet2 =
        new Get(
            NAMESPACE_1,
            TABLE_1,
            partitionKey1,
            clusteringKey1,
            Consistency.LINEARIZABLE,
            ImmutableMap.of(AbacOperationAttributes.READ_TAG_PREFIX + "policyName1", "readTag"),
            Collections.emptyList(),
            ImmutableSet.of());

    // Act
    Get newGet1 =
        Get.newBuilder(existingGet1)
            .partitionKey(partitionKey2)
            .clusteringKey(clusteringKey2)
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .consistency(Consistency.EVENTUAL)
            .clearProjections()
            .projections(Arrays.asList("c3", "c4"))
            .projection("c5")
            .projections("c6", "c7")
            .clearAttributes()
            .attribute("a4", "v4")
            .attributes(ImmutableMap.of("a5", "v5", "a6", "v6", "a7", "v7"))
            .clearAttribute("a7")
            .readTag("policyName1", "readTag")
            .build();
    Get newGet2 = Get.newBuilder(existingGet2).clearReadTag("policyName1").build();

    // Assert
    assertThat(newGet1)
        .isEqualTo(
            new Get(
                NAMESPACE_2,
                TABLE_2,
                partitionKey2,
                clusteringKey2,
                Consistency.EVENTUAL,
                ImmutableMap.of(
                    "a4",
                    "v4",
                    "a5",
                    "v5",
                    "a6",
                    "v6",
                    AbacOperationAttributes.READ_TAG_PREFIX + "policyName1",
                    "readTag"),
                Arrays.asList("c3", "c4", "c5", "c6", "c7"),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("col1").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck4").isGreaterThanInt(10),
                        ConditionBuilder.column("col1").isGreaterThanInt(10)))));
    assertThat(newGet2)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                clusteringKey1,
                Consistency.LINEARIZABLE,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void
      buildGet_FromExistingWithConditionsAndUpdateAllParameters_ShouldBuildGetWithUpdatedParameters() {
    // Arrange
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .where(ConditionBuilder.column("pk1").isGreaterThanInt(10))
            .projection("pk1")
            .consistency(Consistency.EVENTUAL)
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .build();
    Get expected =
        new Get(
            NAMESPACE_2,
            TABLE_2,
            partitionKey2,
            clusteringKey2,
            Consistency.LINEARIZABLE,
            ImmutableMap.of("a4", "v4", "a5", "v5", "a6", "v6"),
            Arrays.asList("ck1", "ck2", "ck3", "ck4", "ck5"),
            ImmutableSet.of(
                Conjunction.of(
                    ConditionBuilder.column("ck1").isGreaterThanInt(10),
                    ConditionBuilder.column("ck2").isGreaterThanInt(10),
                    ConditionBuilder.column("ck3").isGreaterThanInt(10),
                    ConditionBuilder.column("col1").isGreaterThanInt(10)),
                Conjunction.of(
                    ConditionBuilder.column("ck1").isGreaterThanInt(10),
                    ConditionBuilder.column("ck2").isGreaterThanInt(10),
                    ConditionBuilder.column("ck4").isGreaterThanInt(10),
                    ConditionBuilder.column("col1").isGreaterThanInt(10))));

    // Act
    Get newGet1 =
        Get.newBuilder(get)
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .clearConditions()
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .partitionKey(partitionKey2)
            .clusteringKey(clusteringKey2)
            .clearProjections()
            .projections(Arrays.asList("ck1", "ck2"))
            .projection("ck3")
            .projections("ck4", "ck5")
            .consistency(Consistency.LINEARIZABLE)
            .clearAttributes()
            .attribute("a4", "v4")
            .attributes(ImmutableMap.of("a5", "v5", "a6", "v6", "a7", "v7"))
            .clearAttribute("a7")
            .build();
    Get newGet2 =
        Get.newBuilder(get)
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .clearConditions()
            .partitionKey(partitionKey2)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .clusteringKey(clusteringKey2)
            .clearProjections()
            .projections(Arrays.asList("ck1", "ck2"))
            .projection("ck3")
            .projections("ck4", "ck5")
            .consistency(Consistency.LINEARIZABLE)
            .clearAttributes()
            .attribute("a4", "v4")
            .attributes(ImmutableMap.of("a5", "v5", "a6", "v6", "a7", "v7"))
            .clearAttribute("a7")
            .build();
    Get newGet3 =
        Get.newBuilder(get)
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .clearConditions()
            .partitionKey(partitionKey2)
            .clusteringKey(clusteringKey2)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .clearProjections()
            .projections(Arrays.asList("ck1", "ck2"))
            .projection("ck3")
            .projections("ck4", "ck5")
            .consistency(Consistency.LINEARIZABLE)
            .clearAttributes()
            .attribute("a4", "v4")
            .attributes(ImmutableMap.of("a5", "v5", "a6", "v6", "a7", "v7"))
            .clearAttribute("a7")
            .build();
    Get newGet4 =
        Get.newBuilder(get)
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .clearConditions()
            .partitionKey(partitionKey2)
            .clusteringKey(clusteringKey2)
            .clearProjections()
            .projections(Arrays.asList("ck1", "ck2"))
            .projection("ck3")
            .projections("ck4", "ck5")
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .consistency(Consistency.LINEARIZABLE)
            .clearAttributes()
            .attribute("a4", "v4")
            .attributes(ImmutableMap.of("a5", "v5", "a6", "v6", "a7", "v7"))
            .clearAttribute("a7")
            .build();
    Get newGet5 =
        Get.newBuilder(get)
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .clearConditions()
            .partitionKey(partitionKey2)
            .clusteringKey(clusteringKey2)
            .clearProjections()
            .projections(Arrays.asList("ck1", "ck2"))
            .projection("ck3")
            .projections("ck4", "ck5")
            .consistency(Consistency.LINEARIZABLE)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .clearAttributes()
            .attribute("a4", "v4")
            .attributes(ImmutableMap.of("a5", "v5", "a6", "v6", "a7", "v7"))
            .clearAttribute("a7")
            .build();

    // Assert
    assertThat(newGet1).isEqualTo(expected);
    assertThat(newGet2).isEqualTo(expected);
    assertThat(newGet3).isEqualTo(expected);
    assertThat(newGet4).isEqualTo(expected);
    assertThat(newGet5).isEqualTo(expected);
  }

  @Test
  public void
      buildGet_FromExistingAndAddConditionAndConditionSet_ShouldBuildGetWithUpdatedParameters() {
    // Arrange
    Get get =
        Get.newBuilder().namespace(NAMESPACE_1).table(TABLE_1).partitionKey(partitionKey1).build();

    // Act
    Get newGet =
        Get.newBuilder(get)
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.SEQUENTIAL,
                ImmutableMap.of(),
                ImmutableList.of(),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("col1").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck4").isGreaterThanInt(10),
                        ConditionBuilder.column("col1").isGreaterThanInt(10)))));
  }

  @Test
  public void
      buildGet_FromExistingAndAddConditionOrConditionSet_ShouldBuildGetWithUpdatedParameters() {
    // Arrange
    Get get =
        Get.newBuilder().namespace(NAMESPACE_1).table(TABLE_1).partitionKey(partitionKey1).build();

    // Act
    Get newGet =
        Get.newBuilder(get)
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.SEQUENTIAL,
                ImmutableMap.of(),
                ImmutableList.of(),
                ImmutableSet.of(
                    Conjunction.of(ConditionBuilder.column("ck1").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("ck4").isGreaterThanInt(10)),
                    Conjunction.of(ConditionBuilder.column("col1").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_FromExistingAndAddTwoAndConditionSet_ShouldBuildGetWithUpdatedParameters() {
    // Arrange
    Get get =
        Get.newBuilder().namespace(NAMESPACE_1).table(TABLE_1).partitionKey(partitionKey1).build();

    // Act
    Get newGet =
        Get.newBuilder(get)
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .where(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("col1").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("col2").isGreaterThanInt(10))
                    .build())
            .build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.SEQUENTIAL,
                ImmutableMap.of(),
                ImmutableList.of(),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("col1").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck4").isGreaterThanInt(10),
                        ConditionBuilder.column("col1").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("col2").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck4").isGreaterThanInt(10),
                        ConditionBuilder.column("col2").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_FromExistingAndAddTwoOrConditionSet_ShouldBuildGetWithUpdatedParameters() {
    // Arrange
    Get get =
        Get.newBuilder().namespace(NAMESPACE_1).table(TABLE_1).partitionKey(partitionKey1).build();

    // Act
    Get newGet =
        Get.newBuilder(get)
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .where(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("col1").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("col2").isGreaterThanInt(10))
                    .build())
            .build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.SEQUENTIAL,
                ImmutableMap.of(),
                ImmutableList.of(),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("ck4").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("col1").isGreaterThanInt(10),
                        ConditionBuilder.column("col2").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_FromExistingWithOrConditionSets_ShouldBuildGetWithUpdatedParameters() {
    // Arrange
    Get get =
        Get.newBuilder().namespace(NAMESPACE_1).table(TABLE_1).partitionKey(partitionKey1).build();

    // Act
    Get newGet =
        Get.newBuilder(get)
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .whereAnd(
                ImmutableSet.of(
                    ConditionSetBuilder.orConditionSet(
                            ImmutableSet.of(
                                ConditionBuilder.column("ck1").isGreaterThanInt(10),
                                ConditionBuilder.column("ck2").isGreaterThanInt(10)))
                        .build(),
                    ConditionSetBuilder.orConditionSet(
                            ImmutableSet.of(ConditionBuilder.column("ck3").isGreaterThanInt(10)))
                        .build()))
            .build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.SEQUENTIAL,
                ImmutableMap.of(),
                ImmutableList.of(),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck3").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck2").isGreaterThanInt(10),
                        ConditionBuilder.column("ck3").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_FromExistingWithAndConditionSets_ShouldBuildGetWithUpdatedParameters() {
    // Arrange
    Get get =
        Get.newBuilder().namespace(NAMESPACE_1).table(TABLE_1).partitionKey(partitionKey1).build();

    // Act
    Get newGet =
        Get.newBuilder(get)
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .whereOr(
                ImmutableSet.of(
                    ConditionSetBuilder.andConditionSet(
                            ImmutableSet.of(
                                ConditionBuilder.column("ck1").isGreaterThanInt(10),
                                ConditionBuilder.column("ck2").isGreaterThanInt(10)))
                        .build(),
                    ConditionSetBuilder.andConditionSet(
                            ImmutableSet.of(ConditionBuilder.column("ck3").isGreaterThanInt(10)))
                        .build()))
            .build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                Consistency.SEQUENTIAL,
                ImmutableMap.of(),
                ImmutableList.of(),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck2").isGreaterThanInt(10)),
                    Conjunction.of(ConditionBuilder.column("ck3").isGreaterThanInt(10)))));
  }

  @Test
  public void
      buildGet_FromExistingAndUpdateNamespaceAndTableAfterWhere_ShouldBuildGetWithNewNamespaceAndTable() {
    // Arrange
    Get get =
        Get.newBuilder().namespace(NAMESPACE_1).table(TABLE_1).partitionKey(partitionKey1).build();

    // Act
    Get newGet =
        Get.newBuilder(get)
            .clearConditions()
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new Get(
                NAMESPACE_2,
                TABLE_2,
                partitionKey1,
                null,
                null,
                ImmutableMap.of(),
                ImmutableList.of(),
                ImmutableSet.of(
                    Conjunction.of(ConditionBuilder.column("ck1").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_FromExistingAndClearNamespaceAfterWhere_ShouldBuildGetWithoutNamespace() {
    // Arrange
    Get get =
        Get.newBuilder().namespace(NAMESPACE_1).table(TABLE_1).partitionKey(partitionKey1).build();

    // Act
    Get newGet =
        Get.newBuilder(get)
            .clearConditions()
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .clearNamespace()
            .build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new Get(
                null,
                TABLE_1,
                partitionKey1,
                null,
                null,
                ImmutableMap.of(),
                ImmutableList.of(),
                ImmutableSet.of(
                    Conjunction.of(ConditionBuilder.column("ck1").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGet_FromExistingAndClearClusteringKey_ShouldBuildGetWithoutClusteringKey() {
    // Arrange
    Get existingGet =
        new Get(
            NAMESPACE_1,
            TABLE_1,
            partitionKey1,
            clusteringKey1,
            null,
            ImmutableMap.of(),
            Collections.emptyList(),
            ImmutableSet.of());

    // Act
    Get newGet = Get.newBuilder(existingGet).clearClusteringKey().build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new Get(
                NAMESPACE_1,
                TABLE_1,
                partitionKey1,
                null,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void
      buildGet_FromExistingWithUnsupportedOperation_ShouldThrowUnsupportedOperationException() {
    // Arrange
    Get existingGet =
        new Get(
            NAMESPACE_1,
            TABLE_1,
            partitionKey1,
            clusteringKey1,
            null,
            ImmutableMap.of(),
            Collections.emptyList(),
            ImmutableSet.of());

    // Act Assert
    assertThatThrownBy(() -> Get.newBuilder(existingGet).indexKey(indexKey1))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  public void
      buildGet_FromExistingWithConditionAndCallWhereBeforeClearingCondition_ShouldThrowUnsupportedOperationException() {
    // Arrange
    Get existingGet =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .where(ConditionBuilder.column("pk1").isGreaterThanInt(10))
            .build();

    // Act Assert
    assertThatThrownBy(() -> Get.newBuilder(existingGet).where(condition))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  public void buildGetWithIndex_WithMandatoryParameters_ShouldBuildGetWithMandatoryParameters() {
    // Arrange Act
    Get actual = Get.newBuilder().table(TABLE_1).indexKey(indexKey1).build();

    // Assert
    assertThat(actual)
        .isEqualTo(
            new GetWithIndex(
                null,
                TABLE_1,
                indexKey1,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void
      buildGetWithIndex_WithAllParametersExceptForConjunctions_ShouldBuildGetWithAllParametersExceptForConjunctions() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .consistency(Consistency.EVENTUAL)
            .projection("c1")
            .projection("c2")
            .projections(Arrays.asList("c3", "c4"))
            .projections("c5", "c6")
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .readTag("policyName1", "readTag")
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_1,
                TABLE_1,
                indexKey1,
                Consistency.EVENTUAL,
                ImmutableMap.of(
                    "a1",
                    "v1",
                    "a2",
                    "v2",
                    "a3",
                    "v3",
                    AbacOperationAttributes.READ_TAG_PREFIX + "policyName1",
                    "readTag"),
                Arrays.asList("c1", "c2", "c3", "c4", "c5", "c6"),
                ImmutableSet.of()));
  }

  @Test
  public void buildGetWithIndex_WithConjunctiveNormalForm_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get1 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .build();
    Get get2 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .consistency(Consistency.EVENTUAL)
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .build();
    Get get3 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .build();

    // Assert
    Get expected =
        new GetWithIndex(
            NAMESPACE_1,
            TABLE_1,
            indexKey1,
            Consistency.EVENTUAL,
            ImmutableMap.of("a1", "v1", "a2", "v2", "a3", "v3"),
            Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
            ImmutableSet.of(
                Conjunction.of(
                    ConditionBuilder.column("ck1").isGreaterThanInt(10),
                    ConditionBuilder.column("ck2").isGreaterThanInt(10),
                    ConditionBuilder.column("ck3").isGreaterThanInt(10),
                    ConditionBuilder.column("col1").isGreaterThanInt(10)),
                Conjunction.of(
                    ConditionBuilder.column("ck1").isGreaterThanInt(10),
                    ConditionBuilder.column("ck2").isGreaterThanInt(10),
                    ConditionBuilder.column("ck4").isGreaterThanInt(10),
                    ConditionBuilder.column("col1").isGreaterThanInt(10))));

    assertThat(get1).isEqualTo(expected);
    assertThat(get2).isEqualTo(expected);
    assertThat(get3).isEqualTo(expected);
  }

  @Test
  public void
      buildGetWithIndex_WithConditionAndConditionSet_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_1,
                TABLE_1,
                indexKey1,
                Consistency.EVENTUAL,
                ImmutableMap.of(),
                Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("col1").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck4").isGreaterThanInt(10),
                        ConditionBuilder.column("col1").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGetWithIndex_WithDisjunctiveNormalForm_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get1 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .or(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();
    Get get2 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .or(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .consistency(Consistency.EVENTUAL)
            .build();
    Get get3 =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .or(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .build();

    // Assert
    Get expected =
        new GetWithIndex(
            NAMESPACE_1,
            TABLE_1,
            indexKey1,
            Consistency.EVENTUAL,
            ImmutableMap.of(),
            Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
            ImmutableSet.of(
                Conjunction.of(ConditionBuilder.column("ck1").isGreaterThanInt(10)),
                Conjunction.of(ConditionBuilder.column("ck2").isGreaterThanInt(10)),
                Conjunction.of(
                    ConditionBuilder.column("ck3").isGreaterThanInt(10),
                    ConditionBuilder.column("ck4").isGreaterThanInt(10)),
                Conjunction.of(ConditionBuilder.column("col1").isGreaterThanInt(10))));

    assertThat(get1).isEqualTo(expected);
    assertThat(get2).isEqualTo(expected);
    assertThat(get3).isEqualTo(expected);
  }

  @Test
  public void
      buildGetWithIndex_WithConditionOrConditionSet_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_1,
                TABLE_1,
                indexKey1,
                Consistency.EVENTUAL,
                ImmutableMap.of(),
                Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
                ImmutableSet.of(
                    Conjunction.of(ConditionBuilder.column("ck1").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("ck4").isGreaterThanInt(10)),
                    Conjunction.of(ConditionBuilder.column("col1").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGetWithIndex_WithTwoOrConditionSet_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .where(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .or(
                ConditionSetBuilder.condition(ConditionBuilder.column("col1").isGreaterThanInt(10))
                    .and(ConditionBuilder.column("col2").isGreaterThanInt(10))
                    .build())
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_1,
                TABLE_1,
                indexKey1,
                Consistency.EVENTUAL,
                ImmutableMap.of(),
                Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck3").isGreaterThanInt(10),
                        ConditionBuilder.column("ck4").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("col1").isGreaterThanInt(10),
                        ConditionBuilder.column("col2").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGetWithIndex_WithOrConditionSets_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .whereAnd(
                ImmutableSet.of(
                    ConditionSetBuilder.orConditionSet(
                            ImmutableSet.of(
                                ConditionBuilder.column("ck1").isGreaterThanInt(10),
                                ConditionBuilder.column("ck2").isGreaterThanInt(10)))
                        .build(),
                    ConditionSetBuilder.orConditionSet(
                            ImmutableSet.of(ConditionBuilder.column("ck3").isGreaterThanInt(10)))
                        .build()))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_1,
                TABLE_1,
                indexKey1,
                Consistency.EVENTUAL,
                ImmutableMap.of(),
                Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck3").isGreaterThanInt(10)),
                    Conjunction.of(
                        ConditionBuilder.column("ck2").isGreaterThanInt(10),
                        ConditionBuilder.column("ck3").isGreaterThanInt(10)))));
  }

  @Test
  public void buildGetWithIndex_WithAndConditionSets_ShouldBuildGetWithConditionsCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .whereOr(
                ImmutableSet.of(
                    ConditionSetBuilder.andConditionSet(
                            ImmutableSet.of(
                                ConditionBuilder.column("ck1").isGreaterThanInt(10),
                                ConditionBuilder.column("ck2").isGreaterThanInt(10)))
                        .build(),
                    ConditionSetBuilder.andConditionSet(
                            ImmutableSet.of(ConditionBuilder.column("ck3").isGreaterThanInt(10)))
                        .build()))
            .projections(Arrays.asList("pk1", "ck1"))
            .projection("ck2")
            .projections("ck3", "ck4")
            .consistency(Consistency.EVENTUAL)
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_1,
                TABLE_1,
                indexKey1,
                Consistency.EVENTUAL,
                ImmutableMap.of(),
                Arrays.asList("pk1", "ck1", "ck2", "ck3", "ck4"),
                ImmutableSet.of(
                    Conjunction.of(
                        ConditionBuilder.column("ck1").isGreaterThanInt(10),
                        ConditionBuilder.column("ck2").isGreaterThanInt(10)),
                    Conjunction.of(ConditionBuilder.column("ck3").isGreaterThanInt(10)))));
  }

  @Test
  public void
      buildGetWithIndex_WithEmptyOrConditionSet_ShouldBuildGetWithoutConjunctionCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .where(ConditionSetBuilder.orConditionSet(ImmutableSet.of()).build())
            .and(ConditionSetBuilder.orConditionSet(ImmutableSet.of()).build())
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_1,
                TABLE_1,
                indexKey1,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void
      buildGetWithIndex_WithEmptyAndConditionSet_ShouldBuildGetWithoutConjunctionCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .where(ConditionSetBuilder.andConditionSet(ImmutableSet.of()).build())
            .or(ConditionSetBuilder.andConditionSet(ImmutableSet.of()).build())
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_1,
                TABLE_1,
                indexKey1,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void
      buildGetWithIndex_WithEmptyOrConditionSets_ShouldBuildGetWithoutConjunctionCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .whereAnd(ImmutableSet.of())
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_1,
                TABLE_1,
                indexKey1,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void
      buildGetWithIndex_WithEmptyAndConditionSets_ShouldBuildGetWithoutConjunctionCorrectly() {
    // Arrange Act
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .whereOr(ImmutableSet.of())
            .build();

    // Assert
    assertThat(get)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_1,
                TABLE_1,
                indexKey1,
                null,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void buildGetWithIndex_FromExistingWithoutChange_ShouldCopy() {
    // Arrange
    GetWithIndex existingGet =
        new GetWithIndex(
            NAMESPACE_1,
            TABLE_1,
            indexKey1,
            Consistency.LINEARIZABLE,
            ImmutableMap.of(),
            Arrays.asList("c1", "c2"),
            ImmutableSet.of());

    // Act
    Get newGet = Get.newBuilder(existingGet).build();

    // Assert
    assertThat(newGet).isEqualTo(existingGet);
  }

  @Test
  public void
      buildGetWithIndex_FromExistingAndUpdateAllParameters_ShouldBuildGetWithUpdatedParameters() {
    // Arrange
    GetWithIndex existingGet1 =
        new GetWithIndex(
            NAMESPACE_1,
            TABLE_1,
            indexKey1,
            Consistency.EVENTUAL,
            ImmutableMap.of("a1", "v1", "a2", "v2", "a3", "v3"),
            Arrays.asList("c1", "c2"),
            ImmutableSet.of());
    GetWithIndex existingGet2 =
        new GetWithIndex(
            NAMESPACE_1,
            TABLE_1,
            indexKey1,
            Consistency.EVENTUAL,
            ImmutableMap.of(AbacOperationAttributes.READ_TAG_PREFIX + "policyName1", "readTag"),
            Collections.emptyList(),
            ImmutableSet.of());

    // Act
    Get newGet1 =
        Get.newBuilder(existingGet1)
            .indexKey(indexKey2)
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .consistency(Consistency.EVENTUAL)
            .clearProjections()
            .projections(Arrays.asList("c3", "c4"))
            .projection("c5")
            .projections("c6", "c7")
            .clearAttributes()
            .attribute("a4", "v4")
            .attributes(ImmutableMap.of("a5", "v5", "a6", "v6", "a7", "v7"))
            .clearAttribute("a7")
            .readTag("policyName1", "readTag")
            .build();
    Get newGet2 = Get.newBuilder(existingGet2).clearReadTag("policyName1").build();

    // Assert
    assertThat(newGet1)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_2,
                TABLE_2,
                indexKey2,
                Consistency.EVENTUAL,
                ImmutableMap.of(
                    "a4",
                    "v4",
                    "a5",
                    "v5",
                    "a6",
                    "v6",
                    AbacOperationAttributes.READ_TAG_PREFIX + "policyName1",
                    "readTag"),
                Arrays.asList("c3", "c4", "c5", "c6", "c7"),
                ImmutableSet.of()));
    assertThat(newGet2)
        .isEqualTo(
            new GetWithIndex(
                NAMESPACE_1,
                TABLE_1,
                indexKey1,
                Consistency.EVENTUAL,
                ImmutableMap.of(),
                Collections.emptyList(),
                ImmutableSet.of()));
  }

  @Test
  public void
      buildGetWithIndex_FromExistingWithConditionsAndUpdateAllParameters_ShouldBuildGetWithUpdatedParameters() {
    // Arrange
    Get get =
        Get.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .indexKey(indexKey1)
            .where(ConditionBuilder.column("pk1").isGreaterThanInt(10))
            .projection("pk1")
            .consistency(Consistency.EVENTUAL)
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .build();
    Get expected =
        new GetWithIndex(
            NAMESPACE_2,
            TABLE_2,
            indexKey2,
            Consistency.LINEARIZABLE,
            ImmutableMap.of("a4", "v4", "a5", "v5", "a6", "v6"),
            Arrays.asList("ck1", "ck2", "ck3", "ck4", "ck5"),
            ImmutableSet.of(
                Conjunction.of(
                    ConditionBuilder.column("ck1").isGreaterThanInt(10),
                    ConditionBuilder.column("ck2").isGreaterThanInt(10),
                    ConditionBuilder.column("ck3").isGreaterThanInt(10),
                    ConditionBuilder.column("col1").isGreaterThanInt(10)),
                Conjunction.of(
                    ConditionBuilder.column("ck1").isGreaterThanInt(10),
                    ConditionBuilder.column("ck2").isGreaterThanInt(10),
                    ConditionBuilder.column("ck4").isGreaterThanInt(10),
                    ConditionBuilder.column("col1").isGreaterThanInt(10))));

    // Act
    Get newGet1 =
        Get.newBuilder(get)
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .clearConditions()
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .indexKey(indexKey2)
            .clearProjections()
            .projections(Arrays.asList("ck1", "ck2"))
            .projection("ck3")
            .projections("ck4", "ck5")
            .consistency(Consistency.LINEARIZABLE)
            .clearAttributes()
            .attribute("a4", "v4")
            .attributes(ImmutableMap.of("a5", "v5", "a6", "v6", "a7", "v7"))
            .clearAttribute("a7")
            .build();
    Get newGet2 =
        Get.newBuilder(get)
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .indexKey(indexKey2)
            .clearProjections()
            .projections(Arrays.asList("ck1", "ck2"))
            .projection("ck3")
            .projections("ck4", "ck5")
            .clearConditions()
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .consistency(Consistency.LINEARIZABLE)
            .clearAttributes()
            .attribute("a4", "v4")
            .attributes(ImmutableMap.of("a5", "v5", "a6", "v6", "a7", "v7"))
            .clearAttribute("a7")
            .build();
    Get newGet3 =
        Get.newBuilder(get)
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .indexKey(indexKey2)
            .clearProjections()
            .projections(Arrays.asList("ck1", "ck2"))
            .projection("ck3")
            .projections("ck4", "ck5")
            .consistency(Consistency.LINEARIZABLE)
            .clearConditions()
            .where(ConditionBuilder.column("ck1").isGreaterThanInt(10))
            .and(ConditionBuilder.column("ck2").isGreaterThanInt(10))
            .and(
                ConditionSetBuilder.condition(ConditionBuilder.column("ck3").isGreaterThanInt(10))
                    .or(ConditionBuilder.column("ck4").isGreaterThanInt(10))
                    .build())
            .and(ConditionBuilder.column("col1").isGreaterThanInt(10))
            .clearAttributes()
            .attribute("a4", "v4")
            .attributes(ImmutableMap.of("a5", "v5", "a6", "v6", "a7", "v7"))
            .clearAttribute("a7")
            .build();

    // Assert
    assertThat(newGet1).isEqualTo(expected);
    assertThat(newGet2).isEqualTo(expected);
    assertThat(newGet3).isEqualTo(expected);
  }

  @Test
  public void
      buildGetWithIndex_FromExistingWithUnsupportedOperation_ShouldThrowUnsupportedOperationException() {
    // Arrange
    GetWithIndex existingGet =
        new GetWithIndex(
            NAMESPACE_1,
            TABLE_1,
            indexKey1,
            null,
            ImmutableMap.of(),
            Collections.emptyList(),
            ImmutableSet.of());

    // Act Assert
    assertThatThrownBy(() -> Get.newBuilder(existingGet).partitionKey(partitionKey1))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> Get.newBuilder(existingGet).clusteringKey(clusteringKey1))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> Get.newBuilder(existingGet).clearClusteringKey())
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  public void buildGet_FromExistingAndClearNamespace_ShouldBuildGetWithoutNamespace() {
    // Arrange
    Get existingGet =
        new Get(
            NAMESPACE_1,
            TABLE_1,
            indexKey1,
            null,
            Consistency.LINEARIZABLE,
            ImmutableMap.of(),
            Arrays.asList("c1", "c2"),
            ImmutableSet.of());

    // Act
    Get newGet = Get.newBuilder(existingGet).clearNamespace().build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new Get(
                null,
                TABLE_1,
                indexKey1,
                null,
                Consistency.LINEARIZABLE,
                ImmutableMap.of(),
                Arrays.asList("c1", "c2"),
                ImmutableSet.of()));
  }

  @Test
  public void buildGetWithIndex_FromExistingAndClearNamespace_ShouldBuildGetWithoutNamespace() {
    // Arrange
    GetWithIndex existingGet =
        new GetWithIndex(
            NAMESPACE_1,
            TABLE_1,
            indexKey1,
            Consistency.LINEARIZABLE,
            ImmutableMap.of(),
            Arrays.asList("c1", "c2"),
            ImmutableSet.of());

    // Act
    Get newGet = Get.newBuilder(existingGet).clearNamespace().build();

    // Assert
    assertThat(newGet)
        .isEqualTo(
            new GetWithIndex(
                null,
                TABLE_1,
                indexKey1,
                Consistency.LINEARIZABLE,
                ImmutableMap.of(),
                Arrays.asList("c1", "c2"),
                ImmutableSet.of()));
  }

  @Test
  public void buildGet_FromExistingWithConjunctions_ShouldKeepOrderOfConjunctions() {
    // Arrange
    Get existingGet =
        new Get(
            NAMESPACE_1,
            TABLE_1,
            partitionKey1,
            clusteringKey1,
            null,
            ImmutableMap.of(),
            Collections.emptyList(),
            ImmutableSet.of(
                Conjunction.of(ConditionBuilder.column("c1").isEqualToInt(5)),
                Conjunction.of(ConditionBuilder.column("c1").isEqualToInt(3)),
                Conjunction.of(ConditionBuilder.column("c1").isEqualToInt(8)),
                Conjunction.of(ConditionBuilder.column("c1").isEqualToInt(1)),
                Conjunction.of(ConditionBuilder.column("c1").isEqualToInt(9))));

    // Act
    Get get = Get.newBuilder(existingGet).build();

    // Assert
    assertThat(get.getConjunctions())
        .containsExactly(
            Conjunction.of(ConditionBuilder.column("c1").isEqualToInt(5)),
            Conjunction.of(ConditionBuilder.column("c1").isEqualToInt(3)),
            Conjunction.of(ConditionBuilder.column("c1").isEqualToInt(8)),
            Conjunction.of(ConditionBuilder.column("c1").isEqualToInt(1)),
            Conjunction.of(ConditionBuilder.column("c1").isEqualToInt(9)));
  }
}

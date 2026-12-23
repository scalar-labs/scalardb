package com.scalar.db.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.common.collect.ImmutableMap;
import com.scalar.db.io.DateColumn;
import com.scalar.db.io.IntColumn;
import com.scalar.db.io.Key;
import com.scalar.db.io.TextColumn;
import com.scalar.db.io.TimeColumn;
import com.scalar.db.io.TimestampColumn;
import com.scalar.db.io.TimestampTZColumn;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class InsertBuilderTest {
  private static final String NAMESPACE_1 = "namespace1";
  private static final String NAMESPACE_2 = "namespace2";

  private static final String TABLE_1 = "table1";
  private static final String TABLE_2 = "table2";

  private static final LocalDate ANY_DATE = DateColumn.MAX_VALUE;
  private static final LocalTime ANY_TIME = TimeColumn.MAX_VALUE;
  private static final LocalDateTime ANY_TIMESTAMP = TimestampColumn.MAX_VALUE;
  private static final Instant ANY_TIMESTAMPTZ = TimestampTZColumn.MAX_VALUE;

  @Mock private Key partitionKey1;
  @Mock private Key partitionKey2;
  @Mock private Key clusteringKey1;
  @Mock private Key clusteringKey2;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
  }

  @Test
  public void build_WithMandatoryParameters_ShouldBuildInsertWithMandatoryParameters() {
    // Arrange Act
    Insert actual = Insert.newBuilder().table(TABLE_1).partitionKey(partitionKey1).build();

    // Assert
    assertThat(actual.forNamespace()).isEmpty();
    assertThat(actual.forTable()).hasValue(TABLE_1);
    Assertions.<Key>assertThat(actual.getPartitionKey()).isEqualTo(partitionKey1);
    assertThat(actual.getClusteringKey()).isEmpty();
    assertThat(actual.getColumns()).isEmpty();
  }

  @Test
  public void build_WithClusteringKey_ShouldBuildInsertWithClusteringKey() {
    // Arrange Act
    Insert actual =
        Insert.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .build();

    // Assert
    assertThat(actual.forNamespace()).hasValue(NAMESPACE_1);
    assertThat(actual.forTable()).hasValue(TABLE_1);
    Assertions.<Key>assertThat(actual.getPartitionKey()).isEqualTo(partitionKey1);
    assertThat(actual.getClusteringKey()).hasValue(clusteringKey1);
    assertThat(actual.getColumns()).isEmpty();
  }

  @Test
  public void build_WithAllParameters_ShouldBuildInsertCorrectly() {
    // Arrange Act
    Insert actual =
        Insert.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .bigIntValue("bigint1", Long.MAX_VALUE)
            .bigIntValue("bigint2", Long.valueOf(Long.MAX_VALUE))
            .blobValue("blob1", "blob".getBytes(StandardCharsets.UTF_8))
            .blobValue("blob2", ByteBuffer.allocate(1))
            .booleanValue("bool1", true)
            .booleanValue("bool2", Boolean.TRUE)
            .doubleValue("double1", Double.MAX_VALUE)
            .doubleValue("double2", Double.valueOf(Double.MAX_VALUE))
            .floatValue("float1", Float.MAX_VALUE)
            .floatValue("float2", Float.valueOf(Float.MAX_VALUE))
            .intValue("int1", Integer.MAX_VALUE)
            .intValue("int2", Integer.valueOf(Integer.MAX_VALUE))
            .textValue("text", "a_value")
            .dateValue("date", ANY_DATE)
            .timeValue("time", ANY_TIME)
            .timestampValue("timestamp", ANY_TIMESTAMP)
            .timestampTZValue("timestamptz", ANY_TIMESTAMPTZ)
            .value(TextColumn.of("text2", "another_value"))
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .build();

    // Assert
    assertThat(actual.forNamespace()).hasValue(NAMESPACE_1);
    assertThat(actual.forTable()).hasValue(TABLE_1);
    Assertions.<Key>assertThat(actual.getPartitionKey()).isEqualTo(partitionKey1);
    assertThat(actual.getClusteringKey()).hasValue(clusteringKey1);
    assertThat(actual.getColumns().size()).isEqualTo(18);
    assertThat(actual.getColumns().get("bigint1").getBigIntValue()).isEqualTo(Long.MAX_VALUE);
    assertThat(actual.getColumns().get("bigint2").getBigIntValue())
        .isEqualTo(Long.valueOf(Long.MAX_VALUE));
    assertThat(actual.getColumns().get("blob1").getBlobValueAsBytes())
        .isEqualTo("blob".getBytes(StandardCharsets.UTF_8));
    assertThat(actual.getColumns().get("blob2").getBlobValueAsByteBuffer())
        .isEqualTo(ByteBuffer.allocate(1));
    assertThat(actual.getColumns().get("bool1").getBooleanValue()).isTrue();
    assertThat(actual.getColumns().get("bool2").getBooleanValue()).isTrue();
    assertThat(actual.getColumns().get("double1").getDoubleValue()).isEqualTo(Double.MAX_VALUE);
    assertThat(actual.getColumns().get("double2").getDoubleValue())
        .isEqualTo(Double.valueOf(Double.MAX_VALUE));
    assertThat(actual.getColumns().get("float1").getFloatValue()).isEqualTo(Float.MAX_VALUE);
    assertThat(actual.getColumns().get("float2").getFloatValue())
        .isEqualTo(Float.valueOf(Float.MAX_VALUE));
    assertThat(actual.getColumns().get("int1").getIntValue()).isEqualTo(Integer.MAX_VALUE);
    assertThat(actual.getColumns().get("int2").getIntValue())
        .isEqualTo(Integer.valueOf(Integer.MAX_VALUE));
    assertThat(actual.getColumns().get("text").getTextValue()).isEqualTo("a_value");
    assertThat(actual.getColumns().get("text2").getTextValue()).isEqualTo("another_value");
    assertThat(actual.getColumns().get("date").getDateValue()).isEqualTo(ANY_DATE);
    assertThat(actual.getColumns().get("time").getTimeValue()).isEqualTo(ANY_TIME);
    assertThat(actual.getColumns().get("timestamp").getTimestampValue()).isEqualTo(ANY_TIMESTAMP);
    assertThat(actual.getColumns().get("timestamptz").getTimestampTZValue())
        .isEqualTo(ANY_TIMESTAMPTZ);
    assertThat(actual.getAttributes())
        .isEqualTo(ImmutableMap.of("a1", "v1", "a2", "v2", "a3", "v3"));
  }

  @Test
  public void build_WithAllValuesToNull_ShouldBuildInsertCorrectly() {
    // Arrange Act
    Insert actual =
        Insert.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .bigIntValue("bigint", null)
            .blobValue("blob1", (byte[]) null)
            .blobValue("blob2", (ByteBuffer) null)
            .booleanValue("bool", null)
            .doubleValue("double", null)
            .floatValue("float", null)
            .intValue("int", null)
            .textValue("text", null)
            .dateValue("date", null)
            .timeValue("time", null)
            .timestampValue("timestamp", null)
            .timestampTZValue("timestamptz", null)
            .build();

    // Assert
    assertThat(actual.forNamespace()).hasValue(NAMESPACE_1);
    assertThat(actual.forTable()).hasValue(TABLE_1);
    Assertions.<Key>assertThat(actual.getPartitionKey()).isEqualTo(partitionKey1);
    assertThat(actual.getClusteringKey()).isEmpty();
    assertThat(actual.getColumns().size()).isEqualTo(12);
    assertThat(actual.getColumns().get("bigint").hasNullValue()).isTrue();
    assertThat(actual.getColumns().get("blob1").hasNullValue()).isTrue();
    assertThat(actual.getColumns().get("blob2").hasNullValue()).isTrue();
    assertThat(actual.getColumns().get("bool").hasNullValue()).isTrue();
    assertThat(actual.getColumns().get("double").hasNullValue()).isTrue();
    assertThat(actual.getColumns().get("float").hasNullValue()).isTrue();
    assertThat(actual.getColumns().get("int").hasNullValue()).isTrue();
    assertThat(actual.getColumns().get("text").hasNullValue()).isTrue();
    assertThat(actual.getColumns().get("date").hasNullValue()).isTrue();
    assertThat(actual.getColumns().get("time").hasNullValue()).isTrue();
    assertThat(actual.getColumns().get("timestamp").hasNullValue()).isTrue();
    assertThat(actual.getColumns().get("timestamptz").hasNullValue()).isTrue();
  }

  @Test
  public void build_WithTwoValueUsingSameColumnName_ShouldBuildInsertCorrectly() {
    // Arrange Act
    Insert actual =
        Insert.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .bigIntValue("bigint", null)
            .textValue("bigint", "a_value")
            .build();

    // Assert
    assertThat(actual.forNamespace()).hasValue(NAMESPACE_1);
    assertThat(actual.forTable()).hasValue(TABLE_1);
    Assertions.<Key>assertThat(actual.getPartitionKey()).isEqualTo(partitionKey1);
    assertThat(actual.getClusteringKey()).isEmpty();
    assertThat(actual.getColumns().size()).isEqualTo(1);
    assertThat(actual.getColumns().get("bigint").getTextValue()).isEqualTo("a_value");
  }

  @Test
  public void build_BuilderReusedAfterBuild_ShouldNotChangeBuiltInsert() {
    // Arrange
    InsertBuilder.Buildable builder =
        Insert.newBuilder().table(TABLE_1).partitionKey(partitionKey1).intValue("c1", 1);

    // Act
    Insert insert1 = builder.build();
    Insert insert2 = builder.intValue("c1", 2).intValue("c2", 3).build();

    // Assert
    assertThat(insert1.getColumns()).isEqualTo(ImmutableMap.of("c1", IntColumn.of("c1", 1)));
    assertThat(insert2.getColumns())
        .isEqualTo(ImmutableMap.of("c1", IntColumn.of("c1", 2), "c2", IntColumn.of("c2", 3)));
  }

  @Test
  public void build_FromExistingAndValuesChanged_ShouldNotChangeExistingInsert() {
    // Arrange
    Insert existingInsert =
        Insert.newBuilder()
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .intValue("c1", 1)
            .intValue("c2", 2)
            .build();

    // Act
    Insert actual =
        Insert.newBuilder(existingInsert)
            .intValue("c1", 3)
            .clearValue("c2")
            .intValue("c3", 4)
            .build();

    // Assert
    assertThat(actual.getColumns())
        .isEqualTo(ImmutableMap.of("c1", IntColumn.of("c1", 3), "c3", IntColumn.of("c3", 4)));
    assertThat(existingInsert.getColumns())
        .isEqualTo(ImmutableMap.of("c1", IntColumn.of("c1", 1), "c2", IntColumn.of("c2", 2)));
  }

  @Test
  public void build_FromExistingWithoutChange_ShouldCopy() {
    // Arrange
    Insert existingInsert =
        Insert.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .bigIntValue("bigint1", Long.MAX_VALUE)
            .bigIntValue("bigint2", Long.valueOf(Long.MAX_VALUE))
            .blobValue("blob1", "blob".getBytes(StandardCharsets.UTF_8))
            .blobValue("blob2", ByteBuffer.allocate(1))
            .booleanValue("bool1", true)
            .booleanValue("bool2", Boolean.TRUE)
            .doubleValue("double1", Double.MAX_VALUE)
            .doubleValue("double2", Double.valueOf(Double.MAX_VALUE))
            .floatValue("float1", Float.MAX_VALUE)
            .floatValue("float2", Float.valueOf(Float.MAX_VALUE))
            .intValue("int1", Integer.MAX_VALUE)
            .intValue("int2", Integer.valueOf(Integer.MAX_VALUE))
            .textValue("text", "a_value")
            .dateValue("date", ANY_DATE)
            .timeValue("time", ANY_TIME)
            .timestampValue("timestamp", ANY_TIMESTAMP)
            .timestampTZValue("timestamptz", ANY_TIMESTAMPTZ)
            .value(TextColumn.of("text2", "another_value"))
            .build();

    // Act
    Insert newInsert = Insert.newBuilder(existingInsert).build();

    // Assert
    assertThat(newInsert).isEqualTo(existingInsert);
  }

  @Test
  public void build_FromExistingAndUpdateAllParameters_ShouldBuildInsertWithUpdatedParameters() {
    // Arrange
    Insert existingInsert =
        Insert.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .bigIntValue("bigint1", Long.MAX_VALUE)
            .bigIntValue("bigint2", Long.valueOf(Long.MAX_VALUE))
            .blobValue("blob1", "blob".getBytes(StandardCharsets.UTF_8))
            .blobValue("blob2", ByteBuffer.allocate(1))
            .booleanValue("bool1", true)
            .booleanValue("bool2", Boolean.TRUE)
            .doubleValue("double1", Double.MAX_VALUE)
            .doubleValue("double2", Double.valueOf(Double.MAX_VALUE))
            .floatValue("float1", Float.MAX_VALUE)
            .floatValue("float2", Float.valueOf(Float.MAX_VALUE))
            .intValue("int1", Integer.MAX_VALUE)
            .intValue("int2", Integer.valueOf(Integer.MAX_VALUE))
            .textValue("text", "a_value")
            .dateValue("date", DateColumn.MAX_VALUE)
            .timeValue("time", TimeColumn.MAX_VALUE)
            .timestampValue("timestamp", TimestampColumn.MAX_VALUE)
            .timestampTZValue("timestamptz", TimestampTZColumn.MAX_VALUE)
            .value(TextColumn.of("text2", "another_value"))
            .attribute("a1", "v1")
            .attributes(ImmutableMap.of("a2", "v2", "a3", "v3"))
            .build();

    // Act
    Insert newInsert =
        Insert.newBuilder(existingInsert)
            .namespace(NAMESPACE_2)
            .table(TABLE_2)
            .partitionKey(partitionKey2)
            .clusteringKey(clusteringKey2)
            .clearValues()
            .bigIntValue("bigint1", Long.MIN_VALUE)
            .bigIntValue("bigint2", Long.valueOf(Long.MIN_VALUE))
            .blobValue("blob1", "foo".getBytes(StandardCharsets.UTF_8))
            .blobValue("blob2", ByteBuffer.allocate(2))
            .booleanValue("bool1", false)
            .booleanValue("bool2", Boolean.FALSE)
            .doubleValue("double1", Double.MIN_VALUE)
            .doubleValue("double2", Double.valueOf(Double.MIN_VALUE))
            .floatValue("float1", Float.MIN_VALUE)
            .floatValue("float2", Float.valueOf(Float.MIN_VALUE))
            .intValue("int1", Integer.MIN_VALUE)
            .intValue("int2", Integer.valueOf(Integer.MIN_VALUE))
            .textValue("text", "another_value")
            .dateValue("date", LocalDate.ofEpochDay(0))
            .timeValue("time", LocalTime.NOON)
            .timestampValue("timestamp", LocalDateTime.of(LocalDate.ofEpochDay(0), LocalTime.NOON))
            .timestampTZValue("timestamptz", Instant.EPOCH)
            .value(TextColumn.of("text2", "foo"))
            .clearAttributes()
            .attribute("a4", "v4")
            .attributes(ImmutableMap.of("a5", "v5", "a6", "v6", "a7", "v7"))
            .clearAttribute("a7")
            .build();

    // Assert
    assertThat(newInsert.forNamespace()).hasValue(NAMESPACE_2);
    assertThat(newInsert.forTable()).hasValue(TABLE_2);
    Assertions.<Key>assertThat(newInsert.getPartitionKey()).isEqualTo(partitionKey2);
    assertThat(newInsert.getClusteringKey()).hasValue(clusteringKey2);
    assertThat(newInsert.getColumns().size()).isEqualTo(18);
    assertThat(newInsert.getColumns().get("bigint1").getBigIntValue()).isEqualTo(Long.MIN_VALUE);
    assertThat(newInsert.getColumns().get("bigint2").getBigIntValue())
        .isEqualTo(Long.valueOf(Long.MIN_VALUE));
    assertThat(newInsert.getColumns().get("blob1").getBlobValueAsBytes())
        .isEqualTo("foo".getBytes(StandardCharsets.UTF_8));
    assertThat(newInsert.getColumns().get("blob2").getBlobValueAsByteBuffer())
        .isEqualTo(ByteBuffer.allocate(2));
    assertThat(newInsert.getColumns().get("bool1").getBooleanValue()).isFalse();
    assertThat(newInsert.getColumns().get("bool2").getBooleanValue()).isFalse();
    assertThat(newInsert.getColumns().get("double1").getDoubleValue()).isEqualTo(Double.MIN_VALUE);
    assertThat(newInsert.getColumns().get("double2").getDoubleValue())
        .isEqualTo(Double.valueOf(Double.MIN_VALUE));
    assertThat(newInsert.getColumns().get("float1").getFloatValue()).isEqualTo(Float.MIN_VALUE);
    assertThat(newInsert.getColumns().get("float2").getFloatValue())
        .isEqualTo(Float.valueOf(Float.MIN_VALUE));
    assertThat(newInsert.getColumns().get("int1").getIntValue()).isEqualTo(Integer.MIN_VALUE);
    assertThat(newInsert.getColumns().get("int2").getIntValue())
        .isEqualTo(Integer.valueOf(Integer.MIN_VALUE));
    assertThat(newInsert.getColumns().get("text").getTextValue()).isEqualTo("another_value");
    assertThat(newInsert.getColumns().get("date").getDateValue())
        .isEqualTo(LocalDate.ofEpochDay(0));
    assertThat(newInsert.getColumns().get("time").getTimeValue()).isEqualTo(LocalTime.NOON);
    assertThat(newInsert.getColumns().get("timestamp").getTimestampValue())
        .isEqualTo(LocalDateTime.of(LocalDate.ofEpochDay(0), LocalTime.NOON));
    assertThat(newInsert.getColumns().get("timestamptz").getTimestampTZValue())
        .isEqualTo(Instant.EPOCH);
    assertThat(newInsert.getColumns().get("text2").getTextValue()).isEqualTo("foo");
    assertThat(newInsert.getAttributes())
        .isEqualTo(ImmutableMap.of("a4", "v4", "a5", "v5", "a6", "v6"));
  }

  @Test
  public void build_FromExistingAndClearValue_ShouldBuildInsertWithoutClearedValues() {
    // Arrange
    Insert existingInsert =
        Insert.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .booleanValue("bool", Boolean.TRUE)
            .doubleValue("double", Double.MIN_VALUE)
            .build();

    // Act
    Insert newInsert =
        Insert.newBuilder(existingInsert).clearValue("double").clearValue("unknown_column").build();

    // Assert
    assertThat(newInsert.forNamespace()).hasValue(NAMESPACE_1);
    assertThat(newInsert.forTable()).hasValue(TABLE_1);
    Assertions.<Key>assertThat(newInsert.getPartitionKey()).isEqualTo(partitionKey1);
    assertThat(newInsert.getClusteringKey()).isEmpty();
    assertThat(newInsert.getColumns().size()).isEqualTo(1);
    assertThat(newInsert.getColumns().get("bool").getBooleanValue()).isTrue();
  }

  @Test
  public void build_FromExistingAndClearClusteringKey_ShouldBuildInsertWithoutClusteringKey() {
    // Arrange
    Insert existingInsert =
        Insert.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .build();

    // Act
    Insert newInsert = Insert.newBuilder(existingInsert).clearClusteringKey().build();

    // Assert
    assertThat(newInsert.forNamespace()).hasValue(NAMESPACE_1);
    assertThat(newInsert.forTable()).hasValue(TABLE_1);
    Assertions.<Key>assertThat(newInsert.getPartitionKey()).isEqualTo(partitionKey1);
    assertThat(newInsert.getClusteringKey()).isEmpty();
    assertThat(newInsert.getColumns()).isEmpty();
  }

  @Test
  public void build_FromExistingAndClearNamespace_ShouldBuildInsertWithoutNamespace() {
    // Arrange
    Insert existingInsert =
        Insert.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .clusteringKey(clusteringKey1)
            .build();

    // Act
    Insert newInsert = Insert.newBuilder(existingInsert).clearNamespace().build();

    // Assert
    assertThat(newInsert.forNamespace()).isEmpty();
    assertThat(newInsert.forTable()).hasValue(TABLE_1);
    Assertions.<Key>assertThat(newInsert.getPartitionKey()).isEqualTo(partitionKey1);
    assertThat(newInsert.getClusteringKey()).hasValue(clusteringKey1);
    assertThat(newInsert.getColumns()).isEmpty();
  }

  @Test
  public void build_WithOutOfRangeFractionalSecondForTimeValues_ShouldTruncateTimeRelatedValues() {
    // Arrange
    LocalTime timeWithSubMicros = LocalTime.of(12, 30, 45, 123_456_789);
    LocalDateTime timestampWithSubMillis = LocalDateTime.of(2024, 1, 15, 12, 30, 45, 123_456_789);
    Instant timestampTZWithSubMillis = timestampWithSubMillis.toInstant(ZoneOffset.UTC);

    // Act
    Insert insert =
        Insert.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .timeValue("time", timeWithSubMicros)
            .timestampValue("timestamp", timestampWithSubMillis)
            .timestampTZValue("timestamptz", timestampTZWithSubMillis)
            .build();

    // Assert
    assertThat(insert.getColumns().get("time").getTimeValue())
        .isEqualTo(timeWithSubMicros.truncatedTo(ChronoUnit.MICROS));
    assertThat(insert.getColumns().get("timestamp").getTimestampValue())
        .isEqualTo(timestampWithSubMillis.truncatedTo(ChronoUnit.MILLIS));
    assertThat(insert.getColumns().get("timestamptz").getTimestampTZValue())
        .isEqualTo(timestampTZWithSubMillis.truncatedTo(ChronoUnit.MILLIS));
  }

  @Test
  public void
      build_FromExistingWithOutOfRangeFractionalSecondForTimeValues_ShouldTruncateTimeRelatedValues() {
    // Arrange
    Insert existingInsert =
        Insert.newBuilder()
            .namespace(NAMESPACE_1)
            .table(TABLE_1)
            .partitionKey(partitionKey1)
            .build();

    LocalTime timeWithSubMicros = LocalTime.of(12, 30, 45, 123_456_789);
    LocalDateTime timestampWithSubMillis = LocalDateTime.of(2024, 1, 15, 12, 30, 45, 123_456_789);
    Instant timestampTZWithSubMillis = timestampWithSubMillis.toInstant(ZoneOffset.UTC);

    // Act
    Insert insert =
        Insert.newBuilder(existingInsert)
            .timeValue("time", timeWithSubMicros)
            .timestampValue("timestamp", timestampWithSubMillis)
            .timestampTZValue("timestamptz", timestampTZWithSubMillis)
            .build();

    // Assert
    assertThat(insert.getColumns().get("time").getTimeValue())
        .isEqualTo(timeWithSubMicros.truncatedTo(ChronoUnit.MICROS));
    assertThat(insert.getColumns().get("timestamp").getTimestampValue())
        .isEqualTo(timestampWithSubMillis.truncatedTo(ChronoUnit.MILLIS));
    assertThat(insert.getColumns().get("timestamptz").getTimestampTZValue())
        .isEqualTo(timestampTZWithSubMillis.truncatedTo(ChronoUnit.MILLIS));
  }
}

package com.scalar.db.storage.objectstorage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.core.type.TypeReference;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class SerializerTest {
  private static final TypeReference<Map<String, String>> TYPE =
      new TypeReference<Map<String, String>>() {};

  // ASCII, Japanese characters in the Basic Multilingual Plane (BMP), and an emoji and a kanji
  // outside the BMP
  @ParameterizedTest
  @ValueSource(strings = {"text", "\u65e5\u672c\u8a9e", "\ud83d\ude00", "\ud842\udfb7"})
  public void serialize_TextGiven_ShouldWriteCharactersInUtf8WithoutEscaping(String text) {
    // Arrange

    // Act
    byte[] actual = Serializer.serialize(Collections.singletonMap("key", text));

    // Assert
    assertThat(actual).isEqualTo(("{\"key\":\"" + text + "\"}").getBytes(StandardCharsets.UTF_8));
    assertThat(Serializer.deserialize(actual, TYPE)).containsEntry("key", text);
  }

  @Test
  public void deserialize_EscapedSurrogatePairGiven_ShouldReturnOriginalCharacter() {
    // Arrange
    byte[] json = "{\"key\":\"\\ud83d\\ude00\"}".getBytes(StandardCharsets.UTF_8);

    // Act
    Map<String, String> actual = Serializer.deserialize(json, TYPE);

    // Assert
    assertThat(actual).containsEntry("key", "\ud83d\ude00");
  }

  @Test
  public void serialize_UnpairedSurrogateGiven_ShouldPreserveIt() {
    // Arrange
    String text = "a\ud83d";

    // Act
    byte[] actual = Serializer.serialize(Collections.singletonMap("key", text));

    // Assert
    assertThat(Serializer.deserialize(actual, TYPE)).containsEntry("key", text);
  }

  @Test
  public void deserialize_InvalidUtf8Given_ShouldThrowRuntimeException() {
    // Arrange
    byte[] json = {'{', '"', 'k', '"', ':', '"', (byte) 0xb5, '"', '}'};

    // Act Assert
    assertThatThrownBy(() -> Serializer.deserialize(json, TYPE))
        .isInstanceOf(RuntimeException.class);
  }
}

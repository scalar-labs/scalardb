package com.scalar.db.storage.objectstorage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import com.scalar.db.config.DatabaseConfig;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class ObjectStorageWrapperIntegrationTest {
  private static final Logger logger =
      LoggerFactory.getLogger(ObjectStorageWrapperIntegrationTest.class);

  private static final String TEST_NAME = "object_storage_wrapper_integration_test";
  private static final String TEST_KEY1 = "test-key1";
  private static final String TEST_KEY2 = "test-key2";
  private static final String TEST_KEY3 = "test-key3";
  private static final String TEST_KEY_PREFIX = "test-key";
  private static final byte[] TEST_OBJECT1 = bytes("test-object1");
  private static final byte[] TEST_OBJECT2 = bytes("test-object2");
  private static final byte[] TEST_OBJECT3 = bytes("test-object3");
  private static final int BLOB_STORAGE_LIST_MAX_KEYS = 5000;
  private static final int CLOUD_STORAGE_LIST_MAX_KEYS = 1000;
  private static final int S3_LIST_MAX_KEYS = 1000;

  private ObjectStorageWrapper wrapper;
  private int listMaxKeys;

  @BeforeAll
  public void beforeAll() throws ObjectStorageWrapperException {
    Properties properties = getProperties(TEST_NAME);
    ObjectStorageConfig objectStorageConfig =
        ObjectStorageUtils.getObjectStorageConfig(new DatabaseConfig(properties));
    wrapper = ObjectStorageWrapperFactory.create(objectStorageConfig);
    createObjects();

    if (ObjectStorageEnv.isBlobStorage()) {
      listMaxKeys = BLOB_STORAGE_LIST_MAX_KEYS;
    } else if (ObjectStorageEnv.isCloudStorage()) {
      listMaxKeys = CLOUD_STORAGE_LIST_MAX_KEYS;
    } else if (ObjectStorageEnv.isS3()) {
      listMaxKeys = S3_LIST_MAX_KEYS;
    } else {
      throw new AssertionError();
    }
  }

  @AfterAll
  public void afterAll() {
    try {
      deleteObjects();
    } catch (Exception e) {
      logger.warn("Failed to delete objects", e);
    }

    try {
      if (wrapper != null) {
        wrapper.close();
      }
    } catch (Exception e) {
      logger.warn("Failed to close wrapper", e);
    }
  }

  protected Properties getProperties(String testName) {
    return ObjectStorageEnv.getProperties(testName);
  }

  private void createObjects() throws ObjectStorageWrapperException {
    wrapper.insert(TEST_KEY1, TEST_OBJECT1);
    wrapper.insert(TEST_KEY2, TEST_OBJECT2);
    wrapper.insert(TEST_KEY3, TEST_OBJECT3);
  }

  protected void deleteObjects() throws ObjectStorageWrapperException {
    wrapper.delete(TEST_KEY1);
    wrapper.delete(TEST_KEY2);
    wrapper.delete(TEST_KEY3);
  }

  private static byte[] bytes(String string) {
    return string.getBytes(StandardCharsets.UTF_8);
  }

  private static byte[] allByteValues(boolean descending) {
    byte[] bytes = new byte[256];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (descending ? 255 - i : i);
    }
    return bytes;
  }

  @Test
  public void get_ExistingObjectKeyGiven_ShouldReturnCorrectObject() throws Exception {
    // Arrange

    // Act
    Optional<ObjectStorageWrapperResponse> response = wrapper.get(TEST_KEY1);

    // Assert
    assertThat(response.isPresent()).isTrue();
    assertThat(response.get().getPayload()).isEqualTo(TEST_OBJECT1);
  }

  @Test
  public void get_NonExistingObjectKeyGiven_ShouldReturnEmptyOptional() throws Exception {
    // Arrange

    // Act
    Optional<ObjectStorageWrapperResponse> response = wrapper.get("non-existing-key");

    // Assert
    assertThat(response.isPresent()).isFalse();
  }

  @Test
  public void insert_NewObjectKeyGiven_ShouldInsertObjectSuccessfully() throws Exception {
    // Arrange
    String objectKey = "new-object-key";
    byte[] object = bytes("new-object");

    try {
      // Act
      wrapper.insert(objectKey, object);

      // Assert
      Optional<ObjectStorageWrapperResponse> response = wrapper.get(objectKey);
      assertThat(response.isPresent()).isTrue();
      assertThat(response.get().getPayload()).isEqualTo(object);
    } finally {
      wrapper.delete(objectKey);
    }
  }

  @Test
  public void insertAndUpdate_ObjectNotValidAsUtf8Given_ShouldStoreBytesAsTheyAre()
      throws Exception {
    // Arrange
    String objectKey = "binary-object-key";
    byte[] object = allByteValues(false);
    byte[] updatedObject = allByteValues(true);

    try {
      // Act Assert
      wrapper.insert(objectKey, object);
      Optional<ObjectStorageWrapperResponse> response1 = wrapper.get(objectKey);
      assertThat(response1.isPresent()).isTrue();
      assertThat(response1.get().getPayload()).isEqualTo(object);

      wrapper.update(objectKey, updatedObject, response1.get().getVersion());
      Optional<ObjectStorageWrapperResponse> response2 = wrapper.get(objectKey);
      assertThat(response2.isPresent()).isTrue();
      assertThat(response2.get().getPayload()).isEqualTo(updatedObject);
    } finally {
      wrapper.delete(objectKey);
    }
  }

  @Test
  public void insert_ExistingObjectKeyGiven_ShouldThrowPreconditionFailedException() {
    // Arrange

    // Act Assert
    assertThatCode(() -> wrapper.insert(TEST_KEY2, bytes("another-object")))
        .isInstanceOf(PreconditionFailedException.class);
  }

  @Test
  public void update_ExistingObjectKeyGiven_ShouldUpdateObjectSuccessfully() throws Exception {
    // Arrange
    byte[] updatedObject = bytes("updated-object2");
    Optional<ObjectStorageWrapperResponse> response1 = wrapper.get(TEST_KEY2);
    assertThat(response1.isPresent()).isTrue();
    String version = response1.get().getVersion();

    try {
      // Act
      wrapper.update(TEST_KEY2, updatedObject, version);

      // Assert
      Optional<ObjectStorageWrapperResponse> response2 = wrapper.get(TEST_KEY2);
      assertThat(response2.isPresent()).isTrue();
      assertThat(response2.get().getPayload()).isEqualTo(updatedObject);
    } finally {
      wrapper.delete(TEST_KEY2);
      wrapper.insert(TEST_KEY2, TEST_OBJECT2);
    }
  }

  @Test
  public void update_NonExistingObjectKeyGiven_ShouldThrowPreconditionFailedException() {
    // Arrange
    String objectKey = "non-existing-key";

    // Act Assert
    assertThatCode(() -> wrapper.update(objectKey, bytes("some-object"), "123456789"))
        .isInstanceOf(PreconditionFailedException.class);
  }

  @Test
  public void update_WrongVersionGiven_ShouldThrowPreconditionFailedException() {
    // Arrange
    String wrongVersion = "123456789";

    // Act Assert
    assertThatCode(() -> wrapper.update(TEST_KEY2, bytes("another-object"), wrongVersion))
        .isInstanceOf(PreconditionFailedException.class);
  }

  @Test
  public void delete_ExistingObjectKeyGiven_ShouldDeleteObjectSuccessfully() throws Exception {
    // Arrange
    Optional<ObjectStorageWrapperResponse> response1 = wrapper.get(TEST_KEY3);
    assertThat(response1.isPresent()).isTrue();

    try {
      // Act
      wrapper.delete(TEST_KEY3);

      // Assert
      Optional<ObjectStorageWrapperResponse> response2 = wrapper.get(TEST_KEY3);
      assertThat(response2.isPresent()).isFalse();
    } finally {
      wrapper.insert(TEST_KEY3, TEST_OBJECT3);
    }
  }

  @Test
  public void delete_NonExistingObjectKeyGiven_ShouldThrowPreconditionFailedException() {
    // Arrange
    String objectKey = "non-existing-key";

    // Act Assert
    assertThatCode(() -> wrapper.delete(objectKey)).isInstanceOf(PreconditionFailedException.class);
  }

  @Test
  public void delete_ExistingObjectKeyWithCorrectVersionGiven_ShouldDeleteObjectSuccessfully()
      throws Exception {
    // Arrange
    Optional<ObjectStorageWrapperResponse> response1 = wrapper.get(TEST_KEY1);
    assertThat(response1.isPresent()).isTrue();
    String version = response1.get().getVersion();

    try {
      // Act
      wrapper.delete(TEST_KEY1, version);

      // Assert
      Optional<ObjectStorageWrapperResponse> response2 = wrapper.get(TEST_KEY1);
      assertThat(response2.isPresent()).isFalse();
    } finally {
      wrapper.insert(TEST_KEY1, TEST_OBJECT1);
    }
  }

  @Test
  public void delete_ExistingObjectKeyWithWrongVersionGiven_ShouldThrowPreconditionFailedException()
      throws Exception {
    // Arrange
    Optional<ObjectStorageWrapperResponse> response1 = wrapper.get(TEST_KEY1);
    assertThat(response1.isPresent()).isTrue();
    String wrongVersion = "123456789";

    // Act Assert
    assertThatCode(() -> wrapper.delete(TEST_KEY1, wrongVersion))
        .isInstanceOf(PreconditionFailedException.class);
  }

  @Test
  public void getKeys_WithPrefix_ShouldReturnCorrectKeys() throws Exception {
    // Arrange

    // Act
    Set<String> keys = wrapper.getKeys(TEST_KEY_PREFIX);

    // Assert
    assertThat(keys).containsExactlyInAnyOrder(TEST_KEY1, TEST_KEY2, TEST_KEY3);
  }

  @Test
  public void getKeys_WithNonExistingPrefix_ShouldReturnEmptySet() throws Exception {
    // Arrange
    String nonExistingPrefix = "non-existing-prefix";

    // Act
    Set<String> keys = wrapper.getKeys(nonExistingPrefix);

    // Assert
    assertThat(keys).isEmpty();
  }

  @Test
  public void getKeys_WithPrefixForTheNumberOfObjectsExceedingTheListLimit_ShouldReturnAllKeys()
      throws Exception {
    String prefix = "prefix-";
    int numberOfObjects = listMaxKeys + 1;
    try {
      // Arrange
      for (int i = 0; i < numberOfObjects; i++) {
        wrapper.insert(prefix + i, bytes("object-" + i));
      }

      // Act
      Set<String> keys = wrapper.getKeys(prefix);

      // Assert
      assertThat(keys.size()).isEqualTo(numberOfObjects);
      for (int i = 0; i < numberOfObjects; i++) {
        assertThat(keys).contains(prefix + i);
      }
    } finally {
      for (int i = 0; i < numberOfObjects; i++) {
        try {
          wrapper.delete(prefix + i);
        } catch (PreconditionFailedException e) {
          // The object may not exist if the setup failed partially, so do nothing
        }
      }
    }
  }

  @Test
  public void deleteByPrefix_WithExistingPrefix_ShouldDeleteObjectsSuccessfully() throws Exception {
    // Arrange

    try {
      // Act
      wrapper.deleteByPrefix(TEST_KEY_PREFIX);

      // Assert
      Set<String> keys = wrapper.getKeys(TEST_KEY_PREFIX);
      assertThat(keys).isEmpty();
    } finally {
      createObjects();
    }
  }

  @Test
  public void deleteByPrefix_WithNonExistingPrefix_ShouldDoNothing() throws Exception {
    // Arrange
    String nonExistingPrefix = "non-existing-prefix";

    // Act
    wrapper.deleteByPrefix(nonExistingPrefix);

    // Assert
    Set<String> keys = wrapper.getKeys(TEST_KEY_PREFIX);
    assertThat(keys).containsExactlyInAnyOrder(TEST_KEY1, TEST_KEY2, TEST_KEY3);
  }

  @Test
  public void
      deleteByPrefix_WithPrefixForTheNumberOfObjectsExceedingTheListLimit_ShouldDeleteAllObjects()
          throws Exception {
    String prefix = "prefix-";
    int numberOfObjects = listMaxKeys + 1;
    try {
      // Arrange
      for (int i = 0; i < numberOfObjects; i++) {
        wrapper.insert(prefix + i, bytes("object-" + i));
      }

      // Act
      wrapper.deleteByPrefix(prefix);

      // Assert
      Set<String> keys = wrapper.getKeys(prefix);
      assertThat(keys).isEmpty();
    } finally {
      for (int i = 0; i < numberOfObjects; i++) {
        try {
          wrapper.delete(prefix + i);
        } catch (PreconditionFailedException e) {
          // The object may have already been deleted, so do nothing
        }
      }
    }
  }

  @Test
  public void close_ShouldNotThrowException() {
    // Arrange
    Properties properties = getProperties(TEST_NAME);
    ObjectStorageConfig objectStorageConfig =
        ObjectStorageUtils.getObjectStorageConfig(new DatabaseConfig(properties));
    ObjectStorageWrapper wrapper = ObjectStorageWrapperFactory.create(objectStorageConfig);

    // Act Assert
    assertThatCode(wrapper::close).doesNotThrowAnyException();
  }
}

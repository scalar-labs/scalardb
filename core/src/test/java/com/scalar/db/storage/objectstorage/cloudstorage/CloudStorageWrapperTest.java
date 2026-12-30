package com.scalar.db.storage.objectstorage.cloudstorage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.paging.Page;
import com.google.cloud.PageImpl;
import com.google.cloud.ServiceOptions;
import com.google.cloud.WriteChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.scalar.db.storage.objectstorage.ConflictOccurredException;
import com.scalar.db.storage.objectstorage.ObjectStorageWrapperException;
import com.scalar.db.storage.objectstorage.ObjectStorageWrapperResponse;
import com.scalar.db.storage.objectstorage.PreconditionFailedException;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class CloudStorageWrapperTest {
  private static final String METADATA_NAMESPACE = "scalardb";
  private static final String PROJECT_ID = "project_id";
  private static final String BUCKET = "bucket";
  private static final String ANY_OBJECT_KEY = "any_object_key";
  private static final String ANY_PREFIX = "any_prefix/";
  // Not valid as UTF-8, to verify that the wrapper passes bytes through as they are
  private static final byte[] ANY_DATA = {0x28, (byte) 0xb5, 0x2f, (byte) 0xfd, 0x00};
  private static final long ANY_GENERATION = 12345L;
  private static final long ANY_UPDATED_GENERATION = 12346L;
  private static final byte[] ANY_UPDATED_DATA = {0x28, (byte) 0xb5, 0x2f, (byte) 0xfd, 0x01};

  @Mock private CloudStorageConfig config;
  @Mock private Storage storage;
  @Mock private Storage nonRetryingStorage;
  private CloudStorageWrapper wrapper;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();

    when(config.getMetadataNamespace()).thenReturn(METADATA_NAMESPACE);
    when(config.getProjectId()).thenReturn(PROJECT_ID);
    when(config.getBucket()).thenReturn(BUCKET);
    when(config.getUploadChunkSizeBytes()).thenReturn(Optional.empty());
    wrapper = new CloudStorageWrapper(config, storage, nonRetryingStorage);
  }

  @Test
  public void get_ExistingObjectKeyGiven_ShouldReturnObjectData() throws Exception {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    Blob blob = mock(Blob.class);
    when(storage.get(blobId)).thenReturn(blob);
    when(blob.getGeneration()).thenReturn(ANY_GENERATION);
    when(storage.readAllBytes(blobId, Storage.BlobSourceOption.generationMatch(ANY_GENERATION)))
        .thenReturn(ANY_DATA);

    // Act
    Optional<ObjectStorageWrapperResponse> result = wrapper.get(ANY_OBJECT_KEY);

    // Assert
    verify(storage).get(blobId);
    verify(storage).readAllBytes(blobId, Storage.BlobSourceOption.generationMatch(ANY_GENERATION));
    assertThat(result).isPresent();
    assertThat(result.get().getPayload()).isEqualTo(ANY_DATA);
    assertThat(result.get().getVersion()).isEqualTo(String.valueOf(ANY_GENERATION));
  }

  @Test
  public void get_NonExistingObjectKeyGiven_ShouldReturnEmptyOptional() throws Exception {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    when(storage.get(blobId)).thenReturn(null);

    // Act
    Optional<ObjectStorageWrapperResponse> result = wrapper.get(ANY_OBJECT_KEY);

    // Assert
    assertThat(result).isNotPresent();
  }

  @Test
  public void get_StorageExceptionThrown_ShouldThrowObjectStorageWrapperException() {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    when(storage.get(blobId)).thenThrow(new StorageException(500, "Any Error"));

    // Act Assert
    assertThatCode(() -> wrapper.get(ANY_OBJECT_KEY))
        .isInstanceOf(ObjectStorageWrapperException.class);
  }

  @Test
  public void get_WhenObjectDeletedAfterMetadataRetrieved_ShouldReturnEmptyOptional()
      throws Exception {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    Blob blob = mock(Blob.class);
    when(storage.get(blobId)).thenReturn(blob);
    when(blob.getGeneration()).thenReturn(ANY_GENERATION);
    when(storage.readAllBytes(blobId, Storage.BlobSourceOption.generationMatch(ANY_GENERATION)))
        .thenThrow(new StorageException(CloudStorageErrorCode.NOT_FOUND.get(), "Not Found"));

    // Act
    Optional<ObjectStorageWrapperResponse> result = wrapper.get(ANY_OBJECT_KEY);

    // Assert
    assertThat(result).isNotPresent();
  }

  @Test
  public void get_WhenObjectUpdatedAfterMetadataRetrieved_ShouldRetryAndReturnUpdatedObjectData()
      throws Exception {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    Blob blob = mock(Blob.class);
    when(storage.get(blobId)).thenReturn(blob);
    when(blob.getGeneration()).thenReturn(ANY_GENERATION, ANY_UPDATED_GENERATION);
    when(storage.readAllBytes(blobId, Storage.BlobSourceOption.generationMatch(ANY_GENERATION)))
        .thenThrow(
            new StorageException(
                CloudStorageErrorCode.PRECONDITION_FAILED.get(), "Precondition Failed"));
    when(storage.readAllBytes(
            blobId, Storage.BlobSourceOption.generationMatch(ANY_UPDATED_GENERATION)))
        .thenReturn(ANY_UPDATED_DATA);

    // Act
    Optional<ObjectStorageWrapperResponse> result = wrapper.get(ANY_OBJECT_KEY);

    // Assert
    verify(storage, times(2)).get(blobId);
    assertThat(result).isPresent();
    assertThat(result.get().getPayload()).isEqualTo(ANY_UPDATED_DATA);
    assertThat(result.get().getVersion()).isEqualTo(String.valueOf(ANY_UPDATED_GENERATION));
  }

  @Test
  public void get_WhenObjectUpdatedRepeatedly_ShouldThrowConflictOccurredException() {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    Blob blob = mock(Blob.class);
    when(storage.get(blobId)).thenReturn(blob);
    when(blob.getGeneration()).thenReturn(ANY_GENERATION);
    when(storage.readAllBytes(blobId, Storage.BlobSourceOption.generationMatch(ANY_GENERATION)))
        .thenThrow(
            new StorageException(
                CloudStorageErrorCode.PRECONDITION_FAILED.get(), "Precondition Failed"));

    // Act Assert
    assertThatCode(() -> wrapper.get(ANY_OBJECT_KEY)).isInstanceOf(ConflictOccurredException.class);
    verify(storage, times(CloudStorageWrapper.GET_MAX_RETRY_COUNT + 1)).get(blobId);
  }

  @Test
  public void
      get_WhenStorageExceptionThrownWhileDownloadingPayload_ShouldThrowObjectStorageWrapperException() {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    Blob blob = mock(Blob.class);
    when(storage.get(blobId)).thenReturn(blob);
    when(blob.getGeneration()).thenReturn(ANY_GENERATION);
    when(storage.readAllBytes(blobId, Storage.BlobSourceOption.generationMatch(ANY_GENERATION)))
        .thenThrow(new StorageException(500, "Any Error"));

    // Act Assert
    assertThatCode(() -> wrapper.get(ANY_OBJECT_KEY))
        .isInstanceOf(ObjectStorageWrapperException.class);
    verify(storage).get(blobId);
  }

  @Test
  public void getKeys_PrefixGiven_ShouldReturnObjectKeys() throws Exception {
    // Arrange
    String objectKey1 = ANY_PREFIX + "test1/object1";
    String objectKey2 = ANY_PREFIX + "test1/object2";
    String objectKey3 = ANY_PREFIX + "test2/object3";

    Blob blob1 = mock(Blob.class);
    Blob blob2 = mock(Blob.class);
    Blob blob3 = mock(Blob.class);
    when(blob1.getName()).thenReturn(objectKey1);
    when(blob2.getName()).thenReturn(objectKey2);
    when(blob3.getName()).thenReturn(objectKey3);

    Page<Blob> page = pageOf(Arrays.asList(blob1, blob2, blob3));
    when(storage.list(eq(BUCKET), any(Storage.BlobListOption.class))).thenReturn(page);

    // Act
    Set<String> result = wrapper.getKeys(ANY_PREFIX);

    // Assert
    assertThat(result).containsExactlyInAnyOrder(objectKey1, objectKey2, objectKey3);
  }

  @Test
  public void getKeys_NoObjectsWithPrefix_ShouldReturnEmptySet() throws Exception {
    // Arrange
    Page<Blob> page = pageOf(Collections.emptyList());
    when(storage.list(eq(BUCKET), any(Storage.BlobListOption.class))).thenReturn(page);

    // Act
    Set<String> result = wrapper.getKeys(ANY_PREFIX);

    // Assert
    assertThat(result).isEmpty();
  }

  @Test
  public void getKeys_StorageExceptionThrown_ShouldThrowObjectStorageWrapperException() {
    // Arrange
    when(storage.list(eq(BUCKET), any(Storage.BlobListOption.class)))
        .thenThrow(new StorageException(500, "Any Error"));

    // Act Assert
    assertThatCode(() -> wrapper.getKeys(ANY_PREFIX))
        .isInstanceOf(ObjectStorageWrapperException.class);
  }

  @Test
  public void insert_NonExistingObjectKeyGiven_ShouldInsertObject() throws Exception {
    // Arrange
    WriteChannel writeChannel = mock(WriteChannel.class);
    ByteArrayOutputStream written = new ByteArrayOutputStream();
    doAnswer(
            invocation -> {
              ByteBuffer buffer = invocation.getArgument(0);
              byte[] bytes = new byte[buffer.remaining()];
              buffer.get(bytes);
              written.write(bytes, 0, bytes.length);
              return bytes.length;
            })
        .when(writeChannel)
        .write(any(ByteBuffer.class));
    when(storage.writer(any(BlobInfo.class), any(Storage.BlobWriteOption.class)))
        .thenReturn(writeChannel);

    // Act
    wrapper.insert(ANY_OBJECT_KEY, ANY_DATA);

    // Assert
    verify(storage).writer(any(BlobInfo.class), any(Storage.BlobWriteOption.class));
    assertThat(written.toByteArray()).isEqualTo(ANY_DATA);
  }

  @Test
  public void insert_PreconditionFailed_ShouldThrowPreconditionFailedException() {
    // Arrange
    when(storage.writer(any(BlobInfo.class), any(Storage.BlobWriteOption.class)))
        .thenThrow(new StorageException(412, "Any Error"));

    // Act Assert
    assertThatCode(() -> wrapper.insert(ANY_OBJECT_KEY, ANY_DATA))
        .isInstanceOf(PreconditionFailedException.class);
  }

  @Test
  public void insert_OtherStorageExceptionThrown_ShouldThrowObjectStorageWrapperException() {
    // Arrange
    when(storage.writer(any(BlobInfo.class), any(Storage.BlobWriteOption.class)))
        .thenThrow(new StorageException(500, "Any Error"));

    // Act Assert
    assertThatCode(() -> wrapper.insert(ANY_OBJECT_KEY, ANY_DATA))
        .isInstanceOf(ObjectStorageWrapperException.class);
  }

  @Test
  public void update_ExistingObjectKeyGiven_ShouldUpdateObject() throws Exception {
    // Arrange
    WriteChannel writeChannel = mock(WriteChannel.class);
    ByteArrayOutputStream written = new ByteArrayOutputStream();
    doAnswer(
            invocation -> {
              ByteBuffer buffer = invocation.getArgument(0);
              byte[] bytes = new byte[buffer.remaining()];
              buffer.get(bytes);
              written.write(bytes, 0, bytes.length);
              return bytes.length;
            })
        .when(writeChannel)
        .write(any(ByteBuffer.class));
    when(storage.writer(any(BlobInfo.class), any(Storage.BlobWriteOption.class)))
        .thenReturn(writeChannel);

    // Act
    wrapper.update(ANY_OBJECT_KEY, ANY_DATA, String.valueOf(ANY_GENERATION));

    // Assert
    verify(storage).writer(any(BlobInfo.class), any(Storage.BlobWriteOption.class));
    assertThat(written.toByteArray()).isEqualTo(ANY_DATA);
  }

  @Test
  public void update_PreconditionFailed_ShouldThrowPreconditionFailedException() {
    // Arrange
    when(storage.writer(any(BlobInfo.class), any(Storage.BlobWriteOption.class)))
        .thenThrow(new StorageException(412, "Any Error"));

    // Act Assert
    assertThatCode(() -> wrapper.update(ANY_OBJECT_KEY, ANY_DATA, String.valueOf(ANY_GENERATION)))
        .isInstanceOf(PreconditionFailedException.class);
  }

  @Test
  public void update_OtherStorageExceptionThrown_ShouldThrowObjectStorageWrapperException() {
    // Arrange
    when(storage.writer(any(BlobInfo.class), any(Storage.BlobWriteOption.class)))
        .thenThrow(new StorageException(500, "Any Error"));

    // Act Assert
    assertThatCode(() -> wrapper.update(ANY_OBJECT_KEY, ANY_DATA, String.valueOf(ANY_GENERATION)))
        .isInstanceOf(ObjectStorageWrapperException.class);
  }

  @Test
  public void delete_ExistingObjectKeyGiven_ShouldDeleteObject() throws Exception {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    when(storage.delete(blobId)).thenReturn(true);

    // Act
    wrapper.delete(ANY_OBJECT_KEY);

    // Assert
    verify(storage).delete(blobId);
  }

  @Test
  public void delete_NonExistingObjectKeyGiven_ShouldThrowPreconditionFailedException() {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    when(storage.delete(blobId)).thenReturn(false);

    // Act Assert
    assertThatCode(() -> wrapper.delete(ANY_OBJECT_KEY))
        .isInstanceOf(PreconditionFailedException.class);
  }

  @Test
  public void delete_OtherStorageExceptionThrown_ShouldThrowObjectStorageWrapperException() {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    when(storage.delete(blobId)).thenThrow(new StorageException(500, "Any Error"));

    // Act Assert
    assertThatCode(() -> wrapper.delete(ANY_OBJECT_KEY))
        .isInstanceOf(ObjectStorageWrapperException.class);
  }

  @Test
  public void
      constructor_StorageOptionsGiven_ShouldUseStorageWithoutRetriesOnlyForDeleteWithVersion()
          throws Exception {
    // Arrange
    StorageOptions options = mock(StorageOptions.class);
    StorageOptions.Builder builder = mock(StorageOptions.Builder.class);
    StorageOptions nonRetryingOptions = mock(StorageOptions.class);
    when(options.getService()).thenReturn(storage);
    when(options.toBuilder()).thenReturn(builder);
    when(builder.setRetrySettings(any())).thenReturn(builder);
    when(builder.build()).thenReturn(nonRetryingOptions);
    when(nonRetryingOptions.getService()).thenReturn(nonRetryingStorage);

    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    when(storage.delete(blobId)).thenReturn(true);
    when(nonRetryingStorage.delete(eq(blobId), any(Storage.BlobSourceOption.class)))
        .thenReturn(true);

    // Act
    CloudStorageWrapper wrapperWithOptions = new CloudStorageWrapper(config, options);
    wrapperWithOptions.delete(ANY_OBJECT_KEY);
    wrapperWithOptions.delete(ANY_OBJECT_KEY, String.valueOf(ANY_GENERATION));

    // Assert
    verify(builder).setRetrySettings(ServiceOptions.getNoRetrySettings());
    verify(storage).delete(blobId);
    verify(storage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption.class));
    verify(nonRetryingStorage).delete(eq(blobId), any(Storage.BlobSourceOption.class));
  }

  @Test
  public void delete_WithVersion_ExistingObjectKeyGiven_ShouldDeleteObject() throws Exception {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    when(nonRetryingStorage.delete(eq(blobId), any(Storage.BlobSourceOption.class)))
        .thenReturn(true);

    // Act
    wrapper.delete(ANY_OBJECT_KEY, String.valueOf(ANY_GENERATION));

    // Assert
    verify(nonRetryingStorage).delete(eq(blobId), any(Storage.BlobSourceOption.class));
    verify(storage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption.class));
  }

  @Test
  public void
      delete_WithVersion_NonExistingObjectKeyGiven_ShouldThrowPreconditionFailedException() {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    when(nonRetryingStorage.delete(eq(blobId), any(Storage.BlobSourceOption.class)))
        .thenReturn(false);

    // Act Assert
    assertThatCode(() -> wrapper.delete(ANY_OBJECT_KEY, String.valueOf(ANY_GENERATION)))
        .isInstanceOf(PreconditionFailedException.class);
  }

  @Test
  public void delete_WithVersion_PreconditionFailed_ShouldThrowPreconditionFailedException() {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    when(nonRetryingStorage.delete(eq(blobId), any(Storage.BlobSourceOption.class)))
        .thenThrow(new StorageException(412, "Any Error"));

    // Act Assert
    assertThatCode(() -> wrapper.delete(ANY_OBJECT_KEY, String.valueOf(ANY_GENERATION)))
        .isInstanceOf(PreconditionFailedException.class);
  }

  @Test
  public void
      delete_WithVersion_OtherStorageExceptionThrown_ShouldThrowObjectStorageWrapperException() {
    // Arrange
    BlobId blobId = BlobId.of(BUCKET, ANY_OBJECT_KEY);
    when(nonRetryingStorage.delete(eq(blobId), any(Storage.BlobSourceOption.class)))
        .thenThrow(new StorageException(500, "Any Error"));

    // Act Assert
    assertThatCode(() -> wrapper.delete(ANY_OBJECT_KEY, String.valueOf(ANY_GENERATION)))
        .isInstanceOf(ObjectStorageWrapperException.class);
  }

  @Test
  public void deleteByPrefix_PrefixGiven_ShouldDeleteAllObjectsWithThePrefix() throws Exception {
    // Arrange
    String objectKey1 = ANY_PREFIX + "test1/object1";
    String objectKey2 = ANY_PREFIX + "test1/object2";
    String objectKey3 = ANY_PREFIX + "test2/object3";

    Blob blob1 = mock(Blob.class);
    Blob blob2 = mock(Blob.class);
    Blob blob3 = mock(Blob.class);
    when(blob1.getName()).thenReturn(objectKey1);
    when(blob2.getName()).thenReturn(objectKey2);
    when(blob3.getName()).thenReturn(objectKey3);

    Page<Blob> page = pageOf(Arrays.asList(blob1, blob2, blob3));
    when(storage.list(eq(BUCKET), any(Storage.BlobListOption.class))).thenReturn(page);

    StorageBatch batch = mock(StorageBatch.class);
    when(storage.batch()).thenReturn(batch);
    @SuppressWarnings("unchecked")
    StorageBatchResult<Boolean> batchResult = mock(StorageBatchResult.class);
    doReturn(batchResult).when(batch).delete(any(BlobId.class));

    // Act
    wrapper.deleteByPrefix(ANY_PREFIX);

    // Assert
    verify(storage).batch();
    verify(batch).submit();
    verify(batch).delete(BlobId.of(BUCKET, objectKey1));
    verify(batch).delete(BlobId.of(BUCKET, objectKey2));
    verify(batch).delete(BlobId.of(BUCKET, objectKey3));
  }

  @Test
  public void deleteByPrefix_MultiplePagesGiven_ShouldDeleteAllObjectsAcrossPages()
      throws Exception {
    // Arrange
    String objectKey1 = ANY_PREFIX + "test1/object1";
    String objectKey2 = ANY_PREFIX + "test1/object2";
    String objectKey3 = ANY_PREFIX + "test2/object3";

    Blob blob1 = mock(Blob.class);
    Blob blob2 = mock(Blob.class);
    Blob blob3 = mock(Blob.class);
    when(blob1.getName()).thenReturn(objectKey1);
    when(blob2.getName()).thenReturn(objectKey2);
    when(blob3.getName()).thenReturn(objectKey3);

    // Two linked pages, so iterateAll() has to follow the cursor to reach blob3.
    Page<Blob> page = pagesOf(Arrays.asList(blob1, blob2), Collections.singletonList(blob3));
    when(storage.list(eq(BUCKET), any(Storage.BlobListOption.class))).thenReturn(page);

    StorageBatch batch = mock(StorageBatch.class);
    when(storage.batch()).thenReturn(batch);
    @SuppressWarnings("unchecked")
    StorageBatchResult<Boolean> batchResult = mock(StorageBatchResult.class);
    doReturn(batchResult).when(batch).delete(any(BlobId.class));

    // Act
    wrapper.deleteByPrefix(ANY_PREFIX);

    // Assert
    verify(storage).batch();
    verify(batch).submit();
    // Every blob is deleted, including the one only reachable via the second page.
    verify(batch).delete(BlobId.of(BUCKET, objectKey1));
    verify(batch).delete(BlobId.of(BUCKET, objectKey2));
    verify(batch).delete(BlobId.of(BUCKET, objectKey3));
  }

  @Test
  public void
      deleteByPrefix_RetryOfDeletionInBatchFailed_ShouldThrowObjectStorageWrapperException() {
    // Arrange
    String objectKey1 = ANY_PREFIX + "test1/object1";
    String objectKey2 = ANY_PREFIX + "test1/object2";

    Blob blob1 = mock(Blob.class);
    Blob blob2 = mock(Blob.class);
    when(blob1.getName()).thenReturn(objectKey1);
    when(blob2.getName()).thenReturn(objectKey2);
    when(blob2.getGeneration()).thenReturn(2L);

    Page<Blob> page = pageOf(Arrays.asList(blob1, blob2));
    when(storage.list(eq(BUCKET), any(Storage.BlobListOption.class))).thenReturn(page);

    StorageBatch batch = mock(StorageBatch.class);
    when(storage.batch()).thenReturn(batch);
    @SuppressWarnings("unchecked")
    StorageBatchResult<Boolean> batchResult1 = mock(StorageBatchResult.class);
    @SuppressWarnings("unchecked")
    StorageBatchResult<Boolean> batchResult2 = mock(StorageBatchResult.class);
    // The deletion of object1 succeeds, but the deletion of object2 fails
    when(batchResult1.get()).thenReturn(true);
    when(batchResult2.get()).thenThrow(new StorageException(429, "Rate limit exceeded"));
    doReturn(batchResult1).when(batch).delete(BlobId.of(BUCKET, objectKey1));
    doReturn(batchResult2).when(batch).delete(BlobId.of(BUCKET, objectKey2));
    StorageException toThrow = new StorageException(403, "Forbidden");
    when(storage.delete(
            BlobId.of(BUCKET, objectKey2), Storage.BlobSourceOption.generationMatch(2L)))
        .thenThrow(toThrow);

    // Act Assert
    assertThatCode(() -> wrapper.deleteByPrefix(ANY_PREFIX))
        .isExactlyInstanceOf(ObjectStorageWrapperException.class)
        .hasCause(toThrow);
  }

  @Test
  public void deleteByPrefix_DeletionInBatchFailed_ShouldRetryItIndividually() throws Exception {
    // Arrange
    String objectKey1 = ANY_PREFIX + "test1/object1";
    String objectKey2 = ANY_PREFIX + "test1/object2";

    Blob blob1 = mock(Blob.class);
    Blob blob2 = mock(Blob.class);
    when(blob1.getName()).thenReturn(objectKey1);
    when(blob2.getName()).thenReturn(objectKey2);
    when(blob2.getGeneration()).thenReturn(2L);

    Page<Blob> page = pageOf(Arrays.asList(blob1, blob2));
    when(storage.list(eq(BUCKET), any(Storage.BlobListOption.class))).thenReturn(page);

    StorageBatch batch = mock(StorageBatch.class);
    when(storage.batch()).thenReturn(batch);
    @SuppressWarnings("unchecked")
    StorageBatchResult<Boolean> batchResult1 = mock(StorageBatchResult.class);
    @SuppressWarnings("unchecked")
    StorageBatchResult<Boolean> batchResult2 = mock(StorageBatchResult.class);
    // The deletion of object1 succeeds, but the deletion of object2 fails
    when(batchResult1.get()).thenReturn(true);
    when(batchResult2.get()).thenThrow(new StorageException(429, "Rate limit exceeded"));
    doReturn(batchResult1).when(batch).delete(BlobId.of(BUCKET, objectKey1));
    doReturn(batchResult2).when(batch).delete(BlobId.of(BUCKET, objectKey2));
    when(storage.delete(
            BlobId.of(BUCKET, objectKey2), Storage.BlobSourceOption.generationMatch(2L)))
        .thenReturn(true);

    // Act
    wrapper.deleteByPrefix(ANY_PREFIX);

    // Assert
    verify(storage)
        .delete(BlobId.of(BUCKET, objectKey2), Storage.BlobSourceOption.generationMatch(2L));
    // Only the failed deletion is retried
    verify(storage, times(1)).delete(any(BlobId.class), any(Storage.BlobSourceOption.class));
  }

  @Test
  public void deleteByPrefix_BlobOverwrittenBeforeRetryOfDeletion_ShouldNotThrowAnyException()
      throws Exception {
    // Arrange
    String objectKey = ANY_PREFIX + "test1/object1";

    Blob blob = mock(Blob.class);
    when(blob.getName()).thenReturn(objectKey);
    when(blob.getGeneration()).thenReturn(1L);

    Page<Blob> page = pageOf(Collections.singletonList(blob));
    when(storage.list(eq(BUCKET), any(Storage.BlobListOption.class))).thenReturn(page);

    StorageBatch batch = mock(StorageBatch.class);
    when(storage.batch()).thenReturn(batch);
    @SuppressWarnings("unchecked")
    StorageBatchResult<Boolean> batchResult = mock(StorageBatchResult.class);
    when(batchResult.get()).thenThrow(new StorageException(429, "Rate limit exceeded"));
    doReturn(batchResult).when(batch).delete(BlobId.of(BUCKET, objectKey));
    // The blob has been overwritten with a new generation after the listing
    when(storage.delete(BlobId.of(BUCKET, objectKey), Storage.BlobSourceOption.generationMatch(1L)))
        .thenThrow(
            new StorageException(
                CloudStorageErrorCode.PRECONDITION_FAILED.get(), "Precondition failed"));

    // Act Assert
    assertThatCode(() -> wrapper.deleteByPrefix(ANY_PREFIX)).doesNotThrowAnyException();
  }

  @Test
  public void deleteByPrefix_BatchRequestFailed_ShouldRetryAllDeletionsIndividually()
      throws Exception {
    // Arrange
    String objectKey1 = ANY_PREFIX + "test1/object1";
    String objectKey2 = ANY_PREFIX + "test1/object2";

    Blob blob1 = mock(Blob.class);
    Blob blob2 = mock(Blob.class);
    when(blob1.getName()).thenReturn(objectKey1);
    when(blob2.getName()).thenReturn(objectKey2);
    when(blob1.getGeneration()).thenReturn(1L);
    when(blob2.getGeneration()).thenReturn(2L);

    Page<Blob> page = pageOf(Arrays.asList(blob1, blob2));
    when(storage.list(eq(BUCKET), any(Storage.BlobListOption.class))).thenReturn(page);

    StorageBatch batch = mock(StorageBatch.class);
    when(storage.batch()).thenReturn(batch);
    doThrow(new StorageException(0, "Socket write error.")).when(batch).submit();
    when(storage.delete(any(BlobId.class), any(Storage.BlobSourceOption.class))).thenReturn(true);

    // Act
    wrapper.deleteByPrefix(ANY_PREFIX);

    // Assert
    verify(storage)
        .delete(BlobId.of(BUCKET, objectKey1), Storage.BlobSourceOption.generationMatch(1L));
    verify(storage)
        .delete(BlobId.of(BUCKET, objectKey2), Storage.BlobSourceOption.generationMatch(2L));
  }

  @Test
  public void deleteByPrefix_NoObjectsWithPrefix_ShouldDoNothing() throws Exception {
    // Arrange
    Page<Blob> page = pageOf(Collections.emptyList());
    when(storage.list(eq(BUCKET), any(Storage.BlobListOption.class))).thenReturn(page);

    // Act
    wrapper.deleteByPrefix(ANY_PREFIX);

    // Assert
    verify(storage, never()).batch();
  }

  @Test
  public void deleteByPrefix_StorageExceptionThrown_ShouldThrowObjectStorageWrapperException() {
    // Arrange
    when(storage.list(eq(BUCKET), any(Storage.BlobListOption.class)))
        .thenThrow(new StorageException(500, "Any Error"));

    // Act Assert
    assertThatCode(() -> wrapper.deleteByPrefix(ANY_PREFIX))
        .isInstanceOf(ObjectStorageWrapperException.class);
  }

  @Test
  public void close_ShouldCloseTheStorage() throws Exception {
    // Arrange

    // Act
    wrapper.close();

    // Assert
    verify(storage).close();
    verify(nonRetryingStorage).close();
  }

  @Test
  public void close_WhenClosingStorageFails_ShouldStillCloseNonRetryingStorage() throws Exception {
    // Arrange
    Exception exception = new Exception("Any Error");
    doThrow(exception).when(storage).close();

    // Act Assert
    assertThatCode(() -> wrapper.close())
        .isInstanceOf(ObjectStorageWrapperException.class)
        .hasCause(exception);
    verify(nonRetryingStorage).close();
  }

  /**
   * Returns a single terminal {@link Page} holding {@code blobs}. {@link CloudStorageWrapper} only
   * calls {@link Page#iterateAll()}, which on a page with no next-page cursor yields exactly these
   * values without consulting the (unused) fetcher.
   *
   * <p>A real {@link PageImpl} is used rather than a Mockito mock or a hand-written {@code Page}
   * implementation, because under Java 8 neither works. {@code Page} is annotated with JSpecify's
   * {@code @NullMarked}, whose {@code @Target} lists {@code ElementType.MODULE} — an enum constant
   * added in Java 9 — so reading its annotations through Java 8 reflection throws {@code
   * ArrayStoreException: EnumConstantNotPresentExceptionProxy}. That breaks Mockito, which copies
   * the mocked type's annotations onto the generated mock, and it equally breaks any test-source
   * implementation of {@code Page}, because JUnit walks the supertypes of every class in the test
   * source set during discovery. Instantiating an existing implementation avoids both.
   */
  private static Page<Blob> pageOf(Iterable<Blob> blobs) {
    return new PageImpl<>(null, null, blobs);
  }

  /**
   * Returns the first of two linked {@link Page}s, so that {@link Page#iterateAll()} only reaches
   * {@code secondPageBlobs} by following the next-page cursor. The fetcher is a lambda so that the
   * test source set gains no new type: {@code NextPageFetcher} is not {@code @NullMarked} today,
   * but a lambda keeps this helper immune by construction if it ever becomes so — see the JUnit
   * discovery problem described on {@link #pageOf(Iterable)}.
   */
  private static Page<Blob> pagesOf(Iterable<Blob> firstPageBlobs, Iterable<Blob> secondPageBlobs) {
    Page<Blob> secondPage = pageOf(secondPageBlobs);
    return new PageImpl<>(() -> secondPage, "next-page-cursor", firstPageBlobs);
  }
}

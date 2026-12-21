package com.scalar.db.transaction.consensuscommit;

import static com.scalar.db.api.ConditionBuilder.column;
import static com.scalar.db.api.ConditionBuilder.deleteIfExists;
import static com.scalar.db.api.ConditionBuilder.putIfExists;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.scalar.db.api.ConditionalExpression;
import com.scalar.db.api.Consistency;
import com.scalar.db.api.Delete;
import com.scalar.db.api.DistributedStorage;
import com.scalar.db.api.Get;
import com.scalar.db.api.Put;
import com.scalar.db.api.Result;
import com.scalar.db.api.Scan;
import com.scalar.db.api.ScanAll;
import com.scalar.db.api.Scanner;
import com.scalar.db.api.Selection;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.api.TransactionCrudOperable;
import com.scalar.db.api.TransactionState;
import com.scalar.db.common.AbstractScanner;
import com.scalar.db.common.CoreError;
import com.scalar.db.common.ResultImpl;
import com.scalar.db.exception.storage.ExecutionException;
import com.scalar.db.exception.storage.RetriableExecutionException;
import com.scalar.db.exception.transaction.CrudConflictException;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.ValidationConflictException;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.IntColumn;
import com.scalar.db.io.Key;
import com.scalar.db.io.TextColumn;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Future;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class CrudHandlerTest {
  private static final String ANY_NAMESPACE_NAME = "namespace";
  private static final String ANY_TABLE_NAME = "table";
  private static final String ANY_ID_1 = "id1";
  private static final String ANY_ID_2 = "id2";
  private static final String ANY_NAME_1 = "name1";
  private static final String ANY_NAME_2 = "name2";
  private static final String ANY_NAME_3 = "name3";
  private static final String ANY_NAME_4 = "name4";
  private static final String ANY_TEXT_1 = "text1";
  private static final String ANY_TEXT_2 = "text2";
  private static final String ANY_TEXT_3 = "text3";
  private static final String ANY_TEXT_4 = "text4";
  private static final String ANY_TEXT_5 = "text5";
  private static final int ANY_INT_1 = 100;
  private static final int ANY_INT_2 = 200;
  private static final int SCAN_FETCH_SIZE = 10;

  private static final TableMetadata TABLE_METADATA =
      ConsensusCommitUtils.buildTransactionTableMetadata(
          TableMetadata.newBuilder()
              .addColumn(ANY_NAME_1, DataType.TEXT)
              .addColumn(ANY_NAME_2, DataType.TEXT)
              .addColumn(ANY_NAME_3, DataType.TEXT)
              .addColumn(ANY_NAME_4, DataType.INT)
              .addPartitionKey(ANY_NAME_1)
              .addClusteringKey(ANY_NAME_2)
              .addSecondaryIndex(ANY_NAME_3)
              .build());

  private static final TransactionTableMetadata TRANSACTION_TABLE_METADATA =
      new TransactionTableMetadata(TABLE_METADATA);

  private CrudHandler handler;
  @Mock private DistributedStorage storage;
  @Mock private RecoveryExecutor recoveryExecutor;
  @Mock private TransactionTableMetadataManager tableMetadataManager;
  @Mock private MutationConditionsValidator mutationConditionsValidator;
  @Mock private ParallelExecutor parallelExecutor;

  @Mock private Snapshot snapshot;
  @Mock private Scanner scanner;
  @Mock private Result result;

  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
    handler =
        new CrudHandler(
            storage,
            recoveryExecutor,
            tableMetadataManager,
            false,
            false,
            SCAN_FETCH_SIZE,
            mutationConditionsValidator,
            parallelExecutor);

    // Arrange
    when(tableMetadataManager.getTransactionTableMetadata(any()))
        .thenReturn(TRANSACTION_TABLE_METADATA);
    when(tableMetadataManager.getTransactionTableMetadata(any(), any()))
        .thenReturn(TRANSACTION_TABLE_METADATA);

    // Default mock for before-index scan to return an empty scanner
    when(storage.scan(any(Scan.class))).thenReturn(scanner);
    when(scanner.iterator()).thenReturn(Collections.emptyIterator());
  }

  private Get prepareGet() {
    Key partitionKey = Key.ofText(ANY_NAME_1, ANY_TEXT_1);
    Key clusteringKey = Key.ofText(ANY_NAME_2, ANY_TEXT_2);
    return Get.newBuilder()
        .namespace(ANY_NAMESPACE_NAME)
        .table(ANY_TABLE_NAME)
        .partitionKey(partitionKey)
        .clusteringKey(clusteringKey)
        .build();
  }

  private Get prepareGetWithIndex() {
    return Get.newBuilder()
        .namespace(ANY_NAMESPACE_NAME)
        .table(ANY_TABLE_NAME)
        .indexKey(Key.ofText(ANY_NAME_3, ANY_TEXT_3))
        .build();
  }

  private Get toGetForStorageFrom(Get get) {
    return Get.newBuilder(get).clearProjections().consistency(Consistency.LINEARIZABLE).build();
  }

  private Scan prepareScan() {
    Key partitionKey = Key.ofText(ANY_NAME_1, ANY_TEXT_1);
    return Scan.newBuilder()
        .namespace(ANY_NAMESPACE_NAME)
        .table(ANY_TABLE_NAME)
        .partitionKey(partitionKey)
        .build();
  }

  private Scan prepareCrossPartitionScan() {
    return Scan.newBuilder()
        .namespace(ANY_NAMESPACE_NAME)
        .table(ANY_TABLE_NAME)
        .all()
        .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
        .build();
  }

  private Scan prepareScanWithIndex() {
    return Scan.newBuilder()
        .namespace(ANY_NAMESPACE_NAME)
        .table(ANY_TABLE_NAME)
        .indexKey(Key.ofText(ANY_NAME_3, ANY_TEXT_3))
        .build();
  }

  private Scan prepareExpectedBeforeIndexScan() {
    return Scan.newBuilder()
        .namespace(ANY_NAMESPACE_NAME)
        .table(ANY_TABLE_NAME)
        .indexKey(Key.ofText(Attribute.BEFORE_PREFIX + ANY_NAME_3, ANY_TEXT_3))
        .consistency(Consistency.LINEARIZABLE)
        .build();
  }

  private Scan toScanForStorageFrom(Scan scan) {
    return Scan.newBuilder(scan).clearProjections().consistency(Consistency.LINEARIZABLE).build();
  }

  // The Scan that CrudHandler first issues to storage for a scan that it reads in full, the scan of
  // a Get with index and the before-index scan: the scan with the scan fetch size as its limit
  private Scan probeOf(Scan scanForStorage) {
    return Scan.newBuilder(scanForStorage).limit(SCAN_FETCH_SIZE).build();
  }

  // The Scan that CrudHandler first issues to storage when reading a Get with index: the Scan with
  // index built from the Get (shared with production via ConsensusCommitUtils), prepared for
  // storage, with the scan fetch size as its limit.
  private Scan toIndexScanForStorageFrom(Get getWithIndex) {
    return probeOf(
        ConsensusCommitUtils.prepareScanForStorage(
            ConsensusCommitUtils.createScanWithIndexFromGet(getWithIndex), TABLE_METADATA, false));
  }

  // A Scanner over the given results. Every read through it starts from the first result:
  // iterator() yields a fresh iterator on every call, and one() starts over after close(), so the
  // same scanner can be reused across read retries that re-issue the same scan. Implemented as a
  // real object (not a Mockito mock) so it is safe to construct inline inside
  // when(...).thenReturn(...).
  private Scanner scannerOf(Result... results) {
    List<Result> list = Arrays.asList(results);
    return new Scanner() {
      private Iterator<Result> remaining = list.iterator();

      @Override
      public Optional<Result> one() {
        return remaining.hasNext() ? Optional.of(remaining.next()) : Optional.empty();
      }

      @Override
      public List<Result> all() {
        throw new UnsupportedOperationException();
      }

      @Override
      public Iterator<Result> iterator() {
        return list.iterator();
      }

      @Override
      public void close() {
        remaining = list.iterator();
      }
    };
  }

  // A scanner over as many records as the scan fetch size, as the first read of a scan that
  // CrudHandler reads in full returns when the scan may have more records. CrudHandler discards
  // these records without processing them and reads the scan again without the limit.
  private Scanner scannerOfFullProbe() {
    return scannerOf(
        Collections.nCopies(SCAN_FETCH_SIZE, (Result) prepareResult(TransactionState.COMMITTED))
            .toArray(new Result[0]));
  }

  // Makes the storage hold the given records for the given scan, in this order. Every
  // storage.scan() of the scan returns a new scanner over the records, and a scan issued with a
  // limit gets only that many records from the start, as from a real storage. The scan is matched
  // regardless of its limit, so the stub does not depend on whether the limit is passed to the
  // storage. Returns the scanners in the order they are opened.
  private List<FakeStorageScanner> stubStorageScan(Scan scanForStorage, Result... records)
      throws ExecutionException {
    Scan expected = Scan.newBuilder(scanForStorage).limit(0).build();
    List<FakeStorageScanner> opened = new ArrayList<>();
    when(storage.scan(
            argThat(s -> s != null && Scan.newBuilder(s).limit(0).build().equals(expected))))
        .thenAnswer(
            invocation -> {
              Scan issued = invocation.getArgument(0);
              List<Result> returned = Arrays.asList(records);
              if (issued.getLimit() > 0 && issued.getLimit() < returned.size()) {
                returned = returned.subList(0, issued.getLimit());
              }
              FakeStorageScanner storageScanner = new FakeStorageScanner(returned);
              opened.add(storageScanner);
              return storageScanner;
            });
    return opened;
  }

  // A storage scanner over fixed records that tells whether it was closed
  private static final class FakeStorageScanner extends AbstractScanner {
    private final Iterator<Result> records;
    private boolean closed;

    FakeStorageScanner(List<Result> records) {
      this.records = records.iterator();
    }

    @Override
    public Optional<Result> one() {
      return records.hasNext() ? Optional.of(records.next()) : Optional.empty();
    }

    @Override
    public List<Result> all() {
      List<Result> rest = new ArrayList<>();
      records.forEachRemaining(rest::add);
      return rest;
    }

    @Override
    public void close() {
      closed = true;
    }

    boolean isClosed() {
      return closed;
    }
  }

  // A record in the partition of prepareScan() whose ANY_NAME_4 column holds value
  private TransactionResult prepareResult(
      String clusteringKeyColumnValue, TransactionState state, int value) {
    ImmutableMap<String, Column<?>> columns =
        ImmutableMap.<String, Column<?>>builder()
            .put(ANY_NAME_1, TextColumn.of(ANY_NAME_1, ANY_TEXT_1))
            .put(ANY_NAME_2, TextColumn.of(ANY_NAME_2, clusteringKeyColumnValue))
            .put(ANY_NAME_3, TextColumn.of(ANY_NAME_3, ANY_TEXT_3))
            .put(ANY_NAME_4, IntColumn.of(ANY_NAME_4, value))
            .put(Attribute.ID, TextColumn.of(Attribute.ID, ANY_ID_2))
            .put(Attribute.STATE, IntColumn.of(Attribute.STATE, state.get()))
            .put(Attribute.VERSION, IntColumn.of(Attribute.VERSION, 2))
            .put(Attribute.BEFORE_ID, TextColumn.of(Attribute.BEFORE_ID, ANY_ID_1))
            .put(
                Attribute.BEFORE_STATE,
                IntColumn.of(Attribute.BEFORE_STATE, TransactionState.COMMITTED.get()))
            .put(Attribute.BEFORE_VERSION, IntColumn.of(Attribute.BEFORE_VERSION, 1))
            .build();
    return new TransactionResult(new ResultImpl(columns, TABLE_METADATA));
  }

  private TransactionResult prepareResult(TransactionState state) {
    return prepareResult(ANY_TEXT_1, ANY_TEXT_2, state);
  }

  private TransactionResult prepareResult(
      String partitionKeyColumnValue, String clusteringKeyColumnValue, TransactionState state) {
    ImmutableMap<String, Column<?>> columns =
        ImmutableMap.<String, Column<?>>builder()
            .put(ANY_NAME_1, TextColumn.of(ANY_NAME_1, partitionKeyColumnValue))
            .put(ANY_NAME_2, TextColumn.of(ANY_NAME_2, clusteringKeyColumnValue))
            .put(ANY_NAME_3, TextColumn.of(ANY_NAME_3, ANY_TEXT_3))
            .put(ANY_NAME_4, IntColumn.of(ANY_NAME_4, ANY_INT_1))
            .put(Attribute.ID, TextColumn.of(Attribute.ID, ANY_ID_2))
            .put(Attribute.STATE, IntColumn.of(Attribute.STATE, state.get()))
            .put(Attribute.VERSION, IntColumn.of(Attribute.VERSION, 2))
            .put(Attribute.BEFORE_ID, TextColumn.of(Attribute.BEFORE_ID, ANY_ID_1))
            .put(
                Attribute.BEFORE_STATE,
                IntColumn.of(Attribute.BEFORE_STATE, TransactionState.COMMITTED.get()))
            .put(Attribute.BEFORE_VERSION, IntColumn.of(Attribute.BEFORE_VERSION, 1))
            .build();
    return new TransactionResult(new ResultImpl(columns, TABLE_METADATA));
  }

  @Test
  public void get_GetExistsInSnapshot_ShouldReturnFromSnapshot() throws CrudException {
    // Arrange
    Get get = prepareGet();
    Snapshot.Key key = new Snapshot.Key(get);
    Optional<TransactionResult> expected = Optional.of(prepareResult(TransactionState.COMMITTED));
    when(snapshot.containsKeyInGetSet(get)).thenReturn(true);
    when(snapshot.getResult(key, get)).thenReturn(expected);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    Optional<Result> actual = handler.get(get, context);

    // Assert
    assertThat(actual)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
  }

  @Test
  public void
      get_GetNotExistsInSnapshotAndRecordInStorageCommitted_ShouldReturnFromStorageAndUpdateSnapshot()
          throws CrudException, ExecutionException {
    // Arrange
    Get get = prepareGet();
    Get getForStorage = toGetForStorageFrom(get);
    Optional<Result> expected = Optional.of(prepareResult(TransactionState.COMMITTED));
    Optional<TransactionResult> transactionResult = expected.map(e -> (TransactionResult) e);
    Snapshot.Key key = new Snapshot.Key(get);
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);
    when(storage.get(getForStorage)).thenReturn(expected);
    when(snapshot.getResult(key, get)).thenReturn(transactionResult);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    Optional<Result> result = handler.get(get, context);

    // Assert
    assertThat(result)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    verify(storage).get(getForStorage);
    verify(snapshot).putIntoReadSet(key, Optional.of((TransactionResult) expected.get()));
    verify(snapshot).putIntoGetSet(get, Optional.of((TransactionResult) expected.get()));
  }

  @Test
  public void
      get_GetNotExistsInSnapshotAndRecordInStorageCommitted_InReadOnlyMode_ShouldReturnFromStorageAndUpdateSnapshot()
          throws CrudException, ExecutionException {
    // Arrange
    Get get = prepareGet();
    Get getForStorage = toGetForStorageFrom(get);
    Optional<Result> expected = Optional.of(prepareResult(TransactionState.COMMITTED));
    Optional<TransactionResult> transactionResult = expected.map(e -> (TransactionResult) e);
    Snapshot.Key key = new Snapshot.Key(get);
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);
    when(storage.get(getForStorage)).thenReturn(expected);
    when(snapshot.getResult(key, get)).thenReturn(transactionResult);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, true, false);

    // Act
    Optional<Result> result = handler.get(get, context);

    // Assert
    assertThat(result)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    verify(storage).get(getForStorage);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot).putIntoGetSet(get, Optional.of((TransactionResult) expected.get()));
  }

  @Test
  public void
      get_GetNotExistsInSnapshotAndRecordInStorageCommitted_InOneOperationMode_ValidationNotRequired_ShouldReturnFromStorageAndUpdateSnapshot()
          throws CrudException, ExecutionException {
    // Arrange
    Get get = prepareGet();
    Get getForStorage = toGetForStorageFrom(get);
    Optional<Result> expected = Optional.of(prepareResult(TransactionState.COMMITTED));
    Optional<TransactionResult> transactionResult = expected.map(e -> (TransactionResult) e);
    Snapshot.Key key = new Snapshot.Key(get);
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);
    when(storage.get(getForStorage)).thenReturn(expected);
    when(snapshot.mergeResult(key, transactionResult, get.getConjunctions()))
        .thenReturn(transactionResult);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, true, true);

    // Act
    Optional<Result> result = handler.get(get, context);

    // Assert
    assertThat(result)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    verify(storage).get(getForStorage);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot, never()).putIntoGetSet(any(), any());
  }

  @Test
  public void
      get_GetNotExistsInSnapshotAndRecordInStorageCommitted_InOneOperationMode_ValidationRequired_ShouldReturnFromStorageAndUpdateSnapshot()
          throws CrudException, ExecutionException {
    // Arrange
    Get get = prepareGet();
    Get getForStorage = toGetForStorageFrom(get);
    Optional<Result> expected = Optional.of(prepareResult(TransactionState.COMMITTED));
    Optional<TransactionResult> transactionResult = expected.map(e -> (TransactionResult) e);
    Snapshot.Key key = new Snapshot.Key(get);
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);
    when(storage.get(getForStorage)).thenReturn(expected);
    when(snapshot.mergeResult(key, transactionResult, get.getConjunctions()))
        .thenReturn(transactionResult);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SERIALIZABLE, true, true);

    // Act
    Optional<Result> result = handler.get(get, context);

    // Assert
    assertThat(result)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    verify(storage).get(getForStorage);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot).putIntoGetSet(get, Optional.of((TransactionResult) expected.get()));
  }

  @Test
  public void
      get_GetWithConjunction_GetNotExistsInSnapshotAndRecordInStorageCommitted_InOneOperationMode_ValidationRequired_ShouldReturnFromStorageAndUpdateSnapshot()
          throws CrudException, ExecutionException {
    // Arrange
    ConditionalExpression condition = column(ANY_NAME_4).isEqualToInt(ANY_INT_1);
    Get get = Get.newBuilder(prepareGet()).where(condition).build();
    Get getForStorage =
        Get.newBuilder(toGetForStorageFrom(get))
            .clearConditions()
            .where(condition)
            .or(column(Attribute.BEFORE_PREFIX + ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .build();
    Optional<Result> expected = Optional.of(prepareResult(TransactionState.COMMITTED));
    Optional<TransactionResult> transactionResult = expected.map(e -> (TransactionResult) e);
    Snapshot.Key key = new Snapshot.Key(get);
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);
    when(storage.get(getForStorage)).thenReturn(expected);
    when(snapshot.mergeResult(
            key, transactionResult, Collections.singleton(Selection.Conjunction.of(condition))))
        .thenReturn(transactionResult);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SERIALIZABLE, true, true);

    // Act
    Optional<Result> result = handler.get(get, context);

    // Assert
    assertThat(result)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    verify(storage).get(getForStorage);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot).putIntoGetSet(get, Optional.of((TransactionResult) expected.get()));
  }

  @Test
  public void
      get_GetNotExistsInSnapshotAndRecordInStorageCommitted_ReadCommittedIsolation_ShouldReturnFromStorageAndUpdateSnapshot()
          throws CrudException, ExecutionException {
    // Arrange
    Get get = Get.newBuilder(prepareGet()).build();
    Get getForStorage = toGetForStorageFrom(get);
    Optional<Result> expected = Optional.of(prepareResult(TransactionState.COMMITTED));
    Optional<TransactionResult> transactionResult = expected.map(e -> (TransactionResult) e);
    Snapshot.Key key = new Snapshot.Key(get);
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);
    when(storage.get(getForStorage)).thenReturn(expected);
    when(snapshot.mergeResult(key, transactionResult, get.getConjunctions()))
        .thenReturn(transactionResult);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.READ_COMMITTED, false, false);

    // Act
    Optional<Result> result = handler.get(get, context);

    // Assert
    assertThat(result)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    verify(storage).get(getForStorage);
    verify(snapshot).putIntoReadSet(key, Optional.of((TransactionResult) expected.get()));
    verify(snapshot, never()).putIntoGetSet(any(), any());
  }

  @Test
  public void
      get_GetNotExistsInSnapshotAndRecordInStorageCommitted_ReadCommittedIsolation_InReadOnlyMode_ShouldReturnFromStorageAndNotUpdateSnapshot()
          throws CrudException, ExecutionException {
    // Arrange
    Get get = Get.newBuilder(prepareGet()).build();
    Get getForStorage = toGetForStorageFrom(get);
    Optional<Result> expected = Optional.of(prepareResult(TransactionState.COMMITTED));
    Optional<TransactionResult> transactionResult = expected.map(e -> (TransactionResult) e);
    Snapshot.Key key = new Snapshot.Key(get);
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);
    when(storage.get(getForStorage)).thenReturn(expected);
    when(snapshot.mergeResult(key, transactionResult, get.getConjunctions()))
        .thenReturn(transactionResult);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.READ_COMMITTED, true, false);

    // Act
    Optional<Result> result = handler.get(get, context);

    // Assert
    assertThat(result)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    verify(storage).get(getForStorage);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot, never()).putIntoGetSet(any(), any());
  }

  @Test
  public void
      get_GetNotExistsInSnapshotAndRecordInStorageNotCommitted_ShouldCallRecoveryExecutorWithReturnLatestResultAndRecover()
          throws ExecutionException, CrudException {
    // Arrange
    Get get = prepareGet();
    Snapshot.Key key = new Snapshot.Key(get);
    Get getForStorage = toGetForStorageFrom(get);
    result = prepareResult(TransactionState.PREPARED);
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);

    TransactionResult expected = mock(TransactionResult.class);
    when(expected.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_1));
    when(expected.contains(ANY_NAME_1)).thenReturn(true);
    when(expected.getAsObject(ANY_NAME_1)).thenReturn(ANY_TEXT_1);

    when(snapshot.getResult(key, get)).thenReturn(Optional.of(expected));

    TransactionResult recoveredResult = mock(TransactionResult.class);
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            get,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    Optional<Result> actual = handler.get(get, context);

    // Assert
    verify(storage).get(getForStorage);
    verify(recoveryExecutor)
        .execute(
            key,
            get,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER);
    verify(snapshot).putIntoReadSet(key, Optional.of(recoveredResult));
    verify(snapshot).putIntoGetSet(get, Optional.of(recoveredResult));

    assertThat(actual)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
  }

  @Test
  public void
      get_GetNotExistsInSnapshotAndRecordInStorageNotCommitted_ReadCommittedIsolation_ShouldCallRecoveryExecutorWithReturnCommittedResultAndRecover()
          throws ExecutionException, CrudException {
    // Arrange
    Get get = prepareGet();
    Snapshot.Key key = new Snapshot.Key(get);
    Get getForStorage = toGetForStorageFrom(get);
    result = prepareResult(TransactionState.PREPARED);
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);

    TransactionResult expected = mock(TransactionResult.class);
    when(expected.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_1));
    when(expected.contains(ANY_NAME_1)).thenReturn(true);
    when(expected.getAsObject(ANY_NAME_1)).thenReturn(ANY_TEXT_1);

    TransactionResult transactionResult = new TransactionResult(result);

    TransactionResult recoveredResult = mock(TransactionResult.class);
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            get,
            transactionResult,
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_COMMITTED_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    when(snapshot.mergeResult(key, Optional.of(recoveredResult), get.getConjunctions()))
        .thenReturn(Optional.of(expected));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.READ_COMMITTED, false, false);

    // Act
    Optional<Result> actual = handler.get(get, context);

    // Assert
    verify(storage).get(getForStorage);
    verify(recoveryExecutor)
        .execute(
            key,
            get,
            transactionResult,
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_COMMITTED_RESULT_AND_RECOVER);
    verify(snapshot).putIntoReadSet(key, Optional.of(recoveredResult));
    verify(snapshot, never()).putIntoGetSet(any(), any());

    assertThat(actual)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
  }

  @Test
  public void
      get_GetNotExistsInSnapshotAndRecordInStorageNotCommitted_ReadCommittedIsolation_InReadOnlyMode_ShouldCallRecoveryExecutorWithReturnCommittedResultAndNotRecover()
          throws ExecutionException, CrudException {
    // Arrange
    Get get = prepareGet();
    Snapshot.Key key = new Snapshot.Key(get);
    Get getForStorage = toGetForStorageFrom(get);
    result = prepareResult(TransactionState.PREPARED);
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);

    TransactionResult expected = mock(TransactionResult.class);
    when(expected.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_1));
    when(expected.contains(ANY_NAME_1)).thenReturn(true);
    when(expected.getAsObject(ANY_NAME_1)).thenReturn(ANY_TEXT_1);

    TransactionResult transactionResult = new TransactionResult(result);

    TransactionResult recoveredResult = mock(TransactionResult.class);
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            get,
            transactionResult,
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_COMMITTED_RESULT_AND_NOT_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    when(snapshot.mergeResult(key, Optional.of(recoveredResult), get.getConjunctions()))
        .thenReturn(Optional.of(expected));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.READ_COMMITTED, true, false);

    // Act
    Optional<Result> actual = handler.get(get, context);

    // Assert
    verify(storage).get(getForStorage);
    verify(recoveryExecutor)
        .execute(
            key,
            get,
            transactionResult,
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_COMMITTED_RESULT_AND_NOT_RECOVER);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot, never()).putIntoGetSet(any(), any());

    assertThat(actual)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
  }

  @Test
  public void get_GetNotExistsInSnapshotAndRecordNotExistsInStorage_ShouldReturnEmpty()
      throws CrudException, ExecutionException {
    // Arrange
    Get get = prepareGet();
    Get getForStorage = toGetForStorageFrom(get);
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);
    when(storage.get(getForStorage)).thenReturn(Optional.empty());
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    Optional<Result> result = handler.get(get, context);

    // Assert
    verify(storage).get(getForStorage);
    verify(snapshot).putIntoReadSet(new Snapshot.Key(get), Optional.empty());
    verify(snapshot).putIntoGetSet(get, Optional.empty());
    assertThat(result.isPresent()).isFalse();
  }

  @Test
  public void get_GetNotExistsInSnapshotAndExceptionThrownInStorage_ShouldThrowCrudException()
      throws ExecutionException {
    // Arrange
    Get get = prepareGet();
    Get getForStorage = toGetForStorageFrom(get);
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);
    ExecutionException toThrow = mock(ExecutionException.class);
    when(storage.get(getForStorage)).thenThrow(toThrow);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(() -> handler.get(get, context))
        .isInstanceOf(CrudException.class)
        .hasCause(toThrow);
  }

  @Test
  public void get_CalledTwice_SecondTimeShouldReturnTheSameFromSnapshot()
      throws ExecutionException, CrudException {
    // Arrange
    Get get = prepareGet();
    Get getForStorage = toGetForStorageFrom(get);
    Get anotherGet = prepareGet();
    Result result = prepareResult(TransactionState.COMMITTED);
    Optional<TransactionResult> expected = Optional.of(new TransactionResult(result));
    Snapshot.Key key = new Snapshot.Key(get);
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false).thenReturn(true);
    when(snapshot.getResult(key, get)).thenReturn(expected).thenReturn(expected);
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    Optional<Result> results1 = handler.get(get, context);
    Optional<Result> results2 = handler.get(anotherGet, context);

    // Assert
    verify(snapshot).putIntoReadSet(key, expected);
    assertThat(results1)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    assertThat(results1).isEqualTo(results2);
    verify(storage, never()).get(get);
    verify(storage).get(getForStorage);
  }

  @Test
  public void get_CalledTwice_ReadCommittedIsolation_BothShouldReturnFromStorage()
      throws ExecutionException, CrudException {
    // Arrange
    Get get = prepareGet();
    Get getForStorage = toGetForStorageFrom(get);
    Get anotherGet = prepareGet();
    Result result = prepareResult(TransactionState.COMMITTED);
    Optional<TransactionResult> expected = Optional.of(new TransactionResult(result));
    Snapshot.Key key = new Snapshot.Key(get);
    when(snapshot.containsKeyInGetSet(get)).thenReturn(false);
    when(snapshot.mergeResult(
            key, Optional.of(new TransactionResult(result)), get.getConjunctions()))
        .thenReturn(expected);
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.READ_COMMITTED, false, false);

    // Act
    Optional<Result> results1 = handler.get(get, context);
    Optional<Result> results2 = handler.get(anotherGet, context);

    // Assert
    verify(storage, times(2)).get(getForStorage);
    verify(snapshot, times(2)).putIntoReadSet(key, expected);
    assertThat(results1)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    assertThat(results1).isEqualTo(results2);
  }

  @Test
  public void get_CalledTwiceUnderRealSnapshot_SecondTimeShouldReturnTheSameFromSnapshot()
      throws ExecutionException, CrudException {
    // Arrange
    Get get = prepareGet();
    Get getForStorage = toGetForStorageFrom(get);
    Get anotherGet = prepareGet();
    Result result = prepareResult(TransactionState.COMMITTED);
    Optional<TransactionResult> expected = Optional.of(new TransactionResult(result));
    snapshot = new Snapshot(ANY_ID_1, tableMetadataManager, parallelExecutor);
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    Optional<Result> results1 = handler.get(get, context);
    Optional<Result> results2 = handler.get(anotherGet, context);

    // Assert
    assertThat(results1)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    assertThat(results1).isEqualTo(results2);
    verify(storage, never()).get(get);
    verify(storage).get(getForStorage);
  }

  @Test
  public void batchGet_GetsGiven_ShouldReadDistinctRecordsInParallelAndTheOthersOneByOne()
      throws ExecutionException, CrudException {
    // Arrange
    Get get1 = prepareGet();
    Get get2 = Get.newBuilder(get1).clusteringKey(Key.ofText(ANY_NAME_2, ANY_TEXT_3)).build();
    Get get3 = prepareGet(); // The same record as get1
    Get get4 = prepareGetWithIndex();
    when(storage.get(toGetForStorageFrom(get1)))
        .thenReturn(Optional.of(prepareResult(TransactionState.COMMITTED)));
    when(storage.get(toGetForStorageFrom(get2)))
        .thenReturn(Optional.of(prepareResult(ANY_TEXT_1, ANY_TEXT_3, TransactionState.COMMITTED)));
    snapshot = new Snapshot(ANY_ID_1, tableMetadataManager, parallelExecutor);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    List<ParallelExecutor.ParallelExecutorTask> parallelTasks = new ArrayList<>();
    doAnswer(
            invocation -> {
              List<ParallelExecutor.ParallelExecutorTask> tasks = invocation.getArgument(0);
              parallelTasks.addAll(tasks);
              for (ParallelExecutor.ParallelExecutorTask task : tasks) {
                task.run();
              }
              return null;
            })
        .when(parallelExecutor)
        .executeBatchGets(any(), eq(ANY_ID_1));

    // Act
    List<Optional<Result>> results =
        handler.batchGet(Arrays.asList(get1, get2, get3, get4), context);

    // Assert
    assertThat(parallelTasks).hasSize(2);
    assertThat(results).hasSize(4);
    assertThat(results.get(0)).isPresent();
    assertThat(results.get(1)).isPresent();
    assertThat(results.get(0)).isNotEqualTo(results.get(1));
    assertThat(results.get(2)).isEqualTo(results.get(0));
    assertThat(results.get(3)).isEmpty();
    verify(storage).get(toGetForStorageFrom(get1));
    verify(storage).get(toGetForStorageFrom(get2));
  }

  @Test
  public void batchGet_GetFails_ShouldSkipTheGetsNotStartedYetAndThrowTheFailure()
      throws ExecutionException {
    // Arrange
    Get get1 = prepareGet();
    Get get2 = Get.newBuilder(get1).clusteringKey(Key.ofText(ANY_NAME_2, ANY_TEXT_3)).build();
    Get get3 = Get.newBuilder(get1).clusteringKey(Key.ofText(ANY_NAME_2, ANY_TEXT_4)).build();
    ExecutionException failure = new ExecutionException("error");
    when(storage.get(toGetForStorageFrom(get2))).thenThrow(failure);
    snapshot = new Snapshot(ANY_ID_1, tableMetadataManager, parallelExecutor);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    doAnswer(
            invocation -> {
              // Run the tasks in reverse order, so that get3 has finished, get2 fails, and get1 has
              // not started yet when get2 fails
              List<ParallelExecutor.ParallelExecutorTask> tasks = invocation.getArgument(0);
              for (int i = tasks.size() - 1; i >= 0; i--) {
                tasks.get(i).run();
              }
              return null;
            })
        .when(parallelExecutor)
        .executeBatchGets(any(), eq(ANY_ID_1));

    // Act Assert
    assertThatThrownBy(() -> handler.batchGet(Arrays.asList(get1, get2, get3), context))
        .isInstanceOf(CrudException.class)
        .hasCause(failure);
    verify(storage, never()).get(toGetForStorageFrom(get1));
    verify(storage).get(toGetForStorageFrom(get2));
    verify(storage).get(toGetForStorageFrom(get3));
  }

  @Test
  public void batchGet_SingleGetGiven_ShouldRunItWithoutParallelExecutor()
      throws ExecutionException, CrudException {
    // Arrange
    Get get = prepareGet();
    when(storage.get(toGetForStorageFrom(get)))
        .thenReturn(Optional.of(prepareResult(TransactionState.COMMITTED)));
    snapshot = new Snapshot(ANY_ID_1, tableMetadataManager, parallelExecutor);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Optional<Result>> results = handler.batchGet(Collections.singletonList(get), context);

    // Assert
    assertThat(results).hasSize(1);
    assertThat(results.get(0)).isPresent();
    verify(parallelExecutor, never()).executeBatchGets(any(), any());
  }

  @Test
  public void get_CalledTwiceUnderRealSnapshot_ReadCommittedIsolation_BothShouldReturnFromStorage()
      throws ExecutionException, CrudException {
    // Arrange
    Get get = prepareGet();
    Get getForStorage = toGetForStorageFrom(get);
    Get anotherGet = prepareGet();
    Result result = prepareResult(TransactionState.COMMITTED);
    Optional<TransactionResult> expected = Optional.of(new TransactionResult(result));
    snapshot = new Snapshot(ANY_ID_1, tableMetadataManager, parallelExecutor);
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.READ_COMMITTED, false, false);

    // Act
    Optional<Result> results1 = handler.get(get, context);
    Optional<Result> results2 = handler.get(anotherGet, context);

    // Assert
    verify(storage, times(2)).get(getForStorage);
    assertThat(results1)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    assertThat(results1).isEqualTo(results2);
  }

  @Test
  public void get_ForNonExistingTable_ShouldThrowIllegalArgumentException()
      throws ExecutionException {
    // Arrange
    Key partitionKey = Key.ofText(ANY_NAME_1, ANY_TEXT_1);
    Key clusteringKey = Key.ofText(ANY_NAME_2, ANY_TEXT_2);
    Get get =
        Get.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .partitionKey(partitionKey)
            .clusteringKey(clusteringKey)
            .build();

    when(tableMetadataManager.getTransactionTableMetadata(get)).thenReturn(null);

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(() -> handler.get(get, context))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void get_DifferentGetButSameRecordReturned_ShouldNotOverwriteReadSet()
      throws ExecutionException, CrudException {
    // Arrange
    Get get1 = prepareGet();
    Get get2 = Get.newBuilder(get1).where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1)).build();
    Get getForStorage1 = toGetForStorageFrom(get1);
    Get getForStorage2 =
        Get.newBuilder(get2)
            .clearProjections()
            .clearConditions()
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .or(column(Attribute.BEFORE_PREFIX + ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .consistency(Consistency.LINEARIZABLE)
            .build();
    Result result = prepareResult(TransactionState.COMMITTED);
    Optional<TransactionResult> expected = Optional.of(new TransactionResult(result));
    Snapshot.Key key = new Snapshot.Key(getForStorage1);
    when(snapshot.getResult(any(), any())).thenReturn(expected).thenReturn(expected);
    when(snapshot.containsKeyInReadSet(key)).thenReturn(false).thenReturn(true);
    when(storage.get(any())).thenReturn(Optional.of(result));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    Optional<Result> results1 = handler.get(get1, context);
    Optional<Result> results2 = handler.get(get2, context);

    // Assert
    assertThat(results1)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    expected.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    assertThat(results2).isEqualTo(results1);
    verify(storage).get(getForStorage1);
    verify(storage).get(getForStorage2);
    verify(snapshot).putIntoReadSet(key, expected);
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_ResultGivenFromStorage_ShouldUpdateSnapshotAndReturn(ScanType scanType)
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    TransactionResult expected = new TransactionResult(result);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(scanner).close();
    verify(snapshot).putIntoReadSet(key, Optional.of(expected));
    verify(snapshot).putIntoScanSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key, expected)));
    verify(snapshot)
        .verifyNoOverlap(
            eq(scan),
            eq(ImmutableMap.of(key, expected)),
            eq(scanType == ScanType.SCAN ? ImmutableSet.<Snapshot.Key>of() : ImmutableSet.of(key)));
    assertThat(results.size()).isEqualTo(1);
    assertThat(results.get(0))
        .isEqualTo(
            new FilteredResult(
                expected, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_ResultGivenFromStorage_InReadOnlyMode_ShouldUpdateSnapshotAndReturn(
      ScanType scanType) throws ExecutionException, CrudException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    TransactionResult expected = new TransactionResult(result);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, true, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot).putIntoScanSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key, expected)));
    verify(snapshot, never()).verifyNoOverlap(any(), any(), any());
    assertThat(results.size()).isEqualTo(1);
    assertThat(results.get(0))
        .isEqualTo(
            new FilteredResult(
                expected, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void
      scanOrGetScanner_ResultGivenFromStorage_InOneOperationMode_ValidationNotRequired_ShouldUpdateSnapshotAndReturn(
          ScanType scanType) throws ExecutionException, CrudException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    result = prepareResult(TransactionState.COMMITTED);
    TransactionResult expected = new TransactionResult(result);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, true, true);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot, never()).putIntoScanSet(any(), any());
    verify(snapshot, never()).verifyNoOverlap(any(), any(), any());
    assertThat(results.size()).isEqualTo(1);
    assertThat(results.get(0))
        .isEqualTo(
            new FilteredResult(
                expected, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void
      scanOrGetScanner_ResultGivenFromStorage_InOneOperationMode_ValidationRequired_ShouldUpdateSnapshotAndReturn(
          ScanType scanType) throws ExecutionException, CrudException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    TransactionResult expected = new TransactionResult(result);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SERIALIZABLE, true, true);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot).putIntoScanSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key, expected)));
    verify(snapshot, never()).verifyNoOverlap(any(), any(), any());
    assertThat(results.size()).isEqualTo(1);
    assertThat(results.get(0))
        .isEqualTo(
            new FilteredResult(
                expected, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void
      scanOrGetScanner_PreparedResultGivenFromStorage_ShouldCallRecoveryExecutorWithReturnLatestResultAndRecover(
          ScanType scanType) throws ExecutionException, IOException, CrudException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);

    result = prepareResult(TransactionState.PREPARED);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);

    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);

    TransactionResult recoveredResult = mock(TransactionResult.class);

    when(recoveredResult.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_1));
    when(recoveredResult.contains(ANY_NAME_1)).thenReturn(true);
    when(recoveredResult.getAsObject(ANY_NAME_1)).thenReturn(ANY_TEXT_1);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            scan,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(scanner).close();
    verify(snapshot).putIntoReadSet(key, Optional.of(recoveredResult));
    verify(snapshot)
        .putIntoScanSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key, recoveredResult)));
    verify(snapshot)
        .verifyNoOverlap(
            eq(scan),
            eq(ImmutableMap.of(key, recoveredResult)),
            eq(scanType == ScanType.SCAN ? ImmutableSet.<Snapshot.Key>of() : ImmutableSet.of(key)));

    assertThat(results)
        .containsExactly(
            new FilteredResult(
                recoveredResult, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void
      scanOrGetScanner_PreparedResultGivenFromStorage_ReadCommittedIsolation_ShouldCallRecoveryExecutorWithReturnCommittedResultAndRecover(
          ScanType scanType) throws ExecutionException, IOException, CrudException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);

    result = prepareResult(TransactionState.PREPARED);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);

    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);

    TransactionResult recoveredResult = mock(TransactionResult.class);

    when(recoveredResult.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_1));
    when(recoveredResult.contains(ANY_NAME_1)).thenReturn(true);
    when(recoveredResult.getAsObject(ANY_NAME_1)).thenReturn(ANY_TEXT_1);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            scan,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_COMMITTED_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.READ_COMMITTED, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(scanner).close();
    verify(snapshot).putIntoReadSet(key, Optional.of(recoveredResult));
    verify(snapshot, never()).putIntoScanSet(any(), any());
    verify(snapshot)
        .verifyNoOverlap(
            eq(scan),
            eq(ImmutableMap.of(key, recoveredResult)),
            eq(scanType == ScanType.SCAN ? ImmutableSet.<Snapshot.Key>of() : ImmutableSet.of(key)));

    assertThat(results)
        .containsExactly(
            new FilteredResult(
                recoveredResult, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void
      scanOrGetScanner_PreparedResultGivenFromStorage_ReadCommittedIsolation_InReadOnlyMode_ShouldCallRecoveryExecutorWithReturnCommittedResultAndNotRecover(
          ScanType scanType) throws ExecutionException, IOException, CrudException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);

    result = prepareResult(TransactionState.PREPARED);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);

    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);

    TransactionResult recoveredResult = mock(TransactionResult.class);

    when(recoveredResult.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_1));
    when(recoveredResult.contains(ANY_NAME_1)).thenReturn(true);
    when(recoveredResult.getAsObject(ANY_NAME_1)).thenReturn(ANY_TEXT_1);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            scan,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_COMMITTED_RESULT_AND_NOT_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.READ_COMMITTED, true, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(scanner).close();
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot, never()).putIntoScanSet(any(), any());
    verify(snapshot, never()).verifyNoOverlap(any(), any(), any());

    assertThat(results)
        .containsExactly(
            new FilteredResult(
                recoveredResult, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_CalledTwice_SecondTimeShouldReturnTheSameFromSnapshot(ScanType scanType)
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    Scan anotherScan = prepareScan();
    result = prepareResult(TransactionState.COMMITTED);
    TransactionResult expected = new TransactionResult(result);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    when(snapshot.getResults(scan))
        .thenReturn(Optional.empty())
        .thenReturn(Optional.of(Maps.newLinkedHashMap(ImmutableMap.of(key, expected))));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results1 = scanOrGetScanner(scan, scanType, context);
    List<Result> results2 = scanOrGetScanner(anotherScan, scanType, context);

    // Assert
    verify(scanner).close();
    verify(snapshot).putIntoReadSet(key, Optional.of(expected));
    verify(snapshot).putIntoScanSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key, expected)));
    assertThat(results1.size()).isEqualTo(1);
    assertThat(results1.get(0))
        .isEqualTo(
            new FilteredResult(
                expected, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
    assertThat(results1).isEqualTo(results2);
    verify(storage, never()).scan(scan);
    verify(storage).scan(scanForStorage);
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scan_CalledTwiceUnderRealSnapshot_SecondTimeShouldReturnTheSameFromSnapshot(
      ScanType scanType) throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    Scan anotherScan = prepareScan();
    result = prepareResult(TransactionState.COMMITTED);
    TransactionResult expected = new TransactionResult(result);
    snapshot = new Snapshot(ANY_ID_1, tableMetadataManager, parallelExecutor);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results1 = scanOrGetScanner(scan, scanType, context);
    List<Result> results2 = scanOrGetScanner(anotherScan, scanType, context);

    // Assert
    assertThat(results1.size()).isEqualTo(1);
    assertThat(results1.get(0))
        .isEqualTo(
            new FilteredResult(
                expected, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
    assertThat(results1).isEqualTo(results2);

    verify(scanner).close();
    verify(storage, never()).scan(scan);
    verify(storage).scan(scanForStorage);
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_GetCalledAfterScan_ShouldReturnFromStorage(ScanType scanType)
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    result = prepareResult(TransactionState.COMMITTED);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    Get get = prepareGet();
    Snapshot.Key key = new Snapshot.Key(get);
    Get getForStorage = toGetForStorageFrom(get);
    Optional<TransactionResult> transactionResult = Optional.of(new TransactionResult(result));
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));
    when(snapshot.getResult(key, get)).thenReturn(transactionResult);
    when(snapshot.getResult(key)).thenReturn(transactionResult);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);
    Optional<Result> result = handler.get(get, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(storage).get(getForStorage);
    verify(scanner).close();

    assertThat(results.size()).isEqualTo(1);
    assertThat(result).isPresent();
    assertThat(results.get(0)).isEqualTo(result.get());
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_GetCalledAfterScanUnderRealSnapshot_ShouldReturnFromStorage(
      ScanType scanType) throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    result = prepareResult(TransactionState.COMMITTED);
    snapshot = new Snapshot(ANY_ID_1, tableMetadataManager, parallelExecutor);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);

    Get get = prepareGet();
    Get getForStorage = toGetForStorageFrom(get);
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);
    Optional<Result> result = handler.get(get, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(storage).get(getForStorage);
    verify(scanner).close();

    assertThat(results.size()).isEqualTo(1);
    assertThat(result).isPresent();
    assertThat(results.get(0)).isEqualTo(result.get());
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_CalledAfterDeleteUnderRealSnapshot_ShouldThrowIllegalArgumentException(
      ScanType scanType) throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    result = prepareResult(TransactionState.COMMITTED);

    ImmutableMap<String, Column<?>> columns =
        ImmutableMap.<String, Column<?>>builder()
            .put(ANY_NAME_1, TextColumn.of(ANY_NAME_1, ANY_TEXT_1))
            .put(ANY_NAME_2, TextColumn.of(ANY_NAME_2, ANY_TEXT_3))
            .put(Attribute.ID, TextColumn.of(Attribute.ID, ANY_ID_2))
            .put(Attribute.STATE, IntColumn.of(Attribute.STATE, TransactionState.COMMITTED.get()))
            .put(Attribute.VERSION, IntColumn.of(Attribute.VERSION, 2))
            .put(Attribute.BEFORE_ID, TextColumn.of(Attribute.BEFORE_ID, ANY_ID_1))
            .put(
                Attribute.BEFORE_STATE,
                IntColumn.of(Attribute.BEFORE_STATE, TransactionState.COMMITTED.get()))
            .put(Attribute.BEFORE_VERSION, IntColumn.of(Attribute.BEFORE_VERSION, 1))
            .build();
    Result result2 = new ResultImpl(columns, TABLE_METADATA);

    ConcurrentMap<Snapshot.Key, Optional<TransactionResult>> readSet = new ConcurrentHashMap<>();
    Map<Snapshot.Key, Delete> deleteSet = new HashMap<>();
    snapshot =
        new Snapshot(
            ANY_ID_1,
            tableMetadataManager,
            parallelExecutor,
            readSet,
            new ConcurrentHashMap<>(),
            new HashMap<>(),
            new HashMap<>(),
            deleteSet,
            new ArrayList<>());
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Arrays.asList(result, result2).iterator());
    } else {
      when(scanner.one())
          .thenReturn(Optional.of(result))
          .thenReturn(Optional.of(result2))
          .thenReturn(Optional.empty());
    }
    when(storage.scan(scanForStorage)).thenReturn(scanner);

    Delete delete =
        Delete.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .partitionKey(Key.ofText(ANY_NAME_1, ANY_TEXT_1))
            .clusteringKey(Key.ofText(ANY_NAME_2, ANY_TEXT_3))
            .build();

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    handler.delete(delete, context);

    // check the delete set
    assertThat(deleteSet.size()).isEqualTo(1);
    assertThat(deleteSet).containsKey(new Snapshot.Key(delete));

    assertThatThrownBy(() -> scanOrGetScanner(scan, scanType, context))
        .isInstanceOf(IllegalArgumentException.class);

    verify(scanner).close();
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void
      scanOrGetScanner_CrossPartitionScanAndResultFromStorageGiven_ShouldUpdateSnapshotAndVerifyNoOverlapThenReturn(
          ScanType scanType) throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareCrossPartitionScan();
    Scan scanForStorage =
        Scan.newBuilder(toScanForStorageFrom(scan))
            .clearConditions()
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .or(column(Attribute.BEFORE_PREFIX + ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .build();
    result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(any(ScanAll.class))).thenReturn(scanner);
    TransactionResult transactionResult = new TransactionResult(result);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(scanner).close();
    verify(snapshot).putIntoReadSet(key, Optional.of(transactionResult));
    verify(snapshot)
        .putIntoScanSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key, transactionResult)));
    verify(snapshot)
        .verifyNoOverlap(
            eq(scan),
            eq(ImmutableMap.of(key, transactionResult)),
            eq(scanType == ScanType.SCAN ? ImmutableSet.<Snapshot.Key>of() : ImmutableSet.of(key)));
    assertThat(results.size()).isEqualTo(1);
    assertThat(results.get(0))
        .isEqualTo(
            new FilteredResult(
                transactionResult, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void
      scanOrGetScanner_CrossPartitionScanAndPreparedResultFromStorageGiven_RecoveredRecordMatchesConjunction_ShouldCallRecoveryExecutorWithReturnLatestResultAndRecover(
          ScanType scanType) throws ExecutionException, IOException, CrudException {
    // Arrange
    Scan scan = prepareCrossPartitionScan();
    Scan scanForStorage =
        Scan.newBuilder(toScanForStorageFrom(scan))
            .clearConditions()
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .or(column(Attribute.BEFORE_PREFIX + ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .build();

    result = prepareResult(TransactionState.PREPARED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(any(ScanAll.class))).thenReturn(scanner);

    TransactionResult recoveredResult = mock(TransactionResult.class);

    when(recoveredResult.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_4));
    when(recoveredResult.contains(ANY_NAME_4)).thenReturn(true);
    when(recoveredResult.getAsObject(ANY_NAME_4)).thenReturn(ANY_INT_1);
    when(recoveredResult.getColumns())
        .thenReturn(ImmutableMap.of(ANY_NAME_4, IntColumn.of(ANY_NAME_4, ANY_INT_1)));

    when(snapshot.getResult(key)).thenReturn(Optional.of(new TransactionResult(result)));

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            scan,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(scanner).close();
    verify(snapshot).putIntoReadSet(key, Optional.of(recoveredResult));
    verify(snapshot)
        .putIntoScanSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key, recoveredResult)));
    verify(snapshot)
        .verifyNoOverlap(
            eq(scan),
            eq(ImmutableMap.of(key, recoveredResult)),
            eq(scanType == ScanType.SCAN ? ImmutableSet.<Snapshot.Key>of() : ImmutableSet.of(key)));

    assertThat(results)
        .containsExactly(
            new FilteredResult(
                recoveredResult, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void
      scanOrGetScanner_CrossPartitionScanAndPreparedResultFromStorageGiven_RecoveredRecordDoesNotMatchConjunction_ShouldCallRecoveryExecutorWithReturnLatestResultAndRecover(
          ScanType scanType) throws ExecutionException, IOException, CrudException {
    // Arrange
    Scan scan = prepareCrossPartitionScan();
    Scan scanForStorage =
        Scan.newBuilder(toScanForStorageFrom(scan))
            .clearConditions()
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .or(column(Attribute.BEFORE_PREFIX + ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .build();

    result = prepareResult(TransactionState.PREPARED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    if (scanType == ScanType.SCAN) {
      when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
    } else {
      when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    }
    when(storage.scan(any(ScanAll.class))).thenReturn(scanner);

    TransactionResult recoveredResult = mock(TransactionResult.class);

    when(recoveredResult.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_4));
    when(recoveredResult.contains(ANY_NAME_4)).thenReturn(true);
    when(recoveredResult.getAsObject(ANY_NAME_4)).thenReturn(ANY_INT_2);
    when(recoveredResult.getColumns())
        .thenReturn(ImmutableMap.of(ANY_NAME_4, IntColumn.of(ANY_NAME_4, ANY_INT_2)));

    when(snapshot.getResult(key)).thenReturn(Optional.of(new TransactionResult(result)));

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            scan,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    verify(storage).scan(scanForStorage);
    verify(scanner).close();
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot).putIntoScanSet(scan, Maps.newLinkedHashMap());
    verify(snapshot).verifyNoOverlap(scan, ImmutableMap.of(), ImmutableSet.of());

    assertThat(results).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_WithLimit_ShouldReturnLimitedResults(ScanType scanType)
      throws CrudException, ExecutionException, IOException {
    // Arrange
    Scan scanWithLimit = Scan.newBuilder(prepareScan()).limit(2).build();
    // The scan is read with its limit first
    Scan scanForStorage = toScanForStorageFrom(scanWithLimit);

    Result result1 = prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.COMMITTED);
    Result result2 = prepareResult(ANY_TEXT_1, ANY_TEXT_3, TransactionState.COMMITTED);

    Snapshot.Key key1 = new Snapshot.Key(scanWithLimit, result1, TABLE_METADATA);
    Snapshot.Key key2 = new Snapshot.Key(scanWithLimit, result2, TABLE_METADATA);

    TransactionResult transactionResult1 = new TransactionResult(result1);
    TransactionResult transactionResult2 = new TransactionResult(result2);

    // Set up mock scanner to return two results. Both scan paths read the records of the probe
    // with one()
    when(scanner.one())
        .thenReturn(Optional.of(result1))
        .thenReturn(Optional.of(result2))
        .thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(scanner);

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scanWithLimit, scanType, context);

    // Assert
    assertThat(results).hasSize(2);
    assertThat(results.get(0))
        .isEqualTo(
            new FilteredResult(
                transactionResult1, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
    assertThat(results.get(1))
        .isEqualTo(
            new FilteredResult(
                transactionResult2, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));

    verify(storage).scan(scanForStorage);
    verify(storage, never()).scan(Scan.newBuilder(scanForStorage).limit(0).build());
    verify(scanner).close();
    verify(snapshot).putIntoReadSet(key1, Optional.of(transactionResult1));
    verify(snapshot).putIntoReadSet(key2, Optional.of(transactionResult2));

    @SuppressWarnings("unchecked")
    ArgumentCaptor<LinkedHashMap<Snapshot.Key, TransactionResult>> resultsCaptor =
        ArgumentCaptor.forClass(LinkedHashMap.class);
    verify(snapshot).putIntoScanSet(eq(scanWithLimit), resultsCaptor.capture());

    LinkedHashMap<Snapshot.Key, TransactionResult> capturedResults = resultsCaptor.getValue();
    assertThat(capturedResults).hasSize(2);
    assertThat(capturedResults).containsKeys(key1, key2);
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_WithLimitExceedingAvailableResults_ShouldReturnAllAvailableResults(
      ScanType scanType) throws CrudException, ExecutionException, IOException {
    // Arrange
    Scan scanWithLimit =
        Scan.newBuilder(prepareScan()).limit(5).build(); // Limit higher than available results
    // The scan is read with its limit first
    Scan scanForStorage = toScanForStorageFrom(scanWithLimit);

    Result result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key1 = new Snapshot.Key(scanWithLimit, result, TABLE_METADATA);
    TransactionResult transactionResult1 = new TransactionResult(result);

    // Set up mock scanner to return one result (less than limit). Both scan paths read the records
    // of the probe with one()
    when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(scanner);

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scanWithLimit, scanType, context);

    // Assert
    assertThat(results).hasSize(1);
    verify(storage).scan(scanForStorage);
    verify(storage, never()).scan(Scan.newBuilder(scanForStorage).limit(0).build());
    verify(scanner).close();
    verify(snapshot).putIntoReadSet(key1, Optional.of(transactionResult1));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void
      scanOrGetScanner_WithLimit_UncommittedResult_ShouldCallRecoveryExecutorWithReturnLatestResultAndRecover(
          ScanType scanType) throws ExecutionException, IOException, CrudException {
    // Arrange
    Scan scanWithLimit = Scan.newBuilder(prepareScan()).limit(2).build();
    Scan probeScanForStorage = toScanForStorageFrom(scanWithLimit);
    Scan scanForStorage = Scan.newBuilder(probeScanForStorage).limit(0).build();

    Result uncommittedResult1 = prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.DELETED);
    Result uncommittedResult2 = prepareResult(ANY_TEXT_1, ANY_TEXT_3, TransactionState.PREPARED);
    Result uncommittedResult3 = prepareResult(ANY_TEXT_1, ANY_TEXT_4, TransactionState.PREPARED);

    Snapshot.Key key1 = new Snapshot.Key(scanWithLimit, uncommittedResult1, TABLE_METADATA);
    Snapshot.Key key2 = new Snapshot.Key(scanWithLimit, uncommittedResult2, TABLE_METADATA);
    Snapshot.Key key3 = new Snapshot.Key(scanWithLimit, uncommittedResult3, TABLE_METADATA);

    // The probe reads the first two records, which are uncommitted, so the scan is read again
    // without the limit
    List<FakeStorageScanner> storageScanners =
        stubStorageScan(
            probeScanForStorage, uncommittedResult1, uncommittedResult2, uncommittedResult3);

    TransactionResult recoveredResult1 = mock(TransactionResult.class);
    when(recoveredResult1.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_3));
    when(recoveredResult1.contains(ANY_NAME_3)).thenReturn(true);
    when(recoveredResult1.getAsObject(ANY_NAME_3)).thenReturn(ANY_TEXT_3);
    when(recoveredResult1.getColumns())
        .thenReturn(ImmutableMap.of(ANY_NAME_3, TextColumn.of(ANY_NAME_3, ANY_TEXT_3)));

    TransactionResult recoveredResult2 = mock(TransactionResult.class);
    when(recoveredResult2.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_3));
    when(recoveredResult2.contains(ANY_NAME_3)).thenReturn(true);
    when(recoveredResult2.getAsObject(ANY_NAME_3)).thenReturn(ANY_TEXT_4);
    when(recoveredResult2.getColumns())
        .thenReturn(ImmutableMap.of(ANY_NAME_3, TextColumn.of(ANY_NAME_3, ANY_TEXT_4)));

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key1,
            scanWithLimit,
            new TransactionResult(uncommittedResult1),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(new RecoveryExecutor.Result(key1, Optional.empty(), recoveryFuture, false));
    when(recoveryExecutor.execute(
            key2,
            scanWithLimit,
            new TransactionResult(uncommittedResult2),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(
                key2, Optional.of(recoveredResult1), recoveryFuture, false));
    when(recoveryExecutor.execute(
            key3,
            scanWithLimit,
            new TransactionResult(uncommittedResult3),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(
                key3, Optional.of(recoveredResult2), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scanWithLimit, scanType, context);

    // Assert
    InOrder storageInOrder = inOrder(storage);
    storageInOrder.verify(storage).scan(probeScanForStorage);
    storageInOrder.verify(storage).scan(scanForStorage);
    assertThat(storageScanners).hasSize(2).allMatch(FakeStorageScanner::isClosed);
    // Each record is recovered once, by the read without the limit
    verify(recoveryExecutor, times(3)).execute(any(), any(), any(), any(), any());
    verify(snapshot).putIntoReadSet(key2, Optional.of(recoveredResult1));
    verify(snapshot).putIntoReadSet(key3, Optional.of(recoveredResult2));
    verify(snapshot)
        .putIntoScanSet(
            scanWithLimit,
            Maps.newLinkedHashMap(ImmutableMap.of(key2, recoveredResult1, key3, recoveredResult2)));
    verify(snapshot)
        .verifyNoOverlap(
            eq(scanWithLimit),
            eq(ImmutableMap.of(key2, recoveredResult1, key3, recoveredResult2)),
            eq(
                scanType == ScanType.SCAN
                    ? ImmutableSet.<Snapshot.Key>of()
                    : ImmutableSet.of(key2, key3)));

    assertThat(results)
        .containsExactly(
            new FilteredResult(
                recoveredResult1, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false),
            new FilteredResult(
                recoveredResult2, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_WithLimitAndMoreRecordsThanLimit_ShouldReturnFirstRecordsInOrder(
      ScanType scanType) throws CrudException, ExecutionException {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScan()).limit(2).build();
    TransactionResult result1 = prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.COMMITTED);
    TransactionResult result2 = prepareResult(ANY_TEXT_1, ANY_TEXT_3, TransactionState.COMMITTED);
    TransactionResult result3 = prepareResult(ANY_TEXT_1, ANY_TEXT_4, TransactionState.COMMITTED);
    TransactionResult result4 = prepareResult(ANY_TEXT_1, ANY_TEXT_5, TransactionState.COMMITTED);
    List<FakeStorageScanner> storageScanners =
        stubStorageScan(toScanForStorageFrom(scan), result1, result2, result3, result4);
    Snapshot.Key key1 = new Snapshot.Key(scan, result1, TABLE_METADATA);
    Snapshot.Key key2 = new Snapshot.Key(scan, result2, TABLE_METADATA);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    assertThat(results)
        .containsExactly(
            new FilteredResult(result1, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false),
            new FilteredResult(
                result2, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
    verify(snapshot).putIntoReadSet(key1, Optional.of(result1));
    verify(snapshot).putIntoReadSet(key2, Optional.of(result2));
    verify(snapshot, times(2)).putIntoReadSet(any(), any());
    verify(snapshot)
        .putIntoScanSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key1, result1, key2, result2)));
    verify(snapshot)
        .verifyNoOverlap(
            scan,
            ImmutableMap.of(key1, result1, key2, result2),
            scanType == ScanType.SCAN
                ? ImmutableSet.<Snapshot.Key>of()
                : ImmutableSet.of(key1, key2));

    // The records of the probe are all committed, so the scan is read only once, with its limit
    verify(storage).scan(toScanForStorageFrom(scan));
    verify(storage, never()).scan(Scan.newBuilder(toScanForStorageFrom(scan)).limit(0).build());
    assertThat(storageScanners).hasSize(1).allMatch(FakeStorageScanner::isClosed);
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_WithLimitAndFirstRecordRolledBack_ShouldReturnNextRecordsInOrder(
      ScanType scanType) throws CrudException, ExecutionException {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScan()).limit(2).build();
    TransactionResult result1 = prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.PREPARED);
    TransactionResult result2 = prepareResult(ANY_TEXT_1, ANY_TEXT_3, TransactionState.COMMITTED);
    TransactionResult result3 = prepareResult(ANY_TEXT_1, ANY_TEXT_4, TransactionState.COMMITTED);
    TransactionResult result4 = prepareResult(ANY_TEXT_1, ANY_TEXT_5, TransactionState.COMMITTED);
    List<FakeStorageScanner> storageScanners =
        stubStorageScan(toScanForStorageFrom(scan), result1, result2, result3, result4);
    Snapshot.Key key1 = new Snapshot.Key(scan, result1, TABLE_METADATA);
    Snapshot.Key key2 = new Snapshot.Key(scan, result2, TABLE_METADATA);
    Snapshot.Key key3 = new Snapshot.Key(scan, result3, TABLE_METADATA);

    // The first record is a PREPARED insert, which the recovery rolls back to nothing
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            key1,
            scan,
            new TransactionResult(result1),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(new RecoveryExecutor.Result(key1, Optional.empty(), recoveryFuture, true));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    assertThat(results)
        .containsExactly(
            new FilteredResult(result2, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false),
            new FilteredResult(
                result3, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
    verify(recoveryExecutor).execute(any(), any(), any(), any(), any());
    verify(snapshot).putIntoReadSet(key2, Optional.of(result2));
    verify(snapshot).putIntoReadSet(key3, Optional.of(result3));
    verify(snapshot, times(2)).putIntoReadSet(any(), any());
    verify(snapshot)
        .putIntoScanSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key2, result2, key3, result3)));
    verify(snapshot)
        .verifyNoOverlap(
            scan,
            ImmutableMap.of(key2, result2, key3, result3),
            scanType == ScanType.SCAN
                ? ImmutableSet.<Snapshot.Key>of()
                : ImmutableSet.of(key2, key3));

    // The probe read an uncommitted record, so its records are discarded unprocessed, and the scan
    // is read again without the limit. The record is recovered only once, verified above
    InOrder storageInOrder = inOrder(storage);
    storageInOrder.verify(storage).scan(toScanForStorageFrom(scan));
    storageInOrder
        .verify(storage)
        .scan(Scan.newBuilder(toScanForStorageFrom(scan)).limit(0).build());
    assertThat(storageScanners).hasSize(2).allMatch(FakeStorageScanner::isClosed);
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_WithLimitAndConjunction_CommittedRecordNotMatchingConjunction_ShouldSkipIt(
      ScanType scanType) throws CrudException, ExecutionException {
    // Arrange
    Scan scan =
        Scan.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .partitionKey(Key.ofText(ANY_NAME_1, ANY_TEXT_1))
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .limit(2)
            .build();
    Scan scanForStorage =
        Scan.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .partitionKey(Key.ofText(ANY_NAME_1, ANY_TEXT_1))
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .or(column(Attribute.BEFORE_PREFIX + ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .consistency(Consistency.LINEARIZABLE)
            .build();

    // The storage returns the first record because its before-image matches the conjunction, but
    // the record itself no longer does
    TransactionResult result1 = prepareResult(ANY_TEXT_2, TransactionState.COMMITTED, ANY_INT_2);
    TransactionResult result2 = prepareResult(ANY_TEXT_3, TransactionState.COMMITTED, ANY_INT_1);
    TransactionResult result3 = prepareResult(ANY_TEXT_4, TransactionState.COMMITTED, ANY_INT_1);
    List<FakeStorageScanner> storageScanners =
        stubStorageScan(scanForStorage, result1, result2, result3);
    Snapshot.Key key2 = new Snapshot.Key(scan, result2, TABLE_METADATA);
    Snapshot.Key key3 = new Snapshot.Key(scan, result3, TABLE_METADATA);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    assertThat(results)
        .containsExactly(
            new FilteredResult(result2, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false),
            new FilteredResult(
                result3, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
    verify(snapshot).putIntoReadSet(key2, Optional.of(result2));
    verify(snapshot).putIntoReadSet(key3, Optional.of(result3));
    verify(snapshot, times(2)).putIntoReadSet(any(), any());
    verify(snapshot)
        .putIntoScanSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key2, result2, key3, result3)));
    verify(snapshot)
        .verifyNoOverlap(
            scan,
            ImmutableMap.of(key2, result2, key3, result3),
            scanType == ScanType.SCAN
                ? ImmutableSet.<Snapshot.Key>of()
                : ImmutableSet.of(key2, key3));
    verifyNoInteractions(recoveryExecutor);

    // The probe read a record that does not match the conjunction as it is, so the scan is read
    // again without the limit
    InOrder storageInOrder = inOrder(storage);
    storageInOrder.verify(storage).scan(Scan.newBuilder(scanForStorage).limit(2).build());
    storageInOrder.verify(storage).scan(scanForStorage);
    assertThat(storageScanners).hasSize(2).allMatch(FakeStorageScanner::isClosed);
  }

  @Test
  void getScanner_WithLimit_ClosedBeforeReachingLimit_ShouldPutOnlyReturnedRecordsIntoScannerSet()
      throws CrudException, ExecutionException {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScan()).limit(3).build();
    TransactionResult result1 = prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.COMMITTED);
    TransactionResult result2 = prepareResult(ANY_TEXT_1, ANY_TEXT_3, TransactionState.COMMITTED);
    TransactionResult result3 = prepareResult(ANY_TEXT_1, ANY_TEXT_4, TransactionState.COMMITTED);
    TransactionResult result4 = prepareResult(ANY_TEXT_1, ANY_TEXT_5, TransactionState.COMMITTED);
    List<FakeStorageScanner> storageScanners =
        stubStorageScan(toScanForStorageFrom(scan), result1, result2, result3, result4);
    Snapshot.Key key1 = new Snapshot.Key(scan, result1, TABLE_METADATA);
    Snapshot.Key key2 = new Snapshot.Key(scan, result2, TABLE_METADATA);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SERIALIZABLE, false, false);

    // Act
    List<Result> results = new ArrayList<>();
    try (TransactionCrudOperable.Scanner transactionScanner = handler.getScanner(scan, context)) {
      results.add(transactionScanner.one().orElseThrow(AssertionError::new));
      results.add(transactionScanner.one().orElseThrow(AssertionError::new));
    }

    // Assert
    assertThat(results)
        .containsExactly(
            new FilteredResult(result1, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false),
            new FilteredResult(
                result2, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
    verify(snapshot).putIntoReadSet(key1, Optional.of(result1));
    verify(snapshot).putIntoReadSet(key2, Optional.of(result2));
    verify(snapshot, times(2)).putIntoReadSet(any(), any());
    verify(snapshot)
        .putIntoScannerSet(
            scan, Maps.newLinkedHashMap(ImmutableMap.of(key1, result1, key2, result2)));
    verify(snapshot, never()).putIntoScanSet(any(), any());
    verify(snapshot)
        .verifyNoOverlap(
            scan, ImmutableMap.of(key1, result1, key2, result2), ImmutableSet.of(key1, key2));
    verify(storage).scan(toScanForStorageFrom(scan));
    assertThat(storageScanners).hasSize(1).allMatch(FakeStorageScanner::isClosed);
  }

  @Test
  void getScanner_WithLimit_RecordWrittenBeforeItIsReturned_ShouldNotExemptIt()
      throws CrudException, ExecutionException {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScan()).limit(3).build();
    TransactionResult result1 = prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.COMMITTED);
    TransactionResult result2 = prepareResult(ANY_TEXT_1, ANY_TEXT_3, TransactionState.COMMITTED);
    TransactionResult result3 = prepareResult(ANY_TEXT_1, ANY_TEXT_4, TransactionState.COMMITTED);
    stubStorageScan(toScanForStorageFrom(scan), result1, result2, result3);
    Snapshot.Key key1 = new Snapshot.Key(scan, result1, TABLE_METADATA);
    Snapshot.Key key2 = new Snapshot.Key(scan, result2, TABLE_METADATA);
    Snapshot.Key key3 = new Snapshot.Key(scan, result3, TABLE_METADATA);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    try (TransactionCrudOperable.Scanner transactionScanner = handler.getScanner(scan, context)) {
      assertThat(transactionScanner.one()).isPresent();
      // The transaction writes the second record after seeing the first one, before the scanner
      // returns the second one
      when(snapshot.containsKeyInWriteSet(key2)).thenReturn(true);
      assertThat(transactionScanner.one()).isPresent();
      assertThat(transactionScanner.one()).isPresent();
      assertThat(transactionScanner.one()).isNotPresent();
    }

    // Assert
    verify(snapshot)
        .verifyNoOverlap(
            scan,
            ImmutableMap.of(key1, result1, key2, result2, key3, result3),
            ImmutableSet.of(key1, key3));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void
      scanOrGetScanner_WithLimitAndRangeReadToTheEnd_UncommittedRecordInProbe_ShouldUseProbeWithoutReadingAgain(
          ScanType scanType) throws CrudException, ExecutionException {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScan()).limit(5).build();
    TransactionResult result1 = prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.PREPARED);
    TransactionResult result2 = prepareResult(ANY_TEXT_1, ANY_TEXT_3, TransactionState.COMMITTED);
    TransactionResult result3 = prepareResult(ANY_TEXT_1, ANY_TEXT_4, TransactionState.COMMITTED);
    List<FakeStorageScanner> storageScanners =
        stubStorageScan(toScanForStorageFrom(scan), result1, result2, result3);
    Snapshot.Key key1 = new Snapshot.Key(scan, result1, TABLE_METADATA);

    // The first record is a PREPARED insert, which the recovery rolls back to nothing
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            key1,
            scan,
            new TransactionResult(result1),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(new RecoveryExecutor.Result(key1, Optional.empty(), recoveryFuture, true));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    assertThat(results)
        .containsExactly(
            new FilteredResult(result2, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false),
            new FilteredResult(
                result3, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
    verify(recoveryExecutor).execute(any(), any(), any(), any(), any());

    // The probe returned fewer records than the limit, so it read every record in the range, and
    // its records are used even though one of them is uncommitted
    verify(storage).scan(toScanForStorageFrom(scan));
    verify(storage, never()).scan(Scan.newBuilder(toScanForStorageFrom(scan)).limit(0).build());
    assertThat(storageScanners).hasSize(1).allMatch(FakeStorageScanner::isClosed);
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void
      scanOrGetScanner_WithLimit_RecordChangedBetweenProbeAndReadWithoutLimit_ShouldUseOnlyRecordsReadWithoutLimit(
          ScanType scanType) throws CrudException, ExecutionException {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScan()).limit(2).build();
    Scan probeScanForStorage = toScanForStorageFrom(scan);
    Scan scanForStorage = Scan.newBuilder(probeScanForStorage).limit(0).build();
    TransactionResult result1 = prepareResult(ANY_TEXT_2, TransactionState.PREPARED, ANY_INT_1);
    TransactionResult result2Old = prepareResult(ANY_TEXT_3, TransactionState.COMMITTED, ANY_INT_1);
    TransactionResult result2New = prepareResult(ANY_TEXT_3, TransactionState.COMMITTED, ANY_INT_2);
    TransactionResult result3 = prepareResult(ANY_TEXT_4, TransactionState.COMMITTED, ANY_INT_1);

    // Another transaction updates the second record between the probe and the read without the
    // limit
    when(storage.scan(probeScanForStorage))
        .thenReturn(new FakeStorageScanner(Arrays.asList(result1, result2Old)));
    when(storage.scan(scanForStorage))
        .thenReturn(new FakeStorageScanner(Arrays.asList(result1, result2New, result3)));
    Snapshot.Key key1 = new Snapshot.Key(scan, result1, TABLE_METADATA);
    Snapshot.Key key2 = new Snapshot.Key(scan, result2New, TABLE_METADATA);
    Snapshot.Key key3 = new Snapshot.Key(scan, result3, TABLE_METADATA);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            key1,
            scan,
            new TransactionResult(result1),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(new RecoveryExecutor.Result(key1, Optional.empty(), recoveryFuture, true));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    assertThat(results)
        .containsExactly(
            new FilteredResult(
                result2New, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false),
            new FilteredResult(
                result3, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
    verify(snapshot).putIntoReadSet(key2, Optional.of(result2New));
    verify(snapshot).putIntoReadSet(key3, Optional.of(result3));
    verify(snapshot, times(2)).putIntoReadSet(any(), any());
    verify(snapshot)
        .putIntoScanSet(
            scan, Maps.newLinkedHashMap(ImmutableMap.of(key2, result2New, key3, result3)));
    verify(recoveryExecutor).execute(any(), any(), any(), any(), any());
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_IndexScanWithLimit_UncommittedRecordInProbe_ShouldReadAgainWithoutLimit(
      ScanType scanType) throws CrudException, ExecutionException {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScanWithIndex()).limit(2).build();
    Scan probeScanForStorage = toScanForStorageFrom(scan);
    TransactionResult result1 = prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.PREPARED);
    TransactionResult result2 = prepareResult(ANY_TEXT_1, ANY_TEXT_3, TransactionState.COMMITTED);
    TransactionResult result3 = prepareResult(ANY_TEXT_1, ANY_TEXT_4, TransactionState.COMMITTED);
    List<FakeStorageScanner> storageScanners =
        stubStorageScan(probeScanForStorage, result1, result2, result3);
    Snapshot.Key key1 = new Snapshot.Key(scan, result1, TABLE_METADATA);

    // The recovery rolls the first record back to an index value other than the queried one
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            key1,
            scan,
            new TransactionResult(result1),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(
                key1,
                Optional.of(prepareResultWithIndexColumnValue(ANY_TEXT_4)),
                recoveryFuture,
                true));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    List<Result> results = scanOrGetScanner(scan, scanType, context);

    // Assert
    assertThat(results)
        .containsExactly(
            new FilteredResult(result2, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false),
            new FilteredResult(
                result3, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
    verify(recoveryExecutor).execute(any(), any(), any(), any(), any());
    InOrder storageInOrder = inOrder(storage);
    storageInOrder.verify(storage).scan(probeScanForStorage);
    storageInOrder.verify(storage).scan(Scan.newBuilder(probeScanForStorage).limit(0).build());
    assertThat(storageScanners).hasSize(2).allMatch(FakeStorageScanner::isClosed);
  }

  @ParameterizedTest
  @CsvSource({
    "SNAPSHOT, PARTITION, true",
    "SNAPSHOT, INDEX, true",
    "SNAPSHOT, CROSS_PARTITION, true",
    "READ_COMMITTED, PARTITION, true",
    "READ_COMMITTED, INDEX, true",
    "READ_COMMITTED, CROSS_PARTITION, true",
    "SERIALIZABLE, PARTITION, true",
    "SERIALIZABLE, INDEX, false",
    "SERIALIZABLE, CROSS_PARTITION, false",
  })
  void scan_WithLimit_ShouldProbeUnlessSerializableAndNotPartitionScan(
      Isolation isolation, String scanKind, boolean probed)
      throws CrudException, ExecutionException {
    // Arrange
    Scan base;
    switch (scanKind) {
      case "PARTITION":
        base = prepareScan();
        break;
      case "INDEX":
        base = prepareScanWithIndex();
        break;
      case "CROSS_PARTITION":
        base = prepareCrossPartitionScan();
        break;
      default:
        throw new AssertionError();
    }
    Scan scan = Scan.newBuilder(base).limit(2).build();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, isolation, false, false);

    // Act
    handler.scan(scan, context);

    // Assert
    verify(storage).scan(ConsensusCommitUtils.prepareScanForStorage(scan, TABLE_METADATA, probed));
    verify(storage, never())
        .scan(ConsensusCommitUtils.prepareScanForStorage(scan, TABLE_METADATA, !probed));
  }

  @Test
  void getScanner_WithLimitEqualToScanFetchSize_ShouldProbe()
      throws CrudException, ExecutionException {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScan()).limit(SCAN_FETCH_SIZE).build();
    Scan scanForStorage = toScanForStorageFrom(scan);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    try (TransactionCrudOperable.Scanner transactionScanner = handler.getScanner(scan, context)) {
      transactionScanner.all();
    }

    // Assert
    verify(storage).scan(scanForStorage);
    verify(storage, never()).scan(Scan.newBuilder(scanForStorage).limit(0).build());
  }

  @Test
  void getScanner_WithLimitExceedingScanFetchSize_ShouldReadWithoutLimitOnly()
      throws CrudException, ExecutionException {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScan()).limit(SCAN_FETCH_SIZE + 1).build();
    Scan scanForStorage = toScanForStorageFrom(scan);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    try (TransactionCrudOperable.Scanner transactionScanner = handler.getScanner(scan, context)) {
      transactionScanner.all();
    }

    // Assert
    verify(storage).scan(Scan.newBuilder(scanForStorage).limit(0).build());
    verify(storage, never()).scan(scanForStorage);
  }

  @Test
  void getScanner_WithLimit_ProbeUsed_ShouldPutRecordIntoReadSetOnlyWhenReturningIt()
      throws CrudException, ExecutionException {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScan()).limit(3).build();
    TransactionResult result1 = prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.COMMITTED);
    TransactionResult result2 = prepareResult(ANY_TEXT_1, ANY_TEXT_3, TransactionState.COMMITTED);
    TransactionResult result3 = prepareResult(ANY_TEXT_1, ANY_TEXT_4, TransactionState.COMMITTED);
    List<FakeStorageScanner> storageScanners =
        stubStorageScan(toScanForStorageFrom(scan), result1, result2, result3);
    Snapshot.Key key1 = new Snapshot.Key(scan, result1, TABLE_METADATA);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    try (TransactionCrudOperable.Scanner transactionScanner = handler.getScanner(scan, context)) {
      // Act
      Optional<Result> first = transactionScanner.one();

      // Assert
      assertThat(first)
          .hasValue(
              new FilteredResult(
                  result1, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
      // The probe has read all three records, but only the returned one is in the read set
      assertThat(storageScanners).hasSize(1);
      verify(snapshot).putIntoReadSet(key1, Optional.of(result1));
      verify(snapshot, times(1)).putIntoReadSet(any(), any());
    }
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scanOrGetScanner_WithLimit_ReadingProbeFails_ShouldThrowCrudExceptionAndCloseStorageScanner(
      ScanType scanType) throws ExecutionException, IOException {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScan()).limit(2).build();
    Scan scanForStorage = toScanForStorageFrom(scan);
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    when(scanner.one()).thenThrow(new ExecutionException("error"));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(() -> scanOrGetScanner(scan, scanType, context))
        .isInstanceOf(CrudException.class)
        .hasMessageStartingWith(
            CoreError.CONSENSUS_COMMIT_SCANNING_RECORDS_FROM_STORAGE_FAILED.buildCode());
    verify(scanner, times(1)).close();
    verify(storage, never()).scan(Scan.newBuilder(scanForStorage).limit(0).build());
  }

  @Test
  void scan_IndexScanWithLimitAndRetryLimitExceeded_ShouldProbeInEveryAttempt() throws Exception {
    // Arrange
    Scan scan = Scan.newBuilder(prepareScanWithIndex()).limit(2).build();
    Scan probeScanForStorage = toScanForStorageFrom(scan);
    TransactionResult result1 = prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.COMMITTED);
    TransactionResult result2 = prepareResult(ANY_TEXT_1, ANY_TEXT_3, TransactionState.COMMITTED);
    stubStorageScan(probeScanForStorage, result1, result2);

    // The before-index scan always finds a record that the recovery rolls back
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    when(storage.scan(probeOf(expectedBeforeIndexScan))).thenAnswer(i -> scannerOf(preparedResult));
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(
            new RecoveryExecutor.Result(
                new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
                Optional.of(preparedResult),
                recoveryFuture,
                true));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(() -> handler.scan(scan, context))
        .isInstanceOf(CrudConflictException.class)
        .hasMessageStartingWith(
            CoreError.CONSENSUS_COMMIT_BEFORE_INDEX_RECOVERY_RETRY_LIMIT_EXCEEDED.buildCode());
    verify(storage, times(3)).scan(probeScanForStorage);
    verify(storage, never()).scan(Scan.newBuilder(probeScanForStorage).limit(0).build());
    verify(snapshot, never()).putIntoReadSet(any(), any());
  }

  @Test
  public void
      scan_RuntimeExceptionCausedByExecutionExceptionThrownByIteratorHasNext_ShouldThrowCrudException()
          throws ExecutionException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    @SuppressWarnings("unchecked")
    Iterator<Result> iterator = mock(Iterator.class);
    ExecutionException executionException = mock(ExecutionException.class);
    RuntimeException runtimeException = mock(RuntimeException.class);
    when(runtimeException.getCause()).thenReturn(executionException);
    when(iterator.hasNext()).thenThrow(runtimeException);
    when(scanner.iterator()).thenReturn(iterator);
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(() -> handler.scan(scan, context))
        .isInstanceOf(CrudException.class)
        .hasCause(executionException);

    verify(scanner).close();
  }

  @Test
  public void
      scan_RuntimeExceptionWithExecutionExceptionCauseThrownByIteratorHasNext_ShouldThrowCrudException()
          throws ExecutionException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    @SuppressWarnings("unchecked")
    Iterator<Result> iterator = mock(Iterator.class);
    ExecutionException executionException = mock(ExecutionException.class);
    RuntimeException runtimeException = new RuntimeException(executionException);
    when(iterator.hasNext()).thenThrow(runtimeException);
    when(scanner.iterator()).thenReturn(iterator);
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(() -> handler.scan(scan, context))
        .isInstanceOf(CrudException.class)
        .hasCause(executionException);

    verify(scanner).close();
  }

  @Test
  public void
      scan_RuntimeExceptionWithoutExecutionExceptionCauseThrownByIteratorHasNext_ShouldThrowRuntimeException()
          throws ExecutionException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    @SuppressWarnings("unchecked")
    Iterator<Result> iterator = mock(Iterator.class);
    RuntimeException runtimeException = mock(RuntimeException.class);
    when(iterator.hasNext()).thenThrow(runtimeException);
    when(scanner.iterator()).thenReturn(iterator);
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(() -> handler.scan(scan, context)).isSameAs(runtimeException);

    verify(scanner).close();
  }

  @Test
  public void getScanner_ExecutionExceptionThrownByScannerOne_ShouldThrowCrudException()
      throws ExecutionException, IOException, CrudException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    ExecutionException executionException = mock(ExecutionException.class);
    when(scanner.one()).thenThrow(executionException);
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    TransactionCrudOperable.Scanner actualScanner = handler.getScanner(scan, context);
    assertThatThrownBy(actualScanner::one)
        .isInstanceOf(CrudException.class)
        .hasCause(executionException);

    verify(scanner).close();
  }

  @Test
  public void
      getScanner_ScannerNotFullyScanned_ValidationRequired_ShouldPutReadSetAndScannerSetInSnapshotAndVerifyScan()
          throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    Result result1 = prepareResult(TransactionState.COMMITTED);
    Result result2 = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key1 = new Snapshot.Key(scan, result1, TABLE_METADATA);
    TransactionResult txResult1 = new TransactionResult(result1);
    when(scanner.one())
        .thenReturn(Optional.of(result1))
        .thenReturn(Optional.of(result2))
        .thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SERIALIZABLE, false, false);

    // Act
    TransactionCrudOperable.Scanner actualScanner = handler.getScanner(scan, context);
    Optional<Result> actualResult = actualScanner.one();
    actualScanner.close();

    // Assert
    verify(storage).scan(scanForStorage);
    verify(scanner).close();
    verify(snapshot).putIntoReadSet(key1, Optional.of(txResult1));
    verify(snapshot)
        .putIntoScannerSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key1, txResult1)));
    verify(snapshot).verifyNoOverlap(scan, ImmutableMap.of(key1, txResult1), ImmutableSet.of(key1));

    assertThat(actualResult)
        .hasValue(
            new FilteredResult(
                txResult1, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @Test
  public void getScanner_ScannerProducedKeyAlreadyInWriteSet_ShouldNotExemptTheKey()
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    Result result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    TransactionResult txResult = new TransactionResult(result);
    when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    // The transaction wrote the record before the scanner produced it
    when(snapshot.containsKeyInWriteSet(key)).thenReturn(true);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    try (TransactionCrudOperable.Scanner actualScanner = handler.getScanner(scan, context)) {
      actualScanner.one();
    }

    // Assert
    // The key must not be exempt, so the overlap check still rejects it
    verify(snapshot).verifyNoOverlap(scan, ImmutableMap.of(key, txResult), ImmutableSet.of());
  }

  @Test
  public void getScanner_ScannerProducedKeyAlreadyInDeleteSet_ShouldNotExemptTheKey()
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    Result result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    TransactionResult txResult = new TransactionResult(result);
    when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    when(snapshot.containsKeyInDeleteSet(key)).thenReturn(true);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    try (TransactionCrudOperable.Scanner actualScanner = handler.getScanner(scan, context)) {
      actualScanner.one();
    }

    // Assert
    verify(snapshot).verifyNoOverlap(scan, ImmutableMap.of(key, txResult), ImmutableSet.of());
  }

  @Test
  public void getScanner_ScannerProducedRowFilteredOutByConjunction_ShouldNotExemptTheKey()
      throws ExecutionException, CrudException, IOException {
    // Arrange: the storage row is committed but its current ANY_NAME_4 value (ANY_INT_1) does not
    // satisfy the scan conjunction (ANY_NAME_4 = ANY_INT_2), so the conjunction filter drops it and
    // the caller never sees it.
    Scan scan =
        Scan.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .all()
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_2))
            .build();
    Scan scanForStorage = toScanForStorageFrom(scan);
    Result result = prepareResult(TransactionState.COMMITTED);
    when(scanner.one()).thenReturn(Optional.of(result)).thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    try (TransactionCrudOperable.Scanner actualScanner = handler.getScanner(scan, context)) {
      actualScanner.one();
    }

    // Assert
    // A row that is never delivered must not become exempt. Otherwise a later write to that key
    // would skip the range and conjunction checks even though the scan did not return the record.
    verify(snapshot).verifyNoOverlap(scan, ImmutableMap.of(), ImmutableSet.of());
    verify(snapshot, never()).putIntoReadSet(any(), any());
  }

  @Test
  public void getScanner_SnapshotScannerProducedKeyAlreadyInWriteSet_ShouldNotExemptTheKey()
      throws ExecutionException, CrudException, IOException {
    // Arrange: the scan is already in the scan set, so the cached snapshot scanner serves it
    Scan scan = prepareScan();
    Result result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    TransactionResult txResult = new TransactionResult(result);
    when(snapshot.getResults(scan))
        .thenReturn(Optional.of(Maps.newLinkedHashMap(ImmutableMap.of(key, txResult))));
    when(snapshot.containsKeyInWriteSet(key)).thenReturn(true);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    try (TransactionCrudOperable.Scanner actualScanner = handler.getScanner(scan, context)) {
      actualScanner.one();
    }

    // Assert
    // A repeated identical scan after a write must stay rejected
    verify(snapshot).verifyNoOverlap(scan, ImmutableMap.of(key, txResult), ImmutableSet.of());
    verify(storage, never()).scan(any());
  }

  @Test
  public void getScanner_SnapshotScannerProducedCleanKey_ShouldExemptTheKey()
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Result result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    TransactionResult txResult = new TransactionResult(result);
    when(snapshot.getResults(scan))
        .thenReturn(Optional.of(Maps.newLinkedHashMap(ImmutableMap.of(key, txResult))));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    try (TransactionCrudOperable.Scanner actualScanner = handler.getScanner(scan, context)) {
      actualScanner.one();
    }

    // Assert
    verify(snapshot).verifyNoOverlap(scan, ImmutableMap.of(key, txResult), ImmutableSet.of(key));
  }

  @Test
  public void
      getScanner_ScannerNotFullyScanned_InOneOperationMode_ValidationNotRequired_ShouldUpdateSnapshotProperly()
          throws ExecutionException, CrudException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    Result result1 = prepareResult(TransactionState.COMMITTED);
    Result result2 = prepareResult(TransactionState.COMMITTED);
    TransactionResult txResult1 = new TransactionResult(result1);
    when(scanner.one())
        .thenReturn(Optional.of(result1))
        .thenReturn(Optional.of(result2))
        .thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, true, true);

    // Act
    TransactionCrudOperable.Scanner actualScanner = handler.getScanner(scan, context);
    Optional<Result> actualResult = actualScanner.one();
    actualScanner.close();

    // Assert
    verify(storage).scan(scanForStorage);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot, never()).putIntoScannerSet(any(), any());
    verify(snapshot, never()).verifyNoOverlap(any(), any(), any());

    assertThat(actualResult)
        .hasValue(
            new FilteredResult(
                txResult1, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @Test
  public void
      getScanner_ScannerNotFullyScanned_InOneOperationMode_ValidationRequired_ShouldUpdateSnapshotProperly()
          throws ExecutionException, CrudException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    Result result1 = prepareResult(TransactionState.COMMITTED);
    Result result2 = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key1 = new Snapshot.Key(scan, result1, TABLE_METADATA);
    TransactionResult txResult1 = new TransactionResult(result1);
    when(scanner.one())
        .thenReturn(Optional.of(result1))
        .thenReturn(Optional.of(result2))
        .thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SERIALIZABLE, true, true);

    // Act
    TransactionCrudOperable.Scanner actualScanner = handler.getScanner(scan, context);
    Optional<Result> actualResult = actualScanner.one();
    actualScanner.close();

    // Assert
    verify(storage).scan(scanForStorage);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot)
        .putIntoScannerSet(scan, Maps.newLinkedHashMap(ImmutableMap.of(key1, txResult1)));
    verify(snapshot, never()).verifyNoOverlap(any(), any(), any());

    assertThat(actualResult)
        .hasValue(
            new FilteredResult(
                txResult1, Collections.emptyList(), TRANSACTION_TABLE_METADATA, false));
  }

  @Test
  public void put_PutWithoutConditionGiven_ShouldCallAppropriateMethods() throws CrudException {
    // Arrange
    Put put =
        Put.newBuilder().namespace("ns").table("tbl").partitionKey(Key.ofText("c1", "foo")).build();
    CrudHandler spied = spy(handler);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    spied.put(put, context);

    // Assert
    verify(spied, never()).readUnread(any(), any(), any(), any());
    verify(snapshot, never()).getResult(any());
    verify(mutationConditionsValidator, never())
        .checkIfConditionIsSatisfied(any(Put.class), any(), any());
    verify(snapshot).putIntoWriteSet(new Snapshot.Key(put), put);
  }

  @Test
  public void
      put_PutWithConditionAndImplicitPreReadEnabledGiven_WithResultInReadSet_ShouldCallAppropriateMethods()
          throws CrudException {
    // Arrange
    Put put =
        Put.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("c1", "foo"))
            .condition(putIfExists())
            .enableImplicitPreRead()
            .build();
    Snapshot.Key key = new Snapshot.Key(put);
    when(snapshot.containsKeyInReadSet(key)).thenReturn(true);
    TransactionResult result = mock(TransactionResult.class);
    when(result.isCommitted()).thenReturn(true);
    when(snapshot.getResult(key)).thenReturn(Optional.of(result));

    CrudHandler spied = spy(handler);

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    spied.put(put, context);

    // Assert
    verify(spied, never()).readUnread(any(), any(), any(), any());
    verify(snapshot).getResult(key);
    verify(mutationConditionsValidator).checkIfConditionIsSatisfied(put, result, ANY_ID_1);
    verify(snapshot).putIntoWriteSet(key, put);
  }

  @Test
  public void
      put_PutWithConditionAndImplicitPreReadEnabledGiven_WithoutResultInReadSet_ShouldCallAppropriateMethods()
          throws CrudException {
    // Arrange
    Put put =
        Put.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("c1", "foo"))
            .condition(putIfExists())
            .enableImplicitPreRead()
            .build();
    Snapshot.Key key = new Snapshot.Key(put);
    when(snapshot.containsKeyInReadSet(key)).thenReturn(false);
    TransactionResult result = mock(TransactionResult.class);
    when(result.isCommitted()).thenReturn(true);
    when(snapshot.getResult(key)).thenReturn(Optional.of(result));

    Get getForKey =
        toGetForStorageFrom(
            Get.newBuilder()
                .namespace(key.getNamespace())
                .table(key.getTable())
                .partitionKey(key.getPartitionKey())
                .build());

    CrudHandler spied = spy(handler);

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    doReturn(Optional.empty()).when(spied).getFromStorage(getForKey, TABLE_METADATA, ANY_ID_1);

    // Act
    spied.put(put, context);

    // Assert
    verify(spied).read(key, getForKey, context, TRANSACTION_TABLE_METADATA);
    verify(snapshot).getResult(key);
    verify(mutationConditionsValidator).checkIfConditionIsSatisfied(put, result, ANY_ID_1);
    verify(snapshot).putIntoWriteSet(key, put);
  }

  @Test
  public void
      put_PutWithConditionAndImplicitPreReadDisabledGiven_WithResultInReadSet_ShouldCallAppropriateMethods()
          throws CrudException {
    // Arrange
    Put put =
        Put.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("c1", "foo"))
            .condition(putIfExists())
            .build();
    Snapshot.Key key = new Snapshot.Key(put);
    when(snapshot.containsKeyInReadSet(key)).thenReturn(true);
    TransactionResult result = mock(TransactionResult.class);
    when(result.isCommitted()).thenReturn(true);
    when(snapshot.getResult(key)).thenReturn(Optional.of(result));

    CrudHandler spied = spy(handler);

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    spied.put(put, context);

    // Assert
    verify(spied, never()).readUnread(any(), any(), any(), any());
    verify(snapshot).getResult(key);
    verify(mutationConditionsValidator).checkIfConditionIsSatisfied(put, result, ANY_ID_1);
    verify(snapshot).putIntoWriteSet(key, put);
  }

  @Test
  public void
      put_PutWithConditionAndImplicitPreReadDisabledGiven_WithoutResultInReadSet_ShouldThrowIllegalArgumentException() {
    // Arrange
    Put put =
        Put.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("c1", "foo"))
            .condition(putIfExists())
            .build();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(() -> handler.put(put, context))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void delete_DeleteWithoutConditionGiven_ShouldCallAppropriateMethods()
      throws CrudException {
    // Arrange
    Delete delete =
        Delete.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("c1", "foo"))
            .build();

    CrudHandler spied = spy(handler);

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    spied.delete(delete, context);

    // Assert
    verify(spied, never()).readUnread(any(), any(), any(), any());
    verify(snapshot, never()).getResult(any());
    verify(mutationConditionsValidator, never())
        .checkIfConditionIsSatisfied(any(Delete.class), any(), any());
    verify(snapshot).putIntoDeleteSet(new Snapshot.Key(delete), delete);
  }

  @Test
  public void delete_DeleteWithConditionGiven_WithResultInReadSet_ShouldCallAppropriateMethods()
      throws CrudException {
    // Arrange
    Delete delete =
        Delete.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("c1", "foo"))
            .condition(deleteIfExists())
            .build();
    Snapshot.Key key = new Snapshot.Key(delete);
    when(snapshot.containsKeyInReadSet(key)).thenReturn(true);
    TransactionResult result = mock(TransactionResult.class);
    when(result.isCommitted()).thenReturn(true);
    when(snapshot.getResult(key)).thenReturn(Optional.of(result));

    CrudHandler spied = spy(handler);

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    spied.delete(delete, context);

    // Assert
    verify(spied, never()).readUnread(any(), any(), any(), any());
    verify(snapshot).getResult(key);
    verify(mutationConditionsValidator).checkIfConditionIsSatisfied(delete, result, ANY_ID_1);
    verify(snapshot).putIntoDeleteSet(key, delete);
  }

  @Test
  public void delete_DeleteWithConditionGiven_WithoutResultInReadSet_ShouldCallAppropriateMethods()
      throws CrudException {
    // Arrange
    Delete delete =
        Delete.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofText("c1", "foo"))
            .condition(deleteIfExists())
            .build();
    Snapshot.Key key = new Snapshot.Key(delete);
    when(snapshot.containsKeyInReadSet(key)).thenReturn(false);
    when(snapshot.getResult(key)).thenReturn(Optional.empty());

    Get getForKey =
        toGetForStorageFrom(
            Get.newBuilder()
                .namespace(key.getNamespace())
                .table(key.getTable())
                .partitionKey(key.getPartitionKey())
                .build());

    CrudHandler spied = spy(handler);

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    doReturn(Optional.empty()).when(spied).getFromStorage(getForKey, TABLE_METADATA, ANY_ID_1);

    // Act
    spied.delete(delete, context);

    // Assert
    verify(spied).read(key, getForKey, context, TRANSACTION_TABLE_METADATA);
    verify(snapshot).getResult(key);
    verify(mutationConditionsValidator).checkIfConditionIsSatisfied(delete, null, ANY_ID_1);
    verify(snapshot).putIntoDeleteSet(key, delete);
  }

  @Test
  public void readUnread_GetContainedInGetSet_ShouldCallAppropriateMethods()
      throws CrudException, ExecutionException {
    // Arrange
    Snapshot.Key key = mock(Snapshot.Key.class);
    when(key.getNamespace()).thenReturn(ANY_NAMESPACE_NAME);
    when(key.getTable()).thenReturn(ANY_TABLE_NAME);
    when(key.getPartitionKey()).thenReturn(Key.ofText(ANY_NAME_1, ANY_TEXT_1));
    Get getForKey =
        Get.newBuilder()
            .namespace(key.getNamespace())
            .table(key.getTable())
            .partitionKey(key.getPartitionKey())
            .build();
    Get getForStorage = toGetForStorageFrom(getForKey);
    when(snapshot.containsKeyInGetSet(getForKey)).thenReturn(true);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readUnread(key, getForKey, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage, never()).get(getForStorage);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot, never()).putIntoGetSet(any(), any());
  }

  @Test
  public void
      readUnread_GetNotContainedInGetSet_EmptyResultReturnedByStorage_ShouldCallAppropriateMethods()
          throws CrudException, ExecutionException {
    // Arrange
    Snapshot.Key key = mock(Snapshot.Key.class);
    when(key.getNamespace()).thenReturn(ANY_NAMESPACE_NAME);
    when(key.getTable()).thenReturn(ANY_TABLE_NAME);
    when(key.getPartitionKey()).thenReturn(Key.ofText(ANY_NAME_1, ANY_TEXT_1));
    Get getForKey =
        Get.newBuilder()
            .namespace(key.getNamespace())
            .table(key.getTable())
            .partitionKey(key.getPartitionKey())
            .build();
    Get getForStorage = toGetForStorageFrom(getForKey);
    when(snapshot.containsKeyInGetSet(getForKey)).thenReturn(false);
    when(storage.get(getForStorage)).thenReturn(Optional.empty());
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readUnread(key, getForKey, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage).get(getForStorage);
    verify(snapshot).putIntoReadSet(key, Optional.empty());
    verify(snapshot).putIntoGetSet(getForKey, Optional.empty());
  }

  @Test
  public void
      readUnread_GetWithConjunctionsNotContainedInGetSet_EmptyResultReturnedByStorage_ShouldCallAppropriateMethods()
          throws CrudException, ExecutionException {
    // Arrange
    Snapshot.Key key = mock(Snapshot.Key.class);
    when(key.getNamespace()).thenReturn(ANY_NAMESPACE_NAME);
    when(key.getTable()).thenReturn(ANY_TABLE_NAME);
    when(key.getPartitionKey()).thenReturn(Key.ofText(ANY_NAME_1, ANY_TEXT_1));
    Get getForKey =
        Get.newBuilder()
            .namespace(key.getNamespace())
            .table(key.getTable())
            .partitionKey(key.getPartitionKey())
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .build();
    Get getForStorage =
        Get.newBuilder(toGetForStorageFrom(getForKey))
            .clearConditions()
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .or(column(Attribute.BEFORE_PREFIX + ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .build();
    when(snapshot.containsKeyInGetSet(getForKey)).thenReturn(false);
    when(storage.get(getForStorage)).thenReturn(Optional.empty());
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readUnread(key, getForKey, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage).get(getForStorage);
    verify(snapshot, never()).putIntoReadSet(key, Optional.empty());
    verify(snapshot).putIntoGetSet(getForKey, Optional.empty());
  }

  @Test
  public void
      readUnread_GetNotContainedInGetSet_CommittedRecordReturnedByStorage_ShouldCallAppropriateMethods()
          throws CrudException, ExecutionException {
    // Arrange
    Snapshot.Key key = mock(Snapshot.Key.class);
    when(key.getNamespace()).thenReturn(ANY_NAMESPACE_NAME);
    when(key.getTable()).thenReturn(ANY_TABLE_NAME);
    when(key.getPartitionKey()).thenReturn(Key.ofText(ANY_NAME_1, ANY_TEXT_1));
    Get getForKey =
        Get.newBuilder()
            .namespace(key.getNamespace())
            .table(key.getTable())
            .partitionKey(key.getPartitionKey())
            .build();
    Get getForStorage = toGetForStorageFrom(getForKey);
    when(snapshot.containsKeyInGetSet(getForKey)).thenReturn(false);
    when(result.getInt(Attribute.STATE)).thenReturn(TransactionState.COMMITTED.get());
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readUnread(key, getForKey, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage).get(getForStorage);
    verify(snapshot).putIntoReadSet(key, Optional.of(new TransactionResult(result)));
    verify(snapshot).putIntoGetSet(getForKey, Optional.of(new TransactionResult(result)));
  }

  @Test
  public void
      readUnread_GetNotContainedInGetSet_UncommittedRecordReturnedByStorage_ShouldCallRecoveryExecutorWithReturnLatestResultAndRecover()
          throws ExecutionException, CrudException {
    // Arrange
    Snapshot.Key key = mock(Snapshot.Key.class);
    when(key.getNamespace()).thenReturn(ANY_NAMESPACE_NAME);
    when(key.getTable()).thenReturn(ANY_TABLE_NAME);
    when(key.getPartitionKey()).thenReturn(Key.ofText(ANY_NAME_1, ANY_TEXT_1));
    Get getForKey =
        Get.newBuilder()
            .namespace(key.getNamespace())
            .table(key.getTable())
            .partitionKey(key.getPartitionKey())
            .build();
    Get getForStorage = toGetForStorageFrom(getForKey);
    when(snapshot.containsKeyInGetSet(getForKey)).thenReturn(false);
    when(result.getInt(Attribute.STATE)).thenReturn(TransactionState.PREPARED.get());
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));

    TransactionResult recoveredResult = mock(TransactionResult.class);
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            getForKey,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readUnread(key, getForKey, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage).get(getForStorage);
    verify(recoveryExecutor)
        .execute(
            key,
            getForKey,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER);
    verify(snapshot).putIntoReadSet(key, Optional.of(recoveredResult));
    verify(snapshot).putIntoGetSet(getForKey, Optional.of(recoveredResult));
  }

  @Test
  public void
      readUnread_GetNotContainedInGetSet_UncommittedRecordReturnedByStorage_RecoveredRecordIsEmpty_ShouldCallRecoveryExecutorWithReturnLatestResultAndRecover()
          throws ExecutionException, CrudException {
    // Arrange
    Snapshot.Key key = mock(Snapshot.Key.class);
    when(key.getNamespace()).thenReturn(ANY_NAMESPACE_NAME);
    when(key.getTable()).thenReturn(ANY_TABLE_NAME);
    when(key.getPartitionKey()).thenReturn(Key.ofText(ANY_NAME_1, ANY_TEXT_1));
    Get getForKey =
        Get.newBuilder()
            .namespace(key.getNamespace())
            .table(key.getTable())
            .partitionKey(key.getPartitionKey())
            .consistency(Consistency.LINEARIZABLE)
            .build();
    Get getForStorage = toGetForStorageFrom(getForKey);
    when(snapshot.containsKeyInGetSet(getForKey)).thenReturn(false);
    when(result.getInt(Attribute.STATE)).thenReturn(TransactionState.PREPARED.get());
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));

    Optional<TransactionResult> recoveredRecord = Optional.empty();
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            getForKey,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(new RecoveryExecutor.Result(key, recoveredRecord, recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readUnread(key, getForKey, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage).get(getForStorage);
    verify(recoveryExecutor)
        .execute(
            key,
            getForKey,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER);
    verify(snapshot).putIntoReadSet(key, recoveredRecord);
    verify(snapshot).putIntoGetSet(getForKey, recoveredRecord);
  }

  @Test
  public void
      readUnread_GetWithConjunctionGiven_GetNotContainedInGetSet_UncommittedRecordReturnedByStorage_RecoveredRecordMatchesConjunction_ShouldCallRecoveryExecutorWithReturnLatestResultAndRecover()
          throws ExecutionException, CrudException {
    // Arrange
    Snapshot.Key key = mock(Snapshot.Key.class);
    when(key.getNamespace()).thenReturn(ANY_NAMESPACE_NAME);
    when(key.getTable()).thenReturn(ANY_TABLE_NAME);
    when(key.getPartitionKey()).thenReturn(Key.ofText(ANY_NAME_1, ANY_TEXT_1));
    Get getWithConjunction =
        Get.newBuilder()
            .namespace(key.getNamespace())
            .table(key.getTable())
            .partitionKey(key.getPartitionKey())
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .build();
    Get getForStorage =
        Get.newBuilder(getWithConjunction)
            .clearConditions()
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .or(column(Attribute.BEFORE_PREFIX + ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .consistency(Consistency.LINEARIZABLE)
            .build();
    when(snapshot.containsKeyInGetSet(getWithConjunction)).thenReturn(false);
    when(result.getInt(Attribute.STATE)).thenReturn(TransactionState.PREPARED.get());
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));

    TransactionResult recoveredResult = mock(TransactionResult.class);

    when(recoveredResult.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_4));
    when(recoveredResult.contains(ANY_NAME_4)).thenReturn(true);
    when(recoveredResult.getAsObject(ANY_NAME_4)).thenReturn(ANY_INT_1);
    when(recoveredResult.getColumns())
        .thenReturn(ImmutableMap.of(ANY_NAME_4, IntColumn.of(ANY_NAME_4, ANY_INT_1)));

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            getWithConjunction,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readUnread(key, getWithConjunction, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage).get(getForStorage);
    verify(recoveryExecutor)
        .execute(
            key,
            getWithConjunction,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER);
    verify(snapshot).putIntoReadSet(key, Optional.of(recoveredResult));
    verify(snapshot).putIntoGetSet(getWithConjunction, Optional.of(recoveredResult));
  }

  @Test
  public void
      readUnread_GetWithConjunctionGiven_GetNotContainedInGetSet_UncommittedRecordReturnedByStorage_RecoveredRecordDoesNotMatchConjunction_ShouldCallRecoveryExecutorWithReturnLatestResultAndRecover()
          throws ExecutionException, CrudException {
    // Arrange
    Snapshot.Key key = mock(Snapshot.Key.class);
    when(key.getNamespace()).thenReturn(ANY_NAMESPACE_NAME);
    when(key.getTable()).thenReturn(ANY_TABLE_NAME);
    when(key.getPartitionKey()).thenReturn(Key.ofText(ANY_NAME_1, ANY_TEXT_1));
    Get getWithConjunction =
        Get.newBuilder()
            .namespace(key.getNamespace())
            .table(key.getTable())
            .partitionKey(key.getPartitionKey())
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .build();
    Get getForStorage =
        Get.newBuilder(toGetForStorageFrom(getWithConjunction))
            .clearConditions()
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .or(column(Attribute.BEFORE_PREFIX + ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .build();
    when(snapshot.containsKeyInGetSet(getWithConjunction)).thenReturn(false);
    when(result.getInt(Attribute.STATE)).thenReturn(TransactionState.PREPARED.get());
    when(storage.get(getForStorage)).thenReturn(Optional.of(result));

    TransactionResult recoveredResult = mock(TransactionResult.class);

    when(recoveredResult.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_4));
    when(recoveredResult.contains(ANY_NAME_4)).thenReturn(true);
    when(recoveredResult.getAsObject(ANY_NAME_4)).thenReturn(ANY_INT_2);
    when(recoveredResult.getColumns())
        .thenReturn(ImmutableMap.of(ANY_NAME_4, IntColumn.of(ANY_NAME_4, ANY_INT_2)));

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            getWithConjunction,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readUnread(key, getWithConjunction, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage).get(getForStorage);
    verify(recoveryExecutor)
        .execute(
            key,
            getWithConjunction,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot).putIntoGetSet(getWithConjunction, Optional.empty());
  }

  @Test
  public void
      readUnread_NullKeyAndGetWithIndexNotContainedInGetSet_EmptyResultReturnedByStorage_ShouldCallAppropriateMethods()
          throws CrudException, ExecutionException {
    // Arrange
    Get getWithIndex =
        Get.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .indexKey(Key.ofText(ANY_NAME_3, ANY_TEXT_1))
            .build();
    when(snapshot.containsKeyInGetSet(getWithIndex)).thenReturn(false);
    // The index Get is read via a Scan with index; the default scanner is empty.
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readUnread(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage).scan(toIndexScanForStorageFrom(getWithIndex));
    verify(storage, never()).get(any(Get.class));
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot).putIntoGetSet(getWithIndex, Optional.empty());
  }

  @Test
  public void
      readUnread_NullKeyAndGetWithIndexNotContainedInGetSet_CommittedRecordReturnedByStorage_ShouldCallAppropriateMethods()
          throws CrudException, ExecutionException {
    // Arrange
    when(result.getInt(Attribute.STATE)).thenReturn(TransactionState.COMMITTED.get());
    when(result.getColumns())
        .thenReturn(
            ImmutableMap.of(
                ANY_NAME_1, TextColumn.of(ANY_NAME_1, ANY_TEXT_1),
                ANY_NAME_2, TextColumn.of(ANY_NAME_2, ANY_TEXT_2)));
    Get getWithIndex =
        Get.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .indexKey(Key.ofText(ANY_NAME_3, ANY_TEXT_1))
            .build();
    when(snapshot.containsKeyInGetSet(getWithIndex)).thenReturn(false);
    when(storage.scan(toIndexScanForStorageFrom(getWithIndex))).thenReturn(scannerOf(result));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readUnread(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage).scan(toIndexScanForStorageFrom(getWithIndex));
    verify(snapshot)
        .putIntoReadSet(
            new Snapshot.Key(getWithIndex, result, TABLE_METADATA),
            Optional.of(new TransactionResult(result)));
    verify(snapshot).putIntoGetSet(getWithIndex, Optional.of(new TransactionResult(result)));
  }

  @Test
  public void
      readUnread_NullKeyAndGetWithIndexNotContainedInGetSet_UncommittedRecordReturnedByStorage_ShouldCallRecoveryExecutorWithReturnLatestResultAndRecover()
          throws ExecutionException, CrudException {
    // Arrange
    when(result.getInt(Attribute.STATE)).thenReturn(TransactionState.PREPARED.get());
    when(result.getColumns())
        .thenReturn(
            ImmutableMap.of(
                ANY_NAME_1, TextColumn.of(ANY_NAME_1, ANY_TEXT_1),
                ANY_NAME_2, TextColumn.of(ANY_NAME_2, ANY_TEXT_2)));
    Get getWithIndex =
        Get.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .indexKey(Key.ofText(ANY_NAME_3, ANY_TEXT_1))
            .build();
    when(snapshot.containsKeyInGetSet(getWithIndex)).thenReturn(false);
    when(storage.scan(toIndexScanForStorageFrom(getWithIndex))).thenReturn(scannerOf(result));

    Snapshot.Key key = new Snapshot.Key(getWithIndex, result, TABLE_METADATA);

    TransactionResult recoveredResult = mock(TransactionResult.class);
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            getWithIndex,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readUnread(key, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage).scan(toIndexScanForStorageFrom(getWithIndex));
    verify(recoveryExecutor)
        .execute(
            key,
            getWithIndex,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER);
    verify(snapshot).putIntoReadSet(key, Optional.of(recoveredResult));
    verify(snapshot).putIntoGetSet(getWithIndex, Optional.of(recoveredResult));
  }

  @Test
  void read_GetWithIndexAndUncommittedRecordInReadCommitted_ShouldRecoverWithReturnCommittedResult()
      throws Exception {
    // Arrange: an index Get in READ_COMMITTED read-write mode resolves each scanned row through the
    // same recovery routine as SNAPSHOT/SERIALIZABLE, but selects
    // RETURN_COMMITTED_RESULT_AND_RECOVER (returns the committed before-image while still
    // recovering) instead of RETURN_LATEST_RESULT_AND_RECOVER. This pins the isolation-driven
    // recovery-type branch on the new resolveIndexGet path.
    when(result.getInt(Attribute.STATE)).thenReturn(TransactionState.PREPARED.get());
    when(result.getColumns())
        .thenReturn(
            ImmutableMap.of(
                ANY_NAME_1, TextColumn.of(ANY_NAME_1, ANY_TEXT_1),
                ANY_NAME_2, TextColumn.of(ANY_NAME_2, ANY_TEXT_2)));
    Get getWithIndex =
        Get.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .indexKey(Key.ofText(ANY_NAME_3, ANY_TEXT_1))
            .build();
    when(storage.scan(toIndexScanForStorageFrom(getWithIndex))).thenReturn(scannerOf(result));

    Snapshot.Key key = new Snapshot.Key(getWithIndex, result, TABLE_METADATA);

    TransactionResult recoveredResult = prepareResultWithIndexColumnValue(ANY_TEXT_1);
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);

    when(recoveryExecutor.execute(
            key,
            getWithIndex,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_COMMITTED_RESULT_AND_RECOVER))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, false));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.READ_COMMITTED, false, false);

    // Act
    Optional<TransactionResult> actual =
        handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(actual).hasValue(recoveredResult);
    verify(storage).scan(toIndexScanForStorageFrom(getWithIndex));
    verify(recoveryExecutor)
        .execute(
            key,
            getWithIndex,
            new TransactionResult(result),
            ANY_ID_1,
            RecoveryExecutor.RecoveryType.RETURN_COMMITTED_RESULT_AND_RECOVER);
    verify(snapshot).putIntoReadSet(key, Optional.of(recoveredResult));
    // READ_COMMITTED requires neither validation nor snapshot reads, so the get set is not used.
    verify(snapshot, never()).putIntoGetSet(any(), any());
  }

  @Test
  public void readIfImplicitPreReadEnabled_ShouldCallAppropriateMethods()
      throws CrudException, ExecutionException, ValidationConflictException {
    // Arrange
    Key partitionKey1 = Key.ofText(ANY_NAME_1, ANY_TEXT_1);
    Key partitionKey2 = Key.ofText(ANY_NAME_1, ANY_TEXT_2);
    Key partitionKey3 = Key.ofText(ANY_NAME_1, ANY_TEXT_3);
    Key partitionKey4 = Key.ofText(ANY_NAME_1, ANY_TEXT_4);
    Key partitionKey5 = Key.ofText(ANY_NAME_1, ANY_TEXT_5);

    Put put1 = mock(Put.class);
    when(put1.forNamespace()).thenReturn(Optional.of(ANY_NAMESPACE_NAME));
    when(put1.forTable()).thenReturn(Optional.of(ANY_TABLE_NAME));
    when(put1.getPartitionKey()).thenReturn(partitionKey1);
    when(put1.getAttribute(ConsensusCommitOperationAttributes.IMPLICIT_PRE_READ_ENABLED))
        .thenReturn(Optional.of("true"));

    Put put2 = mock(Put.class);
    when(put2.forNamespace()).thenReturn(Optional.of(ANY_NAMESPACE_NAME));
    when(put2.forTable()).thenReturn(Optional.of(ANY_TABLE_NAME));
    when(put2.getPartitionKey()).thenReturn(partitionKey2);
    when(put2.getAttribute(ConsensusCommitOperationAttributes.IMPLICIT_PRE_READ_ENABLED))
        .thenReturn(Optional.of("true"));

    Put put3 = mock(Put.class);
    when(put3.forNamespace()).thenReturn(Optional.of(ANY_NAMESPACE_NAME));
    when(put3.forTable()).thenReturn(Optional.of(ANY_TABLE_NAME));
    when(put3.getPartitionKey()).thenReturn(partitionKey3);

    Map<Snapshot.Key, Put> writeSet =
        ImmutableMap.of(
            new Snapshot.Key(put1), put1,
            new Snapshot.Key(put2), put2,
            new Snapshot.Key(put3), put3);
    when(snapshot.getWriteSet()).thenReturn(writeSet.entrySet());

    Delete delete1 = mock(Delete.class);
    when(delete1.forNamespace()).thenReturn(Optional.of(ANY_NAMESPACE_NAME));
    when(delete1.forTable()).thenReturn(Optional.of(ANY_TABLE_NAME));
    when(delete1.getPartitionKey()).thenReturn(partitionKey4);

    Delete delete2 = mock(Delete.class);
    when(delete2.forNamespace()).thenReturn(Optional.of(ANY_NAMESPACE_NAME));
    when(delete2.forTable()).thenReturn(Optional.of(ANY_TABLE_NAME));
    when(delete2.getPartitionKey()).thenReturn(partitionKey5);

    Map<Snapshot.Key, Delete> deleteSet =
        ImmutableMap.of(
            new Snapshot.Key(delete1), delete1,
            new Snapshot.Key(delete2), delete2);
    when(snapshot.getDeleteSet()).thenReturn(deleteSet.entrySet());

    Get get1 =
        toGetForStorageFrom(
            Get.newBuilder()
                .namespace(ANY_NAMESPACE_NAME)
                .table(ANY_TABLE_NAME)
                .partitionKey(partitionKey1)
                .build());

    Get get2 =
        toGetForStorageFrom(
            Get.newBuilder()
                .namespace(ANY_NAMESPACE_NAME)
                .table(ANY_TABLE_NAME)
                .partitionKey(partitionKey2)
                .build());

    Get get3 =
        toGetForStorageFrom(
            Get.newBuilder()
                .namespace(ANY_NAMESPACE_NAME)
                .table(ANY_TABLE_NAME)
                .partitionKey(partitionKey4)
                .build());

    Get get4 =
        toGetForStorageFrom(
            Get.newBuilder()
                .namespace(ANY_NAMESPACE_NAME)
                .table(ANY_TABLE_NAME)
                .partitionKey(partitionKey5)
                .build());

    Result result1 = mock(Result.class);
    when(result1.getInt(Attribute.STATE)).thenReturn(TransactionState.COMMITTED.get());
    when(result1.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_1));
    when(result1.contains(ANY_NAME_1)).thenReturn(true);
    when(result1.getAsObject(ANY_NAME_1)).thenReturn(ANY_TEXT_1);

    Result result2 = mock(Result.class);
    when(result2.getInt(Attribute.STATE)).thenReturn(TransactionState.COMMITTED.get());
    when(result2.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_1));
    when(result2.contains(ANY_NAME_1)).thenReturn(true);
    when(result2.getAsObject(ANY_NAME_1)).thenReturn(ANY_TEXT_2);

    Result result3 = mock(Result.class);
    when(result3.getInt(Attribute.STATE)).thenReturn(TransactionState.COMMITTED.get());
    when(result3.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_1));
    when(result3.contains(ANY_NAME_1)).thenReturn(true);
    when(result3.getAsObject(ANY_NAME_1)).thenReturn(ANY_TEXT_3);

    Result result4 = mock(Result.class);
    when(result4.getInt(Attribute.STATE)).thenReturn(TransactionState.COMMITTED.get());
    when(result4.getContainedColumnNames()).thenReturn(Collections.singleton(ANY_NAME_1));
    when(result4.contains(ANY_NAME_1)).thenReturn(true);
    when(result4.getAsObject(ANY_NAME_1)).thenReturn(ANY_TEXT_4);

    when(storage.get(get1)).thenReturn(Optional.of(result1));
    when(storage.get(get2)).thenReturn(Optional.of(result2));
    when(storage.get(get3)).thenReturn(Optional.of(result3));
    when(storage.get(get4)).thenReturn(Optional.of(result4));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    handler.readIfImplicitPreReadEnabled(context);

    // Assert
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<ParallelExecutor.ParallelExecutorTask>> tasksCaptor =
        ArgumentCaptor.forClass(List.class);
    ArgumentCaptor<String> transactionIdCaptor = ArgumentCaptor.forClass(String.class);
    verify(parallelExecutor)
        .executeImplicitPreRead(tasksCaptor.capture(), transactionIdCaptor.capture());

    List<ParallelExecutor.ParallelExecutorTask> tasks = tasksCaptor.getValue();
    assertThat(tasks.size()).isEqualTo(4);

    for (ParallelExecutor.ParallelExecutorTask task : tasks) {
      task.run();
    }

    verify(storage).get(get1);
    verify(storage).get(get2);
    verify(storage).get(get3);
    verify(storage).get(get4);

    verify(snapshot)
        .putIntoReadSet(new Snapshot.Key(get1), Optional.of(new TransactionResult(result1)));
    verify(snapshot)
        .putIntoReadSet(new Snapshot.Key(get2), Optional.of(new TransactionResult(result2)));
    verify(snapshot)
        .putIntoReadSet(new Snapshot.Key(get3), Optional.of(new TransactionResult(result3)));
    verify(snapshot)
        .putIntoReadSet(new Snapshot.Key(get4), Optional.of(new TransactionResult(result4)));

    verify(snapshot).putIntoGetSet(get1, Optional.of(new TransactionResult(result1)));
    verify(snapshot).putIntoGetSet(get2, Optional.of(new TransactionResult(result2)));
    verify(snapshot).putIntoGetSet(get3, Optional.of(new TransactionResult(result3)));
    verify(snapshot).putIntoGetSet(get4, Optional.of(new TransactionResult(result4)));

    assertThat(transactionIdCaptor.getValue()).isEqualTo(ANY_ID_1);
  }

  @Test
  public void requiresBeforeIndexCheck_GetWithSecondaryIndex_ShouldReturnTrue() {
    // Arrange
    Get get = prepareGetWithIndex();

    // Act Assert
    assertThat(handler.requiresBeforeIndexCheck(get, TRANSACTION_TABLE_METADATA)).isTrue();
  }

  @Test
  public void requiresBeforeIndexCheck_GetWithPrimaryKey_ShouldReturnFalse() {
    // Arrange
    Get get = prepareGet();

    // Act Assert
    assertThat(handler.requiresBeforeIndexCheck(get, TRANSACTION_TABLE_METADATA)).isFalse();
  }

  @Test
  public void requiresBeforeIndexCheck_ScanWithPartitionKey_ShouldReturnFalse() {
    // Arrange
    Scan scan = prepareScan();

    // Act Assert
    assertThat(handler.requiresBeforeIndexCheck(scan, TRANSACTION_TABLE_METADATA)).isFalse();
  }

  @Test
  public void requiresBeforeIndexCheck_ScanWithSecondaryIndex_ShouldReturnTrue() {
    // Arrange
    Scan scan = prepareScanWithIndex();

    // Act Assert
    assertThat(handler.requiresBeforeIndexCheck(scan, TRANSACTION_TABLE_METADATA)).isTrue();
  }

  @Test
  public void requiresBeforeIndexCheck_ScanAllWithIndexedColumnCondition_ShouldReturnTrue() {
    // Arrange
    Scan scan =
        Scan.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .all()
            .where(column(ANY_NAME_3).isEqualToText(ANY_TEXT_3))
            .build();

    // Act Assert
    assertThat(handler.requiresBeforeIndexCheck(scan, TRANSACTION_TABLE_METADATA)).isTrue();
  }

  @Test
  public void requiresBeforeIndexCheck_ScanAllWithNonIndexedColumnCondition_ShouldReturnFalse() {
    // Arrange
    Scan scan =
        Scan.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .all()
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_1))
            .build();

    // Act Assert
    assertThat(handler.requiresBeforeIndexCheck(scan, TRANSACTION_TABLE_METADATA)).isFalse();
  }

  @Test
  public void
      requiresBeforeIndexCheck_IndexEventuallyConsistentReadEnabled_ShouldAlwaysReturnFalse() {
    // Arrange
    CrudHandler handlerWithEventuallyConsistentRead =
        new CrudHandler(
            storage,
            recoveryExecutor,
            tableMetadataManager,
            false,
            true,
            SCAN_FETCH_SIZE,
            mutationConditionsValidator,
            parallelExecutor);
    Get getWithIndex = prepareGetWithIndex();
    Scan scanWithIndex = prepareScanWithIndex();
    Scan scanAll =
        ScanAll.newBuilder()
            .namespace(ANY_NAMESPACE_NAME)
            .table(ANY_TABLE_NAME)
            .all()
            .where(column(ANY_NAME_3).isEqualToInt(ANY_INT_1))
            .build();

    // Act Assert
    assertThat(
            handlerWithEventuallyConsistentRead.requiresBeforeIndexCheck(
                getWithIndex, TRANSACTION_TABLE_METADATA))
        .isFalse();
    assertThat(
            handlerWithEventuallyConsistentRead.requiresBeforeIndexCheck(
                scanWithIndex, TRANSACTION_TABLE_METADATA))
        .isFalse();
    assertThat(
            handlerWithEventuallyConsistentRead.requiresBeforeIndexCheck(
                scanAll, TRANSACTION_TABLE_METADATA))
        .isFalse();
  }

  @Test
  public void
      checkAndRecoverBeforeIndexRecords_RolledBackRecordFound_ShouldRecoverSynchronouslyAndReturnTrue()
          throws Exception {
    // Arrange
    Scan scanWithIndex = prepareScanWithIndex();
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner beforeIndexScanner = scannerOf(preparedResult);
    when(storage.scan(probeOf(expectedBeforeIndexScan))).thenReturn(beforeIndexScanner);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RecoveryExecutor.Result recoveryResult =
        new RecoveryExecutor.Result(
            new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
            Optional.of(preparedResult),
            recoveryFuture,
            true);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(recoveryResult);

    // Act
    boolean result =
        handler.checkAndRecoverBeforeIndexRecords(
            scanWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(result).isTrue();
    verify(storage).scan(probeOf(expectedBeforeIndexScan));
    verify(recoveryExecutor)
        .execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER));
    verify(recoveryFuture).get();
    assertThat(context.recoveryResults).isEmpty();
  }

  @Test
  public void
      checkAndRecoverBeforeIndexRecords_RolledForwardRecordFound_ShouldTrackAsyncAndReturnFalse()
          throws Exception {
    // Arrange
    Scan scanWithIndex = prepareScanWithIndex();
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner beforeIndexScanner = scannerOf(preparedResult);
    when(storage.scan(probeOf(expectedBeforeIndexScan))).thenReturn(beforeIndexScanner);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RecoveryExecutor.Result recoveryResult =
        new RecoveryExecutor.Result(
            new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
            Optional.of(preparedResult),
            recoveryFuture,
            false);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(recoveryResult);

    // Act
    boolean result =
        handler.checkAndRecoverBeforeIndexRecords(
            scanWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(result).isFalse();
    verify(storage).scan(probeOf(expectedBeforeIndexScan));
    verify(recoveryExecutor)
        .execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER));
    verify(recoveryFuture, never()).get();
    assertThat(context.recoveryResults).hasSize(1);
    assertThat(context.recoveryResults.get(0)).isSameAs(recoveryResult);
  }

  @Test
  public void
      checkAndRecoverBeforeIndexRecords_RuntimeExceptionWithExecutionExceptionCauseThrown_ShouldThrowCrudException()
          throws Exception {
    // Arrange: the first read returns as many records as its limit, so the before-index scan is
    // read again without the limit, and iterating that storage scanner fails
    Scan scanWithIndex = prepareScanWithIndex();
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    ExecutionException executionException = mock(ExecutionException.class);
    RuntimeException runtimeException = new RuntimeException(executionException);
    @SuppressWarnings("unchecked")
    Iterator<Result> iterator = mock(Iterator.class);
    when(iterator.hasNext()).thenThrow(runtimeException);
    Scanner beforeIndexScanner = mock(Scanner.class);
    when(beforeIndexScanner.iterator()).thenReturn(iterator);
    when(storage.scan(probeOf(expectedBeforeIndexScan))).thenReturn(scannerOfFullProbe());
    when(storage.scan(expectedBeforeIndexScan)).thenReturn(beforeIndexScanner);

    // Act Assert
    assertThatThrownBy(
            () ->
                handler.checkAndRecoverBeforeIndexRecords(
                    scanWithIndex, context, TRANSACTION_TABLE_METADATA))
        .isInstanceOf(CrudException.class)
        .hasCause(executionException);
  }

  @Test
  public void
      checkAndRecoverBeforeIndexRecords_RuntimeExceptionWithoutExecutionExceptionCauseThrown_ShouldThrowRuntimeException()
          throws Exception {
    // Arrange: the first read returns as many records as its limit, so the before-index scan is
    // read again without the limit, and iterating that storage scanner fails
    Scan scanWithIndex = prepareScanWithIndex();
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    RuntimeException runtimeException = mock(RuntimeException.class);
    @SuppressWarnings("unchecked")
    Iterator<Result> iterator = mock(Iterator.class);
    when(iterator.hasNext()).thenThrow(runtimeException);
    Scanner beforeIndexScanner = mock(Scanner.class);
    when(beforeIndexScanner.iterator()).thenReturn(iterator);
    when(storage.scan(probeOf(expectedBeforeIndexScan))).thenReturn(scannerOfFullProbe());
    when(storage.scan(expectedBeforeIndexScan)).thenReturn(beforeIndexScanner);

    // Act Assert
    assertThatThrownBy(
            () ->
                handler.checkAndRecoverBeforeIndexRecords(
                    scanWithIndex, context, TRANSACTION_TABLE_METADATA))
        .isSameAs(runtimeException);
  }

  @Test
  void checkAndRecoverBeforeIndexRecords_StorageScanFails_ShouldThrowCrudException()
      throws Exception {
    // Arrange
    Scan scanWithIndex = prepareScanWithIndex();
    ExecutionException executionException = new ExecutionException("error");
    when(storage.scan(probeOf(prepareExpectedBeforeIndexScan()))).thenThrow(executionException);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(
            () ->
                handler.checkAndRecoverBeforeIndexRecords(
                    scanWithIndex, context, TRANSACTION_TABLE_METADATA))
        .isInstanceOf(CrudException.class)
        .hasCause(executionException);
  }

  @Test
  public void read_GetWithIndexAndBeforeIndexScanFindsRolledBackRecord_ShouldRetry()
      throws Exception {
    // Arrange
    Get getWithIndex = prepareGetWithIndex();
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // First get returns a committed result
    TransactionResult committedResult = prepareResult(TransactionState.COMMITTED);
    when(storage.scan(mainIndexScan)).thenReturn(scannerOf(committedResult));

    // Before-index scan: first call finds a rolled-back record, second call finds nothing
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner beforeIndexScanner1 = scannerOf(preparedResult);
    Scanner beforeIndexScanner2 = scannerOf();
    when(storage.scan(probeOf(expectedBeforeIndexScan)))
        .thenReturn(beforeIndexScanner1)
        .thenReturn(beforeIndexScanner2);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RecoveryExecutor.Result recoveryExecResult =
        new RecoveryExecutor.Result(
            new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
            Optional.of(preparedResult),
            recoveryFuture,
            true);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(recoveryExecResult);

    // Act
    handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage, times(2)).scan(mainIndexScan);
    verify(storage, times(2)).scan(probeOf(expectedBeforeIndexScan));
    verify(recoveryExecutor)
        .execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER));
    verify(recoveryFuture).get();
  }

  @Test
  public void read_GetWithIndexAndBeforeIndexScanFindsRolledForwardRecord_ShouldNotRetry()
      throws Exception {
    // Arrange
    Get getWithIndex = prepareGetWithIndex();
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Get returns a committed result
    TransactionResult committedResult = prepareResult(TransactionState.COMMITTED);
    when(storage.scan(mainIndexScan)).thenReturn(scannerOf(committedResult));

    // Before-index scan finds a rolled-forward record
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner beforeIndexScanner = scannerOf(preparedResult);
    when(storage.scan(probeOf(expectedBeforeIndexScan))).thenReturn(beforeIndexScanner);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RecoveryExecutor.Result recoveryExecResult =
        new RecoveryExecutor.Result(
            new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
            Optional.of(preparedResult),
            recoveryFuture,
            false);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(recoveryExecResult);

    // Act
    handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    verify(storage, times(1)).scan(mainIndexScan);
    verify(storage, times(1)).scan(probeOf(expectedBeforeIndexScan));
    verify(recoveryFuture, never()).get();
  }

  @Test
  public void read_GetWithIndexAndRetryLimitExceeded_ShouldThrowCrudConflictException()
      throws Exception {
    // Arrange
    Get getWithIndex = prepareGetWithIndex();
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    TransactionResult committedResult = prepareResult(TransactionState.COMMITTED);
    when(storage.scan(mainIndexScan)).thenReturn(scannerOf(committedResult));

    // Before-index scan always finds a rolled-back record
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner beforeIndexScanner1 = scannerOf(preparedResult);
    Scanner beforeIndexScanner2 = scannerOf(preparedResult);
    Scanner beforeIndexScanner3 = scannerOf(preparedResult);
    when(storage.scan(probeOf(expectedBeforeIndexScan)))
        .thenReturn(beforeIndexScanner1)
        .thenReturn(beforeIndexScanner2)
        .thenReturn(beforeIndexScanner3);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RecoveryExecutor.Result recoveryExecResult =
        new RecoveryExecutor.Result(
            new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
            Optional.of(preparedResult),
            recoveryFuture,
            true);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(recoveryExecResult);

    // Act Assert
    assertThatThrownBy(() -> handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA))
        .isInstanceOf(CrudConflictException.class);

    verify(storage, times(3)).scan(mainIndexScan);
    verify(storage, times(3)).scan(probeOf(expectedBeforeIndexScan));
    verify(recoveryExecutor, times(3))
        .execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER));
    verify(recoveryFuture, times(3)).get();
  }

  @Test
  public void
      read_GetWithIndexAndBeforeIndexRollbackCausesDifferentResult_ShouldUseKeyFromSecondResult()
          throws Exception {
    // Arrange
    Get getWithIndex = prepareGetWithIndex();
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // First read returns a committed result with partition key "text1"
    TransactionResult committedResult1 =
        prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.COMMITTED);
    // Second read returns a different committed result with partition key "text4"
    TransactionResult committedResult2 =
        prepareResult(ANY_TEXT_4, ANY_TEXT_5, TransactionState.COMMITTED);
    when(storage.scan(mainIndexScan))
        .thenReturn(scannerOf(committedResult1))
        .thenReturn(scannerOf(committedResult2));

    // Before-index scan: first call finds a rolled-back record, second call finds nothing
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner beforeIndexScanner1 = scannerOf(preparedResult);
    Scanner beforeIndexScanner2 = scannerOf();
    when(storage.scan(probeOf(expectedBeforeIndexScan)))
        .thenReturn(beforeIndexScanner1)
        .thenReturn(beforeIndexScanner2);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RecoveryExecutor.Result recoveryExecResult =
        new RecoveryExecutor.Result(
            new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
            Optional.of(preparedResult),
            recoveryFuture,
            true);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(recoveryExecResult);

    // Act
    handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    // Verify key is created from the second result, not reusing the stale key from the first
    Snapshot.Key expectedKey = new Snapshot.Key(getWithIndex, committedResult2, TABLE_METADATA);
    verify(snapshot).putIntoReadSet(expectedKey, Optional.of(committedResult2));
  }

  @Test
  public void scan_ScanWithIndexAndBeforeIndexScanFindsRolledBackRecord_ShouldRetry()
      throws Exception {
    // Arrange
    Scan scanWithIndex = prepareScanWithIndex();
    Scan scanForStorage =
        Scan.newBuilder(scanWithIndex)
            .clearProjections()
            .consistency(Consistency.LINEARIZABLE)
            .build();
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Scan from storage returns empty results
    Scanner storageScanner1 = mock(Scanner.class);
    when(storageScanner1.iterator()).thenReturn(Collections.emptyIterator());
    Scanner storageScanner2 = mock(Scanner.class);
    when(storageScanner2.iterator()).thenReturn(Collections.emptyIterator());

    // Before-index scan: first call finds a rolled-back record, second finds nothing
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner beforeIndexScanner1 = scannerOf(preparedResult);
    Scanner beforeIndexScanner2 = scannerOf();

    when(storage.scan(scanForStorage)).thenReturn(storageScanner1).thenReturn(storageScanner2);
    when(storage.scan(probeOf(expectedBeforeIndexScan)))
        .thenReturn(beforeIndexScanner1)
        .thenReturn(beforeIndexScanner2);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RecoveryExecutor.Result recoveryExecResult =
        new RecoveryExecutor.Result(
            new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
            Optional.of(preparedResult),
            recoveryFuture,
            true);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(recoveryExecResult);

    // Act
    handler.scan(scanWithIndex, context);

    // Assert
    verify(storage, times(2)).scan(scanForStorage);
    verify(storage, times(2)).scan(probeOf(expectedBeforeIndexScan));
    verify(recoveryExecutor)
        .execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER));
    verify(recoveryFuture).get();
  }

  @Test
  public void scan_RetriedByBeforeIndexCheck_ShouldKeepOnlyReturnedVersionInReadSet()
      throws Exception {
    // Arrange: the scan's first attempt reads R=v1, the before-index check rolls back a PREPARED
    // record so the scan retries, and the retry reads R=v2 (committed meanwhile by another
    // transaction). The read set must hold v2, the version the scan returned: conditional writes
    // check against it and prepare expects it.
    snapshot = new Snapshot(ANY_ID_1, tableMetadataManager, parallelExecutor);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    Scan scanWithIndex = prepareScanWithIndex();
    Scan scanForStorage = toScanForStorageFrom(scanWithIndex);
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionResult v1 = prepareCommittedResult("tx-v1", 1);
    TransactionResult v2 = prepareCommittedResult("tx-v2", 2);
    when(storage.scan(scanForStorage)).thenReturn(scannerOf(v1)).thenReturn(scannerOf(v2));

    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    when(storage.scan(probeOf(expectedBeforeIndexScan)))
        .thenReturn(scannerOf(preparedResult))
        .thenReturn(scannerOf());
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(
            new RecoveryExecutor.Result(
                new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
                Optional.of(preparedResult),
                recoveryFuture,
                true));

    // Act
    List<Result> scanned = handler.scan(scanWithIndex, context);

    // Assert
    verify(storage, times(2)).scan(scanForStorage);
    assertThat(scanned).hasSize(1);
    assertThat(scanned.get(0).getInt(ANY_NAME_4)).isEqualTo(2);
    Snapshot.Key key = new Snapshot.Key(prepareGet());
    assertThat(snapshot.getFromReadSet(key)).isEqualTo(Optional.of(v2));
  }

  // A COMMITTED record at the key of prepareGet() whose ANY_NAME_4 column holds value
  private TransactionResult prepareCommittedResult(String txId, int value) {
    return new TransactionResult(
        new ResultImpl(
            ImmutableMap.<String, Column<?>>builder()
                .put(ANY_NAME_1, TextColumn.of(ANY_NAME_1, ANY_TEXT_1))
                .put(ANY_NAME_2, TextColumn.of(ANY_NAME_2, ANY_TEXT_2))
                .put(ANY_NAME_3, TextColumn.of(ANY_NAME_3, ANY_TEXT_3))
                .put(ANY_NAME_4, IntColumn.of(ANY_NAME_4, value))
                .put(Attribute.ID, TextColumn.of(Attribute.ID, txId))
                .put(
                    Attribute.STATE,
                    IntColumn.of(Attribute.STATE, TransactionState.COMMITTED.get()))
                .put(Attribute.VERSION, IntColumn.of(Attribute.VERSION, value))
                .build(),
            TABLE_METADATA));
  }

  @Test
  public void scan_ScanWithIndexAndBeforeIndexScanFindsRolledForwardRecord_ShouldNotRetry()
      throws Exception {
    // Arrange
    Scan scanWithIndex = prepareScanWithIndex();
    Scan scanForStorage =
        Scan.newBuilder(scanWithIndex)
            .clearProjections()
            .consistency(Consistency.LINEARIZABLE)
            .build();
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Scan from storage returns empty results
    Scanner storageScanner = mock(Scanner.class);
    when(storageScanner.iterator()).thenReturn(Collections.emptyIterator());

    // Before-index scan finds a rolled-forward record
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner beforeIndexScanner = scannerOf(preparedResult);

    when(storage.scan(scanForStorage)).thenReturn(storageScanner);
    when(storage.scan(probeOf(expectedBeforeIndexScan))).thenReturn(beforeIndexScanner);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RecoveryExecutor.Result recoveryExecResult =
        new RecoveryExecutor.Result(
            new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
            Optional.of(preparedResult),
            recoveryFuture,
            false);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(recoveryExecResult);

    // Act
    handler.scan(scanWithIndex, context);

    // Assert
    verify(storage, times(1)).scan(scanForStorage);
    verify(storage, times(1)).scan(probeOf(expectedBeforeIndexScan));
    verify(recoveryFuture, never()).get();
  }

  @Test
  public void scan_ScanWithIndexAndRetryLimitExceeded_ShouldThrowCrudConflictException()
      throws Exception {
    // Arrange
    Scan scanWithIndex = prepareScanWithIndex();
    Scan scanForStorage =
        Scan.newBuilder(scanWithIndex)
            .clearProjections()
            .consistency(Consistency.LINEARIZABLE)
            .build();
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Scan from storage returns empty results (3 times)
    Scanner storageScanner1 = mock(Scanner.class);
    when(storageScanner1.iterator()).thenReturn(Collections.emptyIterator());
    Scanner storageScanner2 = mock(Scanner.class);
    when(storageScanner2.iterator()).thenReturn(Collections.emptyIterator());
    Scanner storageScanner3 = mock(Scanner.class);
    when(storageScanner3.iterator()).thenReturn(Collections.emptyIterator());
    when(storage.scan(scanForStorage))
        .thenReturn(storageScanner1)
        .thenReturn(storageScanner2)
        .thenReturn(storageScanner3);

    // Before-index scan always finds a rolled-back record
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner beforeIndexScanner1 = scannerOf(preparedResult);
    Scanner beforeIndexScanner2 = scannerOf(preparedResult);
    Scanner beforeIndexScanner3 = scannerOf(preparedResult);
    when(storage.scan(probeOf(expectedBeforeIndexScan)))
        .thenReturn(beforeIndexScanner1)
        .thenReturn(beforeIndexScanner2)
        .thenReturn(beforeIndexScanner3);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RecoveryExecutor.Result recoveryExecResult =
        new RecoveryExecutor.Result(
            new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
            Optional.of(preparedResult),
            recoveryFuture,
            true);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(recoveryExecResult);

    // Act Assert
    assertThatThrownBy(() -> handler.scan(scanWithIndex, context))
        .isInstanceOf(CrudConflictException.class);

    verify(storage, times(3)).scan(scanForStorage);
    verify(storage, times(3)).scan(probeOf(expectedBeforeIndexScan));
    verify(recoveryExecutor, times(3))
        .execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER));
    verify(recoveryFuture, times(3)).get();
  }

  @Test
  public void
      getScanner_CloseWithBeforeIndexScanFindsRolledBackRecord_ShouldThrowCrudConflictException()
          throws Exception {
    // Arrange
    Scan scanWithIndex = prepareScanWithIndex();
    Scan scanForStorage =
        Scan.newBuilder(scanWithIndex)
            .clearProjections()
            .consistency(Consistency.LINEARIZABLE)
            .build();
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Storage scan returns empty results
    Scanner storageScanner = mock(Scanner.class);
    when(storageScanner.one()).thenReturn(Optional.empty());

    // Before-index scan finds a rolled-back record
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner beforeIndexScanner = scannerOf(preparedResult);

    when(storage.scan(scanForStorage)).thenReturn(storageScanner);
    when(storage.scan(probeOf(expectedBeforeIndexScan))).thenReturn(beforeIndexScanner);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RecoveryExecutor.Result recoveryExecResult =
        new RecoveryExecutor.Result(
            new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
            Optional.of(preparedResult),
            recoveryFuture,
            true);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(recoveryExecResult);

    // Act Assert
    TransactionCrudOperable.Scanner txScanner = handler.getScanner(scanWithIndex, context);
    assertThat(txScanner.one()).isEmpty(); // drain the scanner
    assertThatThrownBy(txScanner::close).isInstanceOf(CrudConflictException.class);

    verify(storage).scan(scanForStorage);
    verify(storage).scan(probeOf(expectedBeforeIndexScan));
    verify(recoveryExecutor)
        .execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER));
    verify(recoveryFuture).get();
  }

  @Test
  public void getScanner_CloseWithBeforeIndexScanFindsRolledForwardRecord_ShouldCloseNormally()
      throws Exception {
    // Arrange
    Scan scanWithIndex = prepareScanWithIndex();
    Scan scanForStorage =
        Scan.newBuilder(scanWithIndex)
            .clearProjections()
            .consistency(Consistency.LINEARIZABLE)
            .build();
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Storage scan returns empty results
    Scanner storageScanner = mock(Scanner.class);
    when(storageScanner.one()).thenReturn(Optional.empty());

    // Before-index scan finds a rolled-forward record
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner beforeIndexScanner = scannerOf(preparedResult);

    when(storage.scan(scanForStorage)).thenReturn(storageScanner);
    when(storage.scan(probeOf(expectedBeforeIndexScan))).thenReturn(beforeIndexScanner);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RecoveryExecutor.Result recoveryExecResult =
        new RecoveryExecutor.Result(
            new Snapshot.Key(expectedBeforeIndexScan, preparedResult, TABLE_METADATA),
            Optional.of(preparedResult),
            recoveryFuture,
            false);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(recoveryExecResult);

    // Act - should close normally without throwing
    TransactionCrudOperable.Scanner txScanner = handler.getScanner(scanWithIndex, context);
    assertThat(txScanner.one()).isEmpty(); // drain the scanner
    txScanner.close(); // should not throw

    // Assert
    verify(storage).scan(scanForStorage);
    verify(storage).scan(probeOf(expectedBeforeIndexScan));
    verify(recoveryExecutor)
        .execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER));
    verify(recoveryFuture, never()).get();
  }

  @Test
  void getScanner_StorageScannerDiscarded_ShouldCloseWithoutTouchingSnapshot()
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    result = prepareResult(TransactionState.COMMITTED);
    when(scanner.one()).thenReturn(Optional.of(result));
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    ConsensusCommitScanner actualScanner =
        (ConsensusCommitScanner) handler.getScanner(scan, context);
    actualScanner.one();
    clearInvocations(snapshot, storage);

    // Act
    actualScanner.discard();

    // Assert
    verify(scanner).close();
    assertThat(actualScanner.isClosed()).isTrue();
    verifyNoInteractions(snapshot);
    verify(storage, never()).scan(any());
  }

  @Test
  void getScanner_StorageScannerCloseFailsWhileDiscarding_ShouldNotThrowAndMarkClosed()
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    result = prepareResult(TransactionState.COMMITTED);
    when(scanner.one()).thenReturn(Optional.of(result));
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    doThrow(RuntimeException.class).when(scanner).close();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    ConsensusCommitScanner actualScanner =
        (ConsensusCommitScanner) handler.getScanner(scan, context);
    actualScanner.one();

    // Act Assert
    assertThatCode(actualScanner::discard).doesNotThrowAnyException();
    assertThat(actualScanner.isClosed()).isTrue();
  }

  @Test
  void getScanner_StorageScannerRequiringBeforeIndexCheckDiscarded_ShouldNotRunBeforeIndexCheck()
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scanWithIndex = prepareScanWithIndex();
    Scan scanForStorage =
        Scan.newBuilder(scanWithIndex)
            .clearProjections()
            .consistency(Consistency.LINEARIZABLE)
            .build();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    Scanner storageScanner = mock(Scanner.class);
    when(storageScanner.one()).thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(storageScanner);

    // The before-index scan would find a prepared record if it ran
    Scanner beforeIndexScanner = scannerOf(prepareResult(TransactionState.PREPARED));
    when(storage.scan(probeOf(prepareExpectedBeforeIndexScan()))).thenReturn(beforeIndexScanner);

    ConsensusCommitScanner actualScanner =
        (ConsensusCommitScanner) handler.getScanner(scanWithIndex, context);
    assertThat(actualScanner.one()).isEmpty();
    clearInvocations(snapshot, storage, recoveryExecutor);

    // Act
    actualScanner.discard();

    // Assert
    verify(storageScanner).close();
    assertThat(actualScanner.isClosed()).isTrue();
    verify(storage, never()).scan(any());
    verifyNoInteractions(recoveryExecutor, snapshot);
  }

  @Test
  void getScanner_SnapshotScannerDiscarded_ShouldCloseWithoutTouchingSnapshot()
      throws CrudException {
    // Arrange
    Scan scan = prepareScan();
    result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    when(snapshot.getResults(scan))
        .thenReturn(
            Optional.of(
                Maps.newLinkedHashMap(ImmutableMap.of(key, new TransactionResult(result)))));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    ConsensusCommitScanner actualScanner =
        (ConsensusCommitScanner) handler.getScanner(scan, context);
    actualScanner.one();
    clearInvocations(snapshot);

    // Act
    actualScanner.discard();

    // Assert
    assertThat(actualScanner.isClosed()).isTrue();
    verifyNoInteractions(snapshot);
  }

  @Test
  void getScanner_StorageScannerDiscardedAfterClose_ShouldDoNothing()
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    when(scanner.one()).thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    ConsensusCommitScanner actualScanner =
        (ConsensusCommitScanner) handler.getScanner(scan, context);
    actualScanner.one();
    actualScanner.close();
    clearInvocations(snapshot, storage, scanner);

    // Act
    actualScanner.discard();

    // Assert
    verifyNoInteractions(snapshot, storage, scanner);
  }

  @Test
  void getScanner_StorageScannerClosedAfterDiscard_ShouldDoNothing()
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    result = prepareResult(TransactionState.COMMITTED);
    when(scanner.one()).thenReturn(Optional.of(result));
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    ConsensusCommitScanner actualScanner =
        (ConsensusCommitScanner) handler.getScanner(scan, context);
    actualScanner.one();
    actualScanner.discard();
    clearInvocations(snapshot, storage, scanner);

    // Act
    actualScanner.close();

    // Assert
    verifyNoInteractions(snapshot, storage, scanner);
  }

  @Test
  void getScanner_SnapshotScannerClosedAfterDiscard_ShouldDoNothing() throws CrudException {
    // Arrange
    Scan scan = prepareScan();
    result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    when(snapshot.getResults(scan))
        .thenReturn(
            Optional.of(
                Maps.newLinkedHashMap(ImmutableMap.of(key, new TransactionResult(result)))));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    ConsensusCommitScanner actualScanner =
        (ConsensusCommitScanner) handler.getScanner(scan, context);
    actualScanner.one();
    actualScanner.discard();
    clearInvocations(snapshot);

    // Act
    actualScanner.close();

    // Assert
    verifyNoInteractions(snapshot);
  }

  @Test
  void getScanner_SnapshotScannerClosedTwice_ShouldTouchSnapshotOnlyOnFirstClose()
      throws CrudException {
    // Arrange
    Scan scan = prepareScan();
    result = prepareResult(TransactionState.COMMITTED);
    Snapshot.Key key = new Snapshot.Key(scan, result, TABLE_METADATA);
    when(snapshot.getResults(scan))
        .thenReturn(
            Optional.of(
                Maps.newLinkedHashMap(ImmutableMap.of(key, new TransactionResult(result)))));
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    ConsensusCommitScanner actualScanner =
        (ConsensusCommitScanner) handler.getScanner(scan, context);
    actualScanner.one();
    clearInvocations(snapshot);
    actualScanner.close();
    // The first close verifies the scan against the snapshot
    assertThat(mockingDetails(snapshot).getInvocations()).isNotEmpty();
    clearInvocations(snapshot);

    // Act
    actualScanner.close();

    // Assert
    verifyNoInteractions(snapshot);
  }

  @Test
  void getScanner_StorageScannerDiscardedAndUnderlyingCloseFails_ShouldNotThrow()
      throws ExecutionException, CrudException, IOException {
    // Arrange
    Scan scan = prepareScan();
    Scan scanForStorage = toScanForStorageFrom(scan);
    when(scanner.one()).thenReturn(Optional.empty());
    doThrow(IOException.class).when(scanner).close();
    when(storage.scan(scanForStorage)).thenReturn(scanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    ConsensusCommitScanner actualScanner =
        (ConsensusCommitScanner) handler.getScanner(scan, context);
    actualScanner.one();

    // Act
    actualScanner.discard();

    // Assert
    verify(scanner).close();
    assertThat(actualScanner.isClosed()).isTrue();
  }

  @Test
  void read_GetWithIndexAndRolledBackRecordWithNonMatchingIndexKey_ShouldFilterOutResult()
      throws Exception {
    // Arrange
    // Query: col_idx = ANY_TEXT_3, but after rollback the record has col_idx = ANY_TEXT_4
    Get getWithIndex = prepareGetWithIndex(); // indexKey = ANY_NAME_3:ANY_TEXT_3
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Storage returns an uncommitted (PREPARED) record
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    when(storage.scan(mainIndexScan)).thenReturn(scannerOf(preparedResult));

    // After rollback, the recovered result has a different index column value
    TransactionResult recoveredResult = prepareResultWithIndexColumnValue(ANY_TEXT_4);
    Snapshot.Key key = new Snapshot.Key(getWithIndex, preparedResult, TABLE_METADATA);
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            eq(key),
            eq(getWithIndex),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, true));

    // Act
    Optional<TransactionResult> result =
        handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(result).isEmpty();
    // The read set should NOT contain this key because the record still exists with a different
    // index value. Caching Optional.empty() would incorrectly mark it as absent.
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot).putIntoGetSet(getWithIndex, Optional.empty());
  }

  @Test
  void read_GetWithIndexAndRolledBackRecordWithMatchingIndexKey_ShouldReturnResult()
      throws Exception {
    // Arrange
    Get getWithIndex = prepareGetWithIndex(); // indexKey = ANY_NAME_3:ANY_TEXT_3
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Storage returns an uncommitted (PREPARED) record
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    when(storage.scan(mainIndexScan)).thenReturn(scannerOf(preparedResult));

    // After rollback, the recovered result still has the matching index column value
    TransactionResult recoveredResult = prepareResultWithIndexColumnValue(ANY_TEXT_3);
    Snapshot.Key key = new Snapshot.Key(getWithIndex, preparedResult, TABLE_METADATA);
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            eq(key),
            eq(getWithIndex),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, true));

    // Act
    Optional<TransactionResult> result =
        handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(result).isPresent();
    assertThat(result.get()).isEqualTo(recoveredResult);
  }

  @Test
  void read_GetWithIndexMatchingDeletedAndPreparedRecords_ShouldResolveToSingleRecord()
      throws Exception {
    // Arrange: a delete + insert on two records that have different primary keys but the same index
    // value leave two uncommitted physical rows - a DELETED record (the deleted one) and a PREPARED
    // record (the inserted one). Lazy recovery (writer committed) rolls the deleted one forward to
    // deleted (empty) and the inserted one forward to committed, so exactly one record survives -
    // no exception.
    Get getWithIndex = prepareGetWithIndex();
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    TransactionResult deletedOld = prepareResult(ANY_TEXT_1, ANY_TEXT_5, TransactionState.DELETED);
    TransactionResult preparedNew =
        prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.PREPARED);
    when(storage.scan(mainIndexScan)).thenReturn(scannerOf(deletedOld, preparedNew));

    Snapshot.Key keyOld = new Snapshot.Key(getWithIndex, deletedOld, TABLE_METADATA);
    Snapshot.Key keyNew = new Snapshot.Key(getWithIndex, preparedNew, TABLE_METADATA);
    TransactionResult recoveredNew =
        prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.COMMITTED);
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    // Old record rolls forward to deleted -> empty
    when(recoveryExecutor.execute(
            eq(keyOld),
            eq(getWithIndex),
            eq(new TransactionResult(deletedOld)),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(new RecoveryExecutor.Result(keyOld, Optional.empty(), recoveryFuture, false));
    // New record rolls forward to committed
    when(recoveryExecutor.execute(
            eq(keyNew),
            eq(getWithIndex),
            eq(new TransactionResult(preparedNew)),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(
            new RecoveryExecutor.Result(keyNew, Optional.of(recoveredNew), recoveryFuture, false));

    // Act
    Optional<TransactionResult> result =
        handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(result).isPresent();
    assertThat(result.get()).isEqualTo(recoveredNew);
    verify(snapshot).putIntoReadSet(keyNew, Optional.of(recoveredNew));
    // The old record rolled forward to deleted (empty), so it must not be cached as a result.
    verify(snapshot, never()).putIntoReadSet(eq(keyOld), any());
    // An index Get is resolved like read() (not scan()), so it must never run overlap verification.
    verify(snapshot, never()).verifyNoOverlap(any(), any(), any());
  }

  @Test
  void read_GetWithIndexMatchingMultipleCommittedRecords_ShouldThrowIllegalArgumentException()
      throws Exception {
    // Arrange: two genuinely committed records share the index value. No recovery is needed and
    // both survive, so the Get-with-index exact-match contract cannot hold; the same "use scan()"
    // error is raised - now from CrudHandler (after recovery) instead of the storage layer.
    Get getWithIndex = prepareGetWithIndex();
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    TransactionResult committed1 =
        prepareResult(ANY_TEXT_1, ANY_TEXT_2, TransactionState.COMMITTED);
    TransactionResult committed2 =
        prepareResult(ANY_TEXT_4, ANY_TEXT_5, TransactionState.COMMITTED);
    when(storage.scan(mainIndexScan)).thenReturn(scannerOf(committed1, committed2));

    // Act Assert
    assertThatThrownBy(() -> handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Please use scan() for non-exact match selection");
    verify(recoveryExecutor, never()).execute(any(), any(), any(), any(), any());
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot, never()).verifyNoOverlap(any(), any(), any());
  }

  @Test
  void read_GetWithIndexAndConjunctionNotMatchingCurrentColumns_ShouldFilterOutResult()
      throws Exception {
    // Arrange: the index scan returns a committed row that matches the index value but whose
    // current column value (ANY_NAME_4 = ANY_INT_1) does not satisfy the Get's conjunction
    // (ANY_NAME_4 = ANY_INT_2). resolveIndexGet must apply the conjunction filter and drop the row,
    // returning empty. This pins the conjunction-filter branch on the new index-Get path
    // (previously exercised only for non-index Get and Scan).
    Get getWithIndex =
        Get.newBuilder(prepareGetWithIndex())
            .where(column(ANY_NAME_4).isEqualToInt(ANY_INT_2))
            .build();
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    TransactionResult committedResult = prepareResult(TransactionState.COMMITTED);
    when(storage.scan(mainIndexScan)).thenReturn(scannerOf(committedResult));

    // Act
    Optional<TransactionResult> result =
        handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(result).isNotPresent();
    verify(recoveryExecutor, never()).execute(any(), any(), any(), any(), any());
    verify(snapshot, never()).putIntoReadSet(any(), any());
    // The row was dropped by the conjunction (not the index-key) filter, so the absent result is
    // still cached as empty in the get set.
    verify(snapshot).putIntoGetSet(getWithIndex, Optional.empty());
  }

  @Test
  void read_GetWithIndexAndInflightRecord_ShouldPropagateUncommittedRecordException()
      throws Exception {
    // Arrange: the index scan returns a single uncommitted (PREPARED) row whose writer is still
    // in-flight and not expired. Lazy recovery surfaces UncommittedRecordException (a retriable
    // conflict). resolveIndexGet must propagate it unchanged - it must NOT be swallowed or turned
    // into the exact-match IllegalArgumentException.
    Get getWithIndex = prepareGetWithIndex();
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    when(storage.scan(mainIndexScan)).thenReturn(scannerOf(preparedResult));

    Snapshot.Key key = new Snapshot.Key(getWithIndex, preparedResult, TABLE_METADATA);
    when(recoveryExecutor.execute(
            eq(key),
            eq(getWithIndex),
            eq(new TransactionResult(preparedResult)),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenThrow(
            new UncommittedRecordException(
                getWithIndex, preparedResult, "Record is uncommitted", ANY_ID_1));

    // Act Assert
    assertThatThrownBy(() -> handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA))
        .isInstanceOf(UncommittedRecordException.class);
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot, never()).putIntoGetSet(any(), any());
  }

  @Test
  public void
      read_GetWithIndexAndRuntimeExceptionWithExecutionExceptionCauseThrownByScanner_ShouldThrowCrudException()
          throws ExecutionException, IOException {
    // Arrange: the index scan iteration fails with a RuntimeException whose cause is an
    // ExecutionException (how DistributedStorage surfaces a scan failure through the Iterator).
    // resolveIndexGet iterates a storage scanner when the first read returns as many records as its
    // limit and the scan is read again without the limit. It must unwrap the exception into a
    // CrudException and still close the scanner. A dedicated index scanner is used so it does not
    // collide with the default before-index scanner from setUp.
    Get getWithIndex = prepareGetWithIndex();
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    Scanner indexScanner = mock(Scanner.class);
    @SuppressWarnings("unchecked")
    Iterator<Result> iterator = mock(Iterator.class);
    ExecutionException executionException = mock(ExecutionException.class);
    RuntimeException runtimeException = new RuntimeException(executionException);
    when(iterator.hasNext()).thenThrow(runtimeException);
    when(indexScanner.iterator()).thenReturn(iterator);
    when(storage.scan(mainIndexScan)).thenReturn(scannerOfFullProbe());
    when(storage.scan(Scan.newBuilder(mainIndexScan).limit(0).build())).thenReturn(indexScanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(() -> handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA))
        .isInstanceOf(CrudException.class)
        .hasCause(executionException);
    verify(indexScanner).close();
    verify(snapshot, never()).putIntoReadSet(any(), any());
    verify(snapshot, never()).putIntoGetSet(any(), any());
  }

  @Test
  public void
      read_GetWithIndexAndRuntimeExceptionWithoutExecutionExceptionCauseThrownByScanner_ShouldThrowRuntimeException()
          throws ExecutionException, IOException {
    // Arrange: a RuntimeException with no ExecutionException cause must be rethrown as-is, not
    // turned into a CrudException. This pins the catch ordering and the bare `throw e` fallthrough
    // in the RuntimeException branch of resolveIndexGet. The first read returns as many records as
    // its limit, so the scan is read again without the limit through the failing storage scanner.
    Get getWithIndex = prepareGetWithIndex();
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    Scanner indexScanner = mock(Scanner.class);
    @SuppressWarnings("unchecked")
    Iterator<Result> iterator = mock(Iterator.class);
    RuntimeException runtimeException = mock(RuntimeException.class);
    when(iterator.hasNext()).thenThrow(runtimeException);
    when(indexScanner.iterator()).thenReturn(iterator);
    when(storage.scan(mainIndexScan)).thenReturn(scannerOfFullProbe());
    when(storage.scan(Scan.newBuilder(mainIndexScan).limit(0).build())).thenReturn(indexScanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(() -> handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA))
        .isSameAs(runtimeException);
    verify(indexScanner).close();
  }

  @Test
  void read_GetWithIndexAndStorageScanFails_ShouldThrowCrudException() throws Exception {
    // Arrange
    Get getWithIndex = prepareGetWithIndex();
    ExecutionException executionException = new ExecutionException("error");
    when(storage.scan(toIndexScanForStorageFrom(getWithIndex))).thenThrow(executionException);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act Assert
    assertThatThrownBy(() -> handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA))
        .isInstanceOf(CrudException.class)
        .hasCause(executionException);
  }

  @Test
  public void read_GetWithIndexAndScannerCloseThrowsIOException_ShouldSwallowAndReturnResult()
      throws ExecutionException, IOException, CrudException {
    // Arrange: the index scan returns a single committed record, but closing the storage scanner
    // throws an IOException. The read must swallow the close failure (only logging it) and still
    // return the resolved record. A dedicated index scanner is used so it does not collide with the
    // default before-index scanner from setUp.
    Get getWithIndex = prepareGetWithIndex();
    Scan mainIndexScan = toIndexScanForStorageFrom(getWithIndex);
    TransactionResult committedResult = prepareResult(TransactionState.COMMITTED);
    Scanner indexScanner = mock(Scanner.class);
    when(indexScanner.one()).thenReturn(Optional.of(committedResult)).thenReturn(Optional.empty());
    doThrow(new IOException("Failed to close")).when(indexScanner).close();
    when(storage.scan(mainIndexScan)).thenReturn(indexScanner);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    Optional<TransactionResult> result =
        handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(result).isPresent();
    assertThat(result.get()).isEqualTo(committedResult);
    verify(indexScanner).close();
  }

  @ParameterizedTest
  @EnumSource(Isolation.class)
  void read_GetWithIndexAndFewerRecordsThanScanFetchSize_ShouldReadScanOnlyWithScanFetchSizeAsLimit(
      Isolation isolation) throws Exception {
    // Arrange: the scan of a Get with index is read with the scan fetch size as its limit in every
    // isolation level, also in SERIALIZABLE, because every record of the scan is processed and the
    // result does not depend on the order of the records
    Get getWithIndex = prepareGetWithIndex();
    TransactionResult committedResult = prepareResult(TransactionState.COMMITTED);
    List<FakeStorageScanner> opened =
        stubStorageScan(toIndexScanForStorageFrom(getWithIndex), committedResult);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, isolation, false, false);

    // Act
    Optional<TransactionResult> actual =
        handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(actual).hasValue(committedResult);
    verify(storage).scan(toIndexScanForStorageFrom(getWithIndex));
    assertThat(opened).hasSize(1);
    assertThat(opened.get(0).isClosed()).isTrue();
  }

  @Test
  void read_GetWithIndexAndAsManyRecordsAsScanFetchSize_ShouldReadScanAgainWithoutLimit()
      throws Exception {
    // Arrange: the index value matches as many records as the scan fetch size. All but the last one
    // are prepared records that roll back to another index value, so only the last one survives.
    // The first read returns as many records as its limit, so they are discarded without being
    // processed, and the scan is read again without the limit.
    Get getWithIndex = prepareGetWithIndex();
    Scan indexScanForStorage = toIndexScanForStorageFrom(getWithIndex);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    List<Result> records = new ArrayList<>();
    for (int i = 0; i < SCAN_FETCH_SIZE - 1; i++) {
      records.add(prepareResult(ANY_TEXT_1, "prepared" + i, TransactionState.PREPARED));
    }
    TransactionResult committedResult = prepareResult(TransactionState.COMMITTED);
    records.add(committedResult);
    List<FakeStorageScanner> opened =
        stubStorageScan(indexScanForStorage, records.toArray(new Result[0]));

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(getWithIndex),
            any(TransactionResult.class),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenAnswer(
            invocation ->
                new RecoveryExecutor.Result(
                    invocation.getArgument(0),
                    Optional.of(prepareResultWithIndexColumnValue(ANY_TEXT_4)),
                    recoveryFuture,
                    true));

    // Act
    Optional<TransactionResult> actual =
        handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(actual).hasValue(committedResult);
    verify(storage).scan(indexScanForStorage);
    verify(storage).scan(Scan.newBuilder(indexScanForStorage).limit(0).build());
    assertThat(opened).hasSize(2).allMatch(FakeStorageScanner::isClosed);
    // Each prepared record is recovered once, as read the second time
    verify(recoveryExecutor, times(SCAN_FETCH_SIZE - 1))
        .execute(any(Snapshot.Key.class), any(), any(), any(), any());
  }

  @Test
  void read_GetWithIndexAndScanFetchSizeBelowOne_ShouldReadScanOnceWithoutLimit() throws Exception {
    // Arrange: a scan fetch size below 1 gives no limit to read the scan with first
    handler =
        new CrudHandler(
            storage,
            recoveryExecutor,
            tableMetadataManager,
            false,
            false,
            0,
            mutationConditionsValidator,
            parallelExecutor);
    Get getWithIndex = prepareGetWithIndex();
    Scan indexScanWithoutLimit =
        Scan.newBuilder(toIndexScanForStorageFrom(getWithIndex)).limit(0).build();
    TransactionResult committedResult = prepareResult(TransactionState.COMMITTED);
    List<FakeStorageScanner> opened = stubStorageScan(indexScanWithoutLimit, committedResult);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    Optional<TransactionResult> actual =
        handler.read(null, getWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(actual).hasValue(committedResult);
    verify(storage).scan(indexScanWithoutLimit);
    assertThat(opened).hasSize(1);
  }

  @ParameterizedTest
  @EnumSource(Isolation.class)
  void
      checkAndRecoverBeforeIndexRecords_FewerRecordsThanScanFetchSize_ShouldReadScanOnlyWithScanFetchSizeAsLimit(
          Isolation isolation) throws Exception {
    // Arrange: the before-index scan is read with the scan fetch size as its limit in every
    // isolation level, also in SERIALIZABLE, because every record of the scan is processed and the
    // result does not depend on the order of the records
    Scan scanWithIndex = prepareScanWithIndex();
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, isolation, false, false);

    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    List<FakeStorageScanner> opened = stubStorageScan(expectedBeforeIndexScan, preparedResult);

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenAnswer(
            invocation ->
                new RecoveryExecutor.Result(
                    invocation.getArgument(0), Optional.of(preparedResult), recoveryFuture, false));

    // Act
    boolean actual =
        handler.checkAndRecoverBeforeIndexRecords(
            scanWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(actual).isFalse();
    verify(storage).scan(probeOf(expectedBeforeIndexScan));
    assertThat(opened).hasSize(1);
    assertThat(opened.get(0).isClosed()).isTrue();
    assertThat(context.recoveryResults).hasSize(1);
  }

  @Test
  void
      checkAndRecoverBeforeIndexRecords_AsManyRecordsAsScanFetchSize_ShouldReadScanAgainWithoutLimit()
          throws Exception {
    // Arrange: the before-index scan matches as many prepared records as the scan fetch size, and
    // each of them is rolled forward. The first read returns as many records as its limit, so they
    // are discarded without being processed, and the scan is read again without the limit.
    Scan scanWithIndex = prepareScanWithIndex();
    Scan expectedBeforeIndexScan = prepareExpectedBeforeIndexScan();
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    List<Result> records = new ArrayList<>();
    for (int i = 0; i < SCAN_FETCH_SIZE; i++) {
      records.add(prepareResult(ANY_TEXT_1, "prepared" + i, TransactionState.PREPARED));
    }
    List<FakeStorageScanner> opened =
        stubStorageScan(expectedBeforeIndexScan, records.toArray(new Result[0]));

    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            any(Snapshot.Key.class),
            eq(expectedBeforeIndexScan),
            any(TransactionResult.class),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenAnswer(
            invocation ->
                new RecoveryExecutor.Result(
                    invocation.getArgument(0),
                    Optional.of((TransactionResult) invocation.getArgument(2)),
                    recoveryFuture,
                    false));

    // Act
    boolean actual =
        handler.checkAndRecoverBeforeIndexRecords(
            scanWithIndex, context, TRANSACTION_TABLE_METADATA);

    // Assert
    assertThat(actual).isFalse();
    verify(storage).scan(probeOf(expectedBeforeIndexScan));
    verify(storage).scan(expectedBeforeIndexScan);
    assertThat(opened).hasSize(2).allMatch(FakeStorageScanner::isClosed);
    // Each prepared record is recovered once, as read the second time
    verify(recoveryExecutor, times(SCAN_FETCH_SIZE))
        .execute(any(Snapshot.Key.class), any(), any(), any(), any());
    assertThat(context.recoveryResults).hasSize(SCAN_FETCH_SIZE);
  }

  @Test
  public void get_GetWithIndexExistsInGetSet_ShouldReturnFromSnapshotAndNotScanStorage()
      throws Exception {
    // Arrange: a repeated same-transaction index Get whose key is already in the get set must
    // short-circuit on containsKeyInGetSet and must NOT issue a second storage scan. This
    // short-circuit lives upstream of read() and is unchanged by the index-Get scan resolution, so
    // this is pre-existing behavior kept under regression coverage.
    Get getWithIndex = prepareGetWithIndex();
    Optional<TransactionResult> cached = Optional.of(prepareResult(TransactionState.COMMITTED));
    when(snapshot.containsKeyInGetSet(getWithIndex)).thenReturn(true);
    when(snapshot.getResult(null, getWithIndex)).thenReturn(cached);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Act
    Optional<Result> actual = handler.get(getWithIndex, context);

    // Assert
    assertThat(actual)
        .isEqualTo(
            Optional.of(
                new FilteredResult(
                    cached.get(), Collections.emptyList(), TRANSACTION_TABLE_METADATA, false)));
    verify(storage, never()).scan(any(Scan.class));
    verify(storage, never()).get(any(Get.class));
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scan_ScanWithIndexAndRolledBackRecordWithNonMatchingIndexKey_ShouldFilterOutResult(
      ScanType scanType) throws Exception {
    // Arrange
    Scan scanWithIndex = prepareScanWithIndex(); // indexKey = ANY_NAME_3:ANY_TEXT_3
    Scan scanForStorage = toScanForStorageFrom(scanWithIndex);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Storage scan returns an uncommitted (PREPARED) record
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner storageScanner = mock(Scanner.class);
    when(storageScanner.iterator())
        .thenReturn(Collections.<Result>singletonList(preparedResult).iterator());
    when(storageScanner.one()).thenReturn(Optional.of(preparedResult)).thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(storageScanner);

    // After rollback, the recovered result has a different index column value
    TransactionResult recoveredResult = prepareResultWithIndexColumnValue(ANY_TEXT_4);
    Snapshot.Key key = new Snapshot.Key(scanWithIndex, preparedResult, TABLE_METADATA);
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            eq(key),
            eq(scanWithIndex),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, true));

    // Act
    List<Result> results = scanOrGetScanner(scanWithIndex, scanType, context);

    // Assert
    assertThat(results).isEmpty();
    verify(snapshot, never()).putIntoReadSet(any(), any());
  }

  @ParameterizedTest
  @EnumSource(ScanType.class)
  void scan_ScanWithIndexAndRolledBackRecordWithMatchingIndexKey_ShouldReturnResult(
      ScanType scanType) throws Exception {
    // Arrange
    Scan scanWithIndex = prepareScanWithIndex(); // indexKey = ANY_NAME_3:ANY_TEXT_3
    Scan scanForStorage = toScanForStorageFrom(scanWithIndex);
    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);

    // Storage scan returns an uncommitted (PREPARED) record
    TransactionResult preparedResult = prepareResult(TransactionState.PREPARED);
    Scanner storageScanner = mock(Scanner.class);
    when(storageScanner.iterator())
        .thenReturn(Collections.<Result>singletonList(preparedResult).iterator());
    when(storageScanner.one()).thenReturn(Optional.of(preparedResult)).thenReturn(Optional.empty());
    when(storage.scan(scanForStorage)).thenReturn(storageScanner);

    // After rollback, the recovered result still has the matching index column value
    TransactionResult recoveredResult = prepareResultWithIndexColumnValue(ANY_TEXT_3);
    Snapshot.Key key = new Snapshot.Key(scanWithIndex, preparedResult, TABLE_METADATA);
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    when(recoveryExecutor.execute(
            eq(key),
            eq(scanWithIndex),
            eq(preparedResult),
            eq(ANY_ID_1),
            eq(RecoveryExecutor.RecoveryType.RETURN_LATEST_RESULT_AND_RECOVER)))
        .thenReturn(
            new RecoveryExecutor.Result(key, Optional.of(recoveredResult), recoveryFuture, true));

    // Act
    List<Result> results = scanOrGetScanner(scanWithIndex, scanType, context);

    // Assert
    assertThat(results).hasSize(1);
  }

  private TransactionResult prepareResultWithIndexColumnValue(String indexColumnValue) {
    ImmutableMap<String, Column<?>> columns =
        ImmutableMap.<String, Column<?>>builder()
            .put(ANY_NAME_1, TextColumn.of(ANY_NAME_1, ANY_TEXT_1))
            .put(ANY_NAME_2, TextColumn.of(ANY_NAME_2, ANY_TEXT_2))
            .put(ANY_NAME_3, TextColumn.of(ANY_NAME_3, indexColumnValue))
            .put(ANY_NAME_4, IntColumn.of(ANY_NAME_4, ANY_INT_1))
            .put(Attribute.ID, TextColumn.of(Attribute.ID, ANY_ID_2))
            .put(Attribute.STATE, IntColumn.of(Attribute.STATE, TransactionState.COMMITTED.get()))
            .put(Attribute.VERSION, IntColumn.of(Attribute.VERSION, 2))
            .put(Attribute.BEFORE_ID, TextColumn.of(Attribute.BEFORE_ID, ANY_ID_1))
            .put(
                Attribute.BEFORE_STATE,
                IntColumn.of(Attribute.BEFORE_STATE, TransactionState.COMMITTED.get()))
            .put(Attribute.BEFORE_VERSION, IntColumn.of(Attribute.BEFORE_VERSION, 1))
            .build();
    return new TransactionResult(new ResultImpl(columns, TABLE_METADATA));
  }

  private List<Result> scanOrGetScanner(Scan scan, ScanType scanType, TransactionContext context)
      throws CrudException {
    if (scanType == ScanType.SCAN) {
      return handler.scan(scan, context);
    }

    try (TransactionCrudOperable.Scanner scanner = handler.getScanner(scan, context)) {
      switch (scanType) {
        case SCANNER_ONE:
          List<Result> results = new ArrayList<>();
          while (true) {
            Optional<Result> result = scanner.one();
            if (!result.isPresent()) {
              return results;
            }
            results.add(result.get());
          }
        case SCANNER_ALL:
          return scanner.all();
        default:
          throw new AssertionError();
      }
    }
  }

  enum ScanType {
    SCAN,
    SCANNER_ONE,
    SCANNER_ALL
  }

  @Test
  public void
      waitForRecoveryCompletion_RecoveryFailedWithRetriableExecutionException_ShouldThrowCrudConflictException()
          throws Exception {
    // Arrange
    Snapshot.Key key = new Snapshot.Key(prepareGet());
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    RetriableExecutionException cause = new RetriableExecutionException("conflict");
    when(recoveryFuture.get()).thenThrow(new java.util.concurrent.ExecutionException(cause));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    context.recoveryResults.add(
        new RecoveryExecutor.Result(key, Optional.empty(), recoveryFuture, true));

    // Act Assert
    assertThatThrownBy(() -> handler.waitForRecoveryCompletion(context))
        .isInstanceOf(CrudConflictException.class)
        .hasMessageStartingWith(
            CoreError.CONSENSUS_COMMIT_CONFLICT_OCCURRED_WHEN_RECOVERING_RECORDS.buildCode())
        .hasCause(cause);
  }

  @Test
  public void
      waitForRecoveryCompletion_RecoveryFailedWithNonConflictExecutionException_ShouldThrowCrudException()
          throws Exception {
    // Arrange
    Snapshot.Key key = new Snapshot.Key(prepareGet());
    @SuppressWarnings("unchecked")
    Future<Void> recoveryFuture = mock(Future.class);
    ExecutionException cause = new ExecutionException("error");
    when(recoveryFuture.get()).thenThrow(new java.util.concurrent.ExecutionException(cause));

    TransactionContext context =
        new TransactionContext(ANY_ID_1, snapshot, Isolation.SNAPSHOT, false, false);
    context.recoveryResults.add(
        new RecoveryExecutor.Result(key, Optional.empty(), recoveryFuture, true));

    // Act Assert
    assertThatThrownBy(() -> handler.waitForRecoveryCompletion(context))
        .isInstanceOf(CrudException.class)
        .isNotInstanceOf(CrudConflictException.class)
        .hasCause(cause);
  }
}

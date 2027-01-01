package com.scalar.db.dataloader.core.dataimport.processor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.DistributedTransactionManager;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.dataloader.core.TransactionMode;
import com.scalar.db.dataloader.core.UnitTestUtils;
import com.scalar.db.dataloader.core.dataimport.ImportEventListener;
import com.scalar.db.dataloader.core.dataimport.ImportMode;
import com.scalar.db.dataloader.core.dataimport.ImportOptions;
import com.scalar.db.dataloader.core.dataimport.controlfile.ControlFile;
import com.scalar.db.dataloader.core.dataimport.controlfile.ControlFileTable;
import com.scalar.db.dataloader.core.dataimport.dao.ScalarDbDao;
import com.scalar.db.dataloader.core.dataimport.dao.ScalarDbDaoException;
import com.scalar.db.dataloader.core.dataimport.datachunk.ImportDataChunk;
import com.scalar.db.dataloader.core.dataimport.datachunk.ImportDataChunkStatus;
import com.scalar.db.dataloader.core.dataimport.datachunk.ImportRow;
import com.scalar.db.dataloader.core.dataimport.log.ImportLoggerConfig;
import com.scalar.db.dataloader.core.dataimport.log.SingleFileImportLogger;
import com.scalar.db.dataloader.core.dataimport.log.writer.DefaultLogWriterFactory;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTargetResult;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTargetResultStatus;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTaskResult;
import com.scalar.db.dataloader.core.dataimport.transactionbatch.ImportTransactionBatchResult;
import com.scalar.db.dataloader.core.dataimport.transactionbatch.ImportTransactionBatchStatus;
import com.scalar.db.dataloader.core.util.TableMetadataUtil;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.io.Key;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.Setter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * Unit tests for the ImportProcessor class.
 *
 * <p>These tests verify that the process method correctly handles different scenarios including
 * single CRUD mode, consensus commit mode, empty data, and large data chunks.
 *
 * <p>Additionally, this class tests the thread executor behavior in ImportProcessor, including
 * proper shutdown, waiting for tasks to complete, handling interruptions, and task distribution.
 */
@SuppressWarnings("SameNameButDifferent")
@ExtendWith(MockitoExtension.class)
class ImportProcessorTest {

  @Mock private ImportProcessorParams params;
  @Mock private ImportOptions importOptions;
  @Mock private ScalarDbDao dao;
  @Mock private DistributedTransactionManager distributedTransactionManager;
  @Mock private DistributedTransaction distributedTransaction;
  @Mock private TableColumnDataTypes tableColumnDataTypes;
  @Mock private ImportEventListener eventListener;

  private Map<String, TableMetadata> tableMetadataByTableName;

  @BeforeEach
  void setUp() {
    // Only set up the common mocks that are used by all tests
    tableMetadataByTableName = new HashMap<>();
    tableMetadataByTableName.put("namespace.table", UnitTestUtils.createTestTableMetadata());

    when(importOptions.getMaxThreads()).thenReturn(2);
    when(importOptions.getDataChunkQueueSize()).thenReturn(10);
    when(params.getImportOptions()).thenReturn(importOptions);
  }

  @Test
  void process_withSingleCrudMode_shouldProcessAllDataChunks() {
    // Arrange
    try (BufferedReader reader = new BufferedReader(new StringReader("test data"))) {
        when(params.getTransactionMode()).thenReturn(TransactionMode.SINGLE_CRUD);
        when(params.getDao()).thenReturn(dao);
        when(params.getTableColumnDataTypes()).thenReturn(tableColumnDataTypes);

        TestImportProcessor processor = new TestImportProcessor(params);
        processor.addListener(eventListener);

        // Act
        processor.process(2, 1, reader);

        // Assert
        verify(eventListener, times(1)).onAllDataChunksCompleted();
        // Verify that data chunks were processed
        verify(eventListener, times(1)).onDataChunkCompleted(any(ImportDataChunkStatus.class));
    }
  }

  @Test
  void process_withConsensusCommitMode_shouldProcessAllDataChunks() throws TransactionException, IOException {
    // Arrange
    try (BufferedReader reader = new BufferedReader(new StringReader("test data"))) {
      when(params.getTransactionMode()).thenReturn(TransactionMode.CONSENSUS_COMMIT);
      when(params.getDao()).thenReturn(dao);
      when(params.getTableColumnDataTypes()).thenReturn(tableColumnDataTypes);
      when(params.getTableMetadataByTableName()).thenReturn(tableMetadataByTableName);
      when(params.getDistributedTransactionManager()).thenReturn(distributedTransactionManager);
      when(distributedTransactionManager.start()).thenReturn(distributedTransaction);

      TestImportProcessor processor = new TestImportProcessor(params);
      processor.addListener(eventListener);

      // Act
      processor.process(2, 1, reader);

      // Assert
      verify(eventListener, times(1)).onAllDataChunksCompleted();
      // Verify that data chunks were processed
      verify(eventListener, times(1)).onDataChunkCompleted(any(ImportDataChunkStatus.class));
    }
  }

  @Test
  void process_withEmptyData_shouldNotProcessAnyDataChunks() throws IOException {
    // Arrange
    TestImportProcessor processor = new TestImportProcessor(params);
    processor.addListener(eventListener);

    try (BufferedReader reader = new BufferedReader(new StringReader(""))) {
      // Act
      processor.process(2, 1, reader);

      // Assert
      verify(eventListener, times(1)).onAllDataChunksCompleted();
      // Verify that no data chunks were processed
      verify(eventListener, times(0)).onDataChunkCompleted(any());
    }
  }

  // Thread executor behavior tests

  @Test
  void process_withMultipleDataChunks_shouldUseThreadPool() throws IOException {
    // Arrange
    final int maxThreads = 4;
    when(importOptions.getMaxThreads()).thenReturn(maxThreads);
    when(params.getDao()).thenReturn(dao);
    when(params.getTableColumnDataTypes()).thenReturn(tableColumnDataTypes);
    when(params.getTableMetadataByTableName()).thenReturn(tableMetadataByTableName);

    // Create test data with multiple chunks
    StringBuilder testData = new StringBuilder();
    for (int i = 0; i < 20; i++) {
      testData.append("test data line ").append(i).append("\n");
    }

    // Create a latch to ensure tasks take some time to complete
    CountDownLatch latch = new CountDownLatch(1);

    // Create a TestImportProcessor
    TestImportProcessor processor = new TestImportProcessor(params);
    processor.addListener(eventListener);
    processor.setProcessingLatch(latch);

    try (BufferedReader reader = new BufferedReader(new StringReader(testData.toString()))) {
      // Act
      processor.process(2, 1, reader);

      // Assert
      // Verify that multiple threads were used but not more than maxThreads
      assertTrue(processor.getMaxConcurrentThreads().get() > 1, "Should use multiple threads");
      assertTrue(
          processor.getMaxConcurrentThreads().get() <= maxThreads, "Should not exceed max threads");

      // Verify that all data chunks were processed
      verify(eventListener, times(1)).onAllDataChunksCompleted();
    }
  }

  @Test
  void process_withInterruption_shouldShutdownGracefully() throws IOException {
    // Arrange
    // Create a processor that will be interrupted
    TestImportProcessor processor = new TestImportProcessor(params);
    processor.addListener(eventListener);
    processor.setSimulateInterruption(true);

    try (BufferedReader reader = new BufferedReader(new StringReader("test data\nmore data\n"))) {
      // Act & Assert
      assertThrows(RuntimeException.class, () -> processor.process(2, 1, reader));

      // Verify that onAllDataChunksCompleted was still called (in finally block)
      verify(eventListener, times(1)).onAllDataChunksCompleted();
    }
  }

  @Test
  void process_withLargeNumberOfTasks_shouldWaitForAllTasksToComplete() throws IOException {
    // Arrange
    final int maxThreads = 2;
    when(importOptions.getMaxThreads()).thenReturn(maxThreads);
    when(params.getDao()).thenReturn(dao);
    when(params.getTableColumnDataTypes()).thenReturn(tableColumnDataTypes);
    when(params.getTableMetadataByTableName()).thenReturn(tableMetadataByTableName);

    // Create test data with many chunks
    StringBuilder testData = new StringBuilder();
    for (int i = 0; i < 50; i++) {
      testData.append("test data line ").append(i).append("\n");
    }

    // Create a TestImportProcessor with a small processing delay
    TestImportProcessor processor = new TestImportProcessor(params);
    processor.addListener(eventListener);
    processor.setProcessingDelayMs(10); // 10ms delay per chunk

    try (BufferedReader reader = new BufferedReader(new StringReader(testData.toString()))) {
      // Act
      processor.process(2, 1, reader);

      // Assert
      // Verify that all tasks were completed
      assertTrue(processor.getProcessedChunksCount().get() > 0, "All tasks should be completed");
      verify(eventListener, times(1)).onAllDataChunksCompleted();
    }
  }

  @Test
  void process_withShutdown_shouldShutdownExecutorsGracefully() throws IOException {
    // Arrange
    when(params.getTransactionMode()).thenReturn(TransactionMode.SINGLE_CRUD);
    when(params.getDao()).thenReturn(dao);
    when(params.getTableColumnDataTypes()).thenReturn(tableColumnDataTypes);
    when(params.getTableMetadataByTableName()).thenReturn(tableMetadataByTableName);

    // Create a TestImportProcessor with a longer processing delay
    TestImportProcessor processor = new TestImportProcessor(params);
    processor.addListener(eventListener);
    processor.setProcessingDelayMs(50); // 50ms delay per chunk

    try (BufferedReader reader =
        new BufferedReader(new StringReader("test data\nmore data\neven more data\n"))) {
      // Act
      processor.process(1, 1, reader);

      // Assert
      // Verify that all data chunks were processed and executors were shut down gracefully
      verify(eventListener, times(1)).onAllDataChunksCompleted();
      assertEquals(3, processor.getProcessedChunksCount().get(), "All chunks should be processed");
    }
  }

  @Test
  void process_withUnexpectedExceptionInTransaction_shouldHandleGracefully()
      throws TransactionException, IOException {
    // Arrange
    when(params.getTransactionMode()).thenReturn(TransactionMode.CONSENSUS_COMMIT);
    when(params.getDistributedTransactionManager()).thenReturn(distributedTransactionManager);
    when(distributedTransactionManager.start()).thenThrow(new RuntimeException("Unexpected error"));

    TestImportProcessor processor = new TestImportProcessor(params);
    processor.addListener(eventListener);

    try (BufferedReader reader = new BufferedReader(new StringReader("test data"))) {
      // Act
      processor.process(2, 1, reader);

      // Assert
      verify(eventListener, times(1)).onAllDataChunksCompleted();

      // Capture and verify the transaction batch result
      ArgumentCaptor<ImportTransactionBatchResult> resultCaptor =
          ArgumentCaptor.forClass(ImportTransactionBatchResult.class);
      verify(eventListener, times(1)).onTransactionBatchCompleted(resultCaptor.capture());

      ImportTransactionBatchResult result = resultCaptor.getValue();
      assertFalse(result.isSuccess());
      assertEquals(0, result.getTransactionBatchId());
      assertEquals(1, result.getDataChunkId());
      assertTrue(result.getErrors().get(0).contains("Unexpected error"));
    }
  }

  @Test
  void process_withAllRowsSaved_shouldCommitTransaction() throws Exception {
    // Arrange
    ImportProcessor processor = createSingleTableImportProcessor();

    // Act
    processor.process(5, 5, createJsonLinesReader(createSourceRecords(5)));

    // Assert
    ImportTransactionBatchResult result = captureTransactionBatchResult();
    assertTrue(result.isSuccess());
    assertEquals(
        Collections.nCopies(5, Collections.singletonList(ImportTargetResultStatus.SAVED)),
        getStatuses(result));
    verify(distributedTransaction).commit();
    verify(distributedTransaction, never()).abort();
  }

  @Test
  void process_withGetFailingInSecondRow_shouldAbortRemainingRowsWithoutDataOperations()
      throws Exception {
    // Arrange
    ImportProcessor processor = createSingleTableImportProcessor();
    lenient()
        .when(
            dao.get(
                eq(UnitTestUtils.TEST_NAMESPACE),
                eq(UnitTestUtils.TEST_TABLE_NAME),
                eq(UnitTestUtils.getPartitionKey(2)),
                any(Key.class),
                eq(distributedTransaction)))
        .thenThrow(new ScalarDbDaoException("get failed", new RuntimeException()));

    // Act
    processor.process(5, 5, createJsonLinesReader(createSourceRecords(5)));

    // Assert
    ImportTransactionBatchResult result = captureTransactionBatchResult();
    assertFalse(result.isSuccess());
    assertEquals(
        Arrays.asList(
            Collections.singletonList(ImportTargetResultStatus.SAVED),
            Collections.singletonList(ImportTargetResultStatus.RETRIEVAL_FAILED),
            Collections.singletonList(ImportTargetResultStatus.ABORTED),
            Collections.singletonList(ImportTargetResultStatus.ABORTED),
            Collections.singletonList(ImportTargetResultStatus.ABORTED)),
        getStatuses(result));
    verify(dao, times(2))
        .get(any(), any(), any(Key.class), any(Key.class), eq(distributedTransaction));
    verify(dao, times(1))
        .put(any(), any(), any(Key.class), any(Key.class), anyList(), eq(distributedTransaction));
    verify(distributedTransaction).abort();
    verify(distributedTransaction, never()).commit();

    ArgumentCaptor<ImportDataChunkStatus> statusCaptor =
        ArgumentCaptor.forClass(ImportDataChunkStatus.class);
    verify(eventListener).onDataChunkCompleted(statusCaptor.capture());
    assertEquals(5, statusCaptor.getValue().getFailureCount());
    assertEquals(0, statusCaptor.getValue().getSuccessCount());
  }

  @Test
  void process_withPutFailingInSecondRow_shouldAbortRemainingRowsWithoutDataOperations()
      throws Exception {
    // Arrange
    ImportProcessor processor = createSingleTableImportProcessor();
    lenient()
        .doThrow(new ScalarDbDaoException("put failed", new RuntimeException()))
        .when(dao)
        .put(
            eq(UnitTestUtils.TEST_NAMESPACE),
            eq(UnitTestUtils.TEST_TABLE_NAME),
            eq(UnitTestUtils.getPartitionKey(2)),
            any(Key.class),
            anyList(),
            eq(distributedTransaction));

    // Act
    processor.process(5, 5, createJsonLinesReader(createSourceRecords(5)));

    // Assert
    ImportTransactionBatchResult result = captureTransactionBatchResult();
    assertFalse(result.isSuccess());
    assertEquals(
        Arrays.asList(
            Collections.singletonList(ImportTargetResultStatus.SAVED),
            Collections.singletonList(ImportTargetResultStatus.SAVE_FAILED),
            Collections.singletonList(ImportTargetResultStatus.ABORTED),
            Collections.singletonList(ImportTargetResultStatus.ABORTED),
            Collections.singletonList(ImportTargetResultStatus.ABORTED)),
        getStatuses(result));
    verify(dao, times(2))
        .get(any(), any(), any(Key.class), any(Key.class), eq(distributedTransaction));
    verify(dao, times(2))
        .put(any(), any(), any(Key.class), any(Key.class), anyList(), eq(distributedTransaction));
    verify(distributedTransaction).abort();
    verify(distributedTransaction, never()).commit();
  }

  @Test
  void process_withGetFailingInLastRow_shouldNotAbortAnyRow() throws Exception {
    // Arrange
    ImportProcessor processor = createSingleTableImportProcessor();
    lenient()
        .when(
            dao.get(
                eq(UnitTestUtils.TEST_NAMESPACE),
                eq(UnitTestUtils.TEST_TABLE_NAME),
                eq(UnitTestUtils.getPartitionKey(5)),
                any(Key.class),
                eq(distributedTransaction)))
        .thenThrow(new ScalarDbDaoException("get failed", new RuntimeException()));

    // Act
    processor.process(5, 5, createJsonLinesReader(createSourceRecords(5)));

    // Assert
    ImportTransactionBatchResult result = captureTransactionBatchResult();
    assertFalse(result.isSuccess());
    assertEquals(
        Arrays.asList(
            Collections.singletonList(ImportTargetResultStatus.SAVED),
            Collections.singletonList(ImportTargetResultStatus.SAVED),
            Collections.singletonList(ImportTargetResultStatus.SAVED),
            Collections.singletonList(ImportTargetResultStatus.SAVED),
            Collections.singletonList(ImportTargetResultStatus.RETRIEVAL_FAILED)),
        getStatuses(result));
    verify(distributedTransaction).abort();
  }

  @Test
  void process_withValidationFailingInSecondRow_shouldProcessRemainingRows() throws Exception {
    // Arrange
    ImportProcessor processor = createSingleTableImportProcessor();
    List<ObjectNode> sourceRecords = createSourceRecords(5);
    sourceRecords.get(1).remove(UnitTestUtils.TEST_COLUMN_1_PK);

    // Act
    processor.process(5, 5, createJsonLinesReader(sourceRecords));

    // Assert
    ImportTransactionBatchResult result = captureTransactionBatchResult();
    assertFalse(result.isSuccess());
    assertEquals(
        Arrays.asList(
            Collections.singletonList(ImportTargetResultStatus.SAVED),
            Collections.singletonList(ImportTargetResultStatus.VALIDATION_FAILED),
            Collections.singletonList(ImportTargetResultStatus.SAVED),
            Collections.singletonList(ImportTargetResultStatus.SAVED),
            Collections.singletonList(ImportTargetResultStatus.SAVED)),
        getStatuses(result));
    verify(dao, times(4))
        .put(any(), any(), any(Key.class), any(Key.class), anyList(), eq(distributedTransaction));
    verify(distributedTransaction).abort();
  }

  @Test
  void process_withGetFailingInFirstTransactionBatch_shouldProcessRowsOfNextTransactionBatch()
      throws Exception {
    // Arrange
    ImportProcessor processor = createSingleTableImportProcessor();
    lenient()
        .when(
            dao.get(
                eq(UnitTestUtils.TEST_NAMESPACE),
                eq(UnitTestUtils.TEST_TABLE_NAME),
                eq(UnitTestUtils.getPartitionKey(1)),
                any(Key.class),
                eq(distributedTransaction)))
        .thenThrow(new ScalarDbDaoException("get failed", new RuntimeException()));

    // Act
    // The four rows are split into two transaction batches of two rows each
    processor.process(4, 2, createJsonLinesReader(createSourceRecords(4)));

    // Assert
    ArgumentCaptor<ImportTransactionBatchResult> resultCaptor =
        ArgumentCaptor.forClass(ImportTransactionBatchResult.class);
    verify(eventListener, times(2)).onTransactionBatchCompleted(resultCaptor.capture());
    ImportTransactionBatchResult firstResult = resultCaptor.getAllValues().get(0);
    ImportTransactionBatchResult secondResult = resultCaptor.getAllValues().get(1);

    assertEquals(0, firstResult.getTransactionBatchId());
    assertFalse(firstResult.isSuccess());
    assertEquals(
        Arrays.asList(
            Collections.singletonList(ImportTargetResultStatus.RETRIEVAL_FAILED),
            Collections.singletonList(ImportTargetResultStatus.ABORTED)),
        getStatuses(firstResult));

    // The failure in the first transaction batch doesn't abort the rows of the second one
    assertEquals(1, secondResult.getTransactionBatchId());
    assertTrue(secondResult.isSuccess());
    assertEquals(
        Collections.nCopies(2, Collections.singletonList(ImportTargetResultStatus.SAVED)),
        getStatuses(secondResult));
    verify(dao, times(3))
        .get(any(), any(), any(Key.class), any(Key.class), eq(distributedTransaction));
    verify(dao, times(2))
        .put(any(), any(), any(Key.class), any(Key.class), anyList(), eq(distributedTransaction));
    verify(distributedTransaction).abort();
    verify(distributedTransaction).commit();
  }

  @Test
  void process_withMultipleTablesAndPutFailingInSecondRow_shouldLogAllRowsToFailureLogFile(
      @TempDir Path tempDir) throws Exception {
    // Arrange
    String anotherTable = "another_table";
    TableColumnDataTypes tableColumnDataTypes = new TableColumnDataTypes();
    for (String table : Arrays.asList(UnitTestUtils.TEST_TABLE_NAME, anotherTable)) {
      String tableLookupKey =
          TableMetadataUtil.getTableLookupKey(UnitTestUtils.TEST_NAMESPACE, table);
      TableMetadata tableMetadata = UnitTestUtils.createTestTableMetadata();
      tableMetadataByTableName.put(tableLookupKey, tableMetadata);
      tableMetadata
          .getColumnDataTypes()
          .forEach(
              (columnName, dataType) ->
                  tableColumnDataTypes.addColumnDataType(tableLookupKey, columnName, dataType));
    }
    when(importOptions.getControlFile())
        .thenReturn(
            new ControlFile(
                Arrays.asList(
                    new ControlFileTable(
                        UnitTestUtils.TEST_NAMESPACE, UnitTestUtils.TEST_TABLE_NAME),
                    new ControlFileTable(UnitTestUtils.TEST_NAMESPACE, anotherTable))));
    ImportProcessor processor = createImportProcessor(tableColumnDataTypes);
    lenient()
        .doThrow(new ScalarDbDaoException("put failed", new RuntimeException()))
        .when(dao)
        .put(
            eq(UnitTestUtils.TEST_NAMESPACE),
            eq(UnitTestUtils.TEST_TABLE_NAME),
            eq(UnitTestUtils.getPartitionKey(2)),
            any(Key.class),
            anyList(),
            eq(distributedTransaction));

    ImportLoggerConfig importLoggerConfig =
        ImportLoggerConfig.builder()
            .logDirectoryPath(tempDir.toString() + "/")
            .isLogRawSourceRecordsEnabled(false)
            .isLogSuccessRecordsEnabled(false)
            .build();
    processor.addListener(
        new SingleFileImportLogger(
            importLoggerConfig, new DefaultLogWriterFactory(importLoggerConfig)));

    // Act
    processor.process(3, 3, createJsonLinesReader(createSourceRecords(3)));

    // Assert
    ImportTransactionBatchResult result = captureTransactionBatchResult();
    assertFalse(result.isSuccess());
    assertEquals(
        Arrays.asList(
            Arrays.asList(ImportTargetResultStatus.SAVED, ImportTargetResultStatus.SAVED),
            Arrays.asList(ImportTargetResultStatus.SAVE_FAILED, ImportTargetResultStatus.ABORTED),
            Arrays.asList(ImportTargetResultStatus.ABORTED, ImportTargetResultStatus.ABORTED)),
        getStatuses(result));
    verify(distributedTransaction).abort();

    // In the failure log file, the targets saved in the aborted transaction are logged as aborted
    String logContent =
        new String(Files.readAllBytes(tempDir.resolve("failure.json")), StandardCharsets.UTF_8);
    JsonNode loggedBatchResults = new ObjectMapper().readTree(logContent);
    assertEquals(1, loggedBatchResults.size());
    List<List<String>> loggedStatuses = new ArrayList<>();
    for (JsonNode loggedRecord : loggedBatchResults.get(0).get("records")) {
      List<String> statuses = new ArrayList<>();
      for (JsonNode loggedTarget : loggedRecord.get("targets")) {
        statuses.add(loggedTarget.get("status").asText());
      }
      loggedStatuses.add(statuses);
    }
    assertEquals(
        Arrays.asList(
            Arrays.asList("ABORTED", "ABORTED"),
            Arrays.asList("SAVE_FAILED", "ABORTED"),
            Arrays.asList("ABORTED", "ABORTED")),
        loggedStatuses);
  }

  private ImportProcessor createSingleTableImportProcessor() throws TransactionException {
    when(importOptions.getNamespace()).thenReturn(UnitTestUtils.TEST_NAMESPACE);
    when(importOptions.getTableName()).thenReturn(UnitTestUtils.TEST_TABLE_NAME);
    return createImportProcessor(UnitTestUtils.getTableColumnData());
  }

  private ImportProcessor createImportProcessor(TableColumnDataTypes tableColumnDataTypes)
      throws TransactionException {
    when(importOptions.getImportMode()).thenReturn(ImportMode.UPSERT);
    when(params.getTransactionMode()).thenReturn(TransactionMode.CONSENSUS_COMMIT);
    when(params.getDao()).thenReturn(dao);
    when(params.getTableColumnDataTypes()).thenReturn(tableColumnDataTypes);
    when(params.getTableMetadataByTableName()).thenReturn(tableMetadataByTableName);
    when(params.getDistributedTransactionManager()).thenReturn(distributedTransactionManager);
    when(distributedTransactionManager.start()).thenReturn(distributedTransaction);

    ImportProcessor processor = new JsonLinesImportProcessor(params);
    processor.addListener(eventListener);
    return processor;
  }

  private List<ObjectNode> createSourceRecords(int count) {
    List<ObjectNode> sourceRecords = new ArrayList<>();
    for (int i = 1; i <= count; i++) {
      ObjectNode sourceRecord = UnitTestUtils.getOutputDataWithoutMetadata();
      sourceRecord.put(UnitTestUtils.TEST_COLUMN_1_PK, i);
      sourceRecords.add(sourceRecord);
    }
    return sourceRecords;
  }

  private BufferedReader createJsonLinesReader(List<ObjectNode> sourceRecords) {
    return new BufferedReader(
        new StringReader(
            sourceRecords.stream().map(ObjectNode::toString).collect(Collectors.joining("\n"))));
  }

  private ImportTransactionBatchResult captureTransactionBatchResult() {
    ArgumentCaptor<ImportTransactionBatchResult> resultCaptor =
        ArgumentCaptor.forClass(ImportTransactionBatchResult.class);
    verify(eventListener).onTransactionBatchCompleted(resultCaptor.capture());
    return resultCaptor.getValue();
  }

  private List<List<ImportTargetResultStatus>> getStatuses(ImportTransactionBatchResult result) {
    List<List<ImportTargetResultStatus>> statuses = new ArrayList<>();
    for (ImportTaskResult record : result.getRecords()) {
      statuses.add(
          record.getTargets().stream()
              .map(ImportTargetResult::getStatus)
              .collect(Collectors.toList()));
    }
    return statuses;
  }

  /**
   * A simple implementation of ImportProcessor for testing purposes. This class is used to test the
   * thread executor behavior in ImportProcessor.
   */
  static class TestImportProcessor extends ImportProcessor {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    // Tracking for testing
    @Getter private final AtomicInteger processedChunksCount = new AtomicInteger(0);

    @Getter private final AtomicInteger maxConcurrentThreads = new AtomicInteger(0);

    private final AtomicInteger currentConcurrentThreads = new AtomicInteger(0);

    private final AtomicBoolean simulateInterruption = new AtomicBoolean(false);

    @Setter private CountDownLatch processingLatch;

    @Setter private long processingDelayMs = 0;

    public TestImportProcessor(ImportProcessorParams params) {
      super(params);
      // Add our tracking listener
      addTrackingListener();
    }

    /** Sets whether to simulate an interruption during processing. */
    public void setSimulateInterruption(boolean value) {
      this.simulateInterruption.set(value);
    }

    @Override
    protected void readDataChunks(
        BufferedReader reader, int dataChunkSize, BlockingQueue<ImportDataChunk> dataChunkQueue) {
      try {
        List<ImportRow> rows = new ArrayList<>();
        String line;
        int rowNumber = 0;

        while ((line = reader.readLine()) != null) {
          if (!line.trim().isEmpty()) {
            // Create a simple JsonNode from the line
            JsonNode jsonNode = OBJECT_MAPPER.readTree("{\"data\":\"" + line + "\"}");
            rows.add(new ImportRow(rowNumber++, jsonNode));

            if (rows.size() >= dataChunkSize) {
              ImportDataChunk dataChunk =
                  ImportDataChunk.builder()
                      .dataChunkId(rowNumber / dataChunkSize)
                      .sourceData(rows)
                      .build();
              dataChunkQueue.put(dataChunk);
              rows = new ArrayList<>();

              // Simulate interruption if requested (in the reader thread)
              if (simulateInterruption.get()) {
                Thread.currentThread().interrupt();
                throw new InterruptedException("Simulated interruption in reader");
              }
            }
          }
        }

        // Add any remaining rows
        if (!rows.isEmpty()) {
          ImportDataChunk dataChunk =
              ImportDataChunk.builder()
                  .dataChunkId(rowNumber / dataChunkSize + 1)
                  .sourceData(rows)
                  .build();
          dataChunkQueue.put(dataChunk);
        }
      } catch (IOException | InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException("Error reading data chunks", e);
      }
    }

    // Add a tracking listener to monitor thread behavior
    private void addTrackingListener() {
      super.addListener(
          new ImportEventListener() {
            @Override
            public void onDataChunkStarted(ImportDataChunkStatus status) {
              // Track concurrent threads
              int current = currentConcurrentThreads.incrementAndGet();
              maxConcurrentThreads.set(Math.max(current, maxConcurrentThreads.get()));

              // Add processing delay if specified
              if (processingDelayMs > 0) {
                try {
                  Thread.sleep(processingDelayMs);
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              }

              // Wait on latch if provided
              if (processingLatch != null) {
                try {
                  processingLatch.await(100, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              }

              // Simulate interruption if requested (in worker threads)
              if (simulateInterruption.get()) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Simulated interruption in worker");
              }
            }

            @Override
            public void onDataChunkCompleted(ImportDataChunkStatus status) {
              processedChunksCount.incrementAndGet();
              currentConcurrentThreads.decrementAndGet();
            }

            @Override
            public void onAllDataChunksCompleted() {
              // No action needed
            }

            @Override
            public void onTransactionBatchStarted(ImportTransactionBatchStatus batchStatus) {
              // No action needed
            }

            @Override
            public void onTransactionBatchCompleted(ImportTransactionBatchResult batchResult) {
              // No action needed
            }

            @Override
            public void onTaskComplete(ImportTaskResult taskResult) {
              // No action needed
            }
          });
    }
  }
}

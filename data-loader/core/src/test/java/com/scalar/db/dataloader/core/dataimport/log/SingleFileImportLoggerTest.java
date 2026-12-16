package com.scalar.db.dataloader.core.dataimport.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.scalar.db.dataloader.core.Constants;
import com.scalar.db.dataloader.core.DataLoaderObjectMapper;
import com.scalar.db.dataloader.core.dataimport.datachunk.ImportDataChunkStatus;
import com.scalar.db.dataloader.core.dataimport.log.writer.DefaultLogWriterFactory;
import com.scalar.db.dataloader.core.dataimport.log.writer.LogWriterFactory;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTargetResult;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTargetResultStatus;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTaskResult;
import com.scalar.db.dataloader.core.dataimport.transactionbatch.ImportTransactionBatchResult;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class SingleFileImportLoggerTest {

  private static final Logger logger = LoggerFactory.getLogger(SingleFileImportLoggerTest.class);
  private static final DataLoaderObjectMapper OBJECT_MAPPER = new DataLoaderObjectMapper();

  @TempDir Path tempDir;

  private LogWriterFactory logWriterFactory;

  @BeforeEach
  void setUp() {
    ImportLoggerConfig importLoggerConfig =
        ImportLoggerConfig.builder()
            .prettyPrint(false)
            .isLogSuccessRecordsEnabled(false)
            .isLogRawSourceRecordsEnabled(false)
            .logDirectoryPath("path")
            .build();
    logWriterFactory = new DefaultLogWriterFactory(importLoggerConfig);
  }

  @AfterEach
  void tearDown() throws IOException {
    cleanUpTempDir();
  }

  private void cleanUpTempDir() throws IOException {
    try (Stream<Path> paths = Files.list(tempDir)) {
      paths.forEach(this::deleteFile);
    }
  }

  private void deleteFile(Path file) {
    try {
      Files.deleteIfExists(file);
    } catch (IOException e) {
      logger.error("Failed to delete file: {}", file, e);
    }
  }

  @Test
  void onTransactionBatchCompleted_NoErrors_ShouldWriteToSuccessLogFile() throws IOException {
    testTransactionBatchCompleted(true, true);
  }

  @Test
  void onTransactionBatchCompleted_HasErrors_ShouldWriteToFailureLogFile() throws IOException {
    testTransactionBatchCompleted(false, true);
  }

  private void testTransactionBatchCompleted(boolean success, boolean logSuccessRecords)
      throws IOException {
    // Arrange
    ImportLoggerConfig config =
        ImportLoggerConfig.builder()
            .logDirectoryPath(tempDir.toString() + "/")
            .isLogRawSourceRecordsEnabled(true)
            .isLogSuccessRecordsEnabled(logSuccessRecords)
            .build();
    SingleFileImportLogger importLogger = new SingleFileImportLogger(config, logWriterFactory);

    List<ImportTransactionBatchResult> batchResults = createBatchResults(1, success);

    // Act
    for (ImportTransactionBatchResult batchResult : batchResults) {
      importLogger.onTransactionBatchCompleted(batchResult);
      importLogger.onDataChunkCompleted(
          ImportDataChunkStatus.builder().dataChunkId(batchResult.getDataChunkId()).build());
    }
    importLogger.onAllDataChunksCompleted();

    // Assert
    assertTransactionBatchResults(batchResults, success, logSuccessRecords);
  }

  private List<ImportTransactionBatchResult> createBatchResults(int count, boolean success) {
    List<ImportTransactionBatchResult> batchResults = new ArrayList<>();

    for (int i = 1; i <= count; i++) {
      List<ImportTaskResult> records =
          Collections.singletonList(
              ImportTaskResult.builder()
                  .rowNumber(i)
                  .rawRecord(OBJECT_MAPPER.createObjectNode())
                  .targets(Collections.emptyList())
                  .build());
      ImportTransactionBatchResult result =
          ImportTransactionBatchResult.builder()
              .dataChunkId(i)
              .transactionBatchId(1)
              .records(records)
              .success(success)
              .build();
      batchResults.add(result);
    }

    return batchResults;
  }

  private void assertTransactionBatchResults(
      List<ImportTransactionBatchResult> batchResults, boolean success, boolean logSuccessRecords)
      throws IOException {
    DataLoaderObjectMapper objectMapper = new DataLoaderObjectMapper();

    // Single file log mode
    Path logFileName =
        tempDir.resolve(
            success
                ? SingleFileImportLogger.SUCCESS_LOG_FILE_NAME
                : SingleFileImportLogger.FAILURE_LOG_FILE_NAME);
    if (logSuccessRecords || !success) {
      assertTrue(Files.exists(logFileName), "Log file should exist");

      String logContent = new String(Files.readAllBytes(logFileName), StandardCharsets.UTF_8);

      List<ImportTransactionBatchResult> logEntries =
          objectMapper.readValue(
              logContent, new TypeReference<List<ImportTransactionBatchResult>>() {});

      assertEquals(
          batchResults.size(),
          logEntries.size(),
          "Number of log entries should match the number of batch results");

      for (int i = 0; i < batchResults.size(); i++) {
        assertTransactionBatchResult(batchResults.get(i), logEntries.get(i));
      }
    } else {
      assertFalse(Files.exists(logFileName), "Log file should not exist");
    }
  }

  @Test
  void onTransactionBatchCompleted_HasErrors_ShouldWriteToFailureLogFileWithoutRawRecord()
      throws IOException {
    testTransactionBatchCompletedForRawRecords(false);
  }

  @Test
  void onTransactionBatchCompleted_HasErrors_ShouldWriteToFailureLogFileWithRawRecord()
      throws IOException {
    testTransactionBatchCompletedForRawRecords(true);
  }

  private void testTransactionBatchCompletedForRawRecords(boolean logRawRecords)
      throws IOException {
    // Arrange
    ImportLoggerConfig config =
        ImportLoggerConfig.builder()
            .logDirectoryPath(tempDir.toString() + "/")
            .isLogRawSourceRecordsEnabled(logRawRecords)
            .isLogSuccessRecordsEnabled(false)
            .build();
    SingleFileImportLogger importLogger = new SingleFileImportLogger(config, logWriterFactory);

    List<ImportTransactionBatchResult> batchResults = createBatchResults(1, false);

    // Act
    for (ImportTransactionBatchResult batchResult : batchResults) {
      importLogger.onTransactionBatchCompleted(batchResult);
      importLogger.onDataChunkCompleted(
          ImportDataChunkStatus.builder().dataChunkId(batchResult.getDataChunkId()).build());
    }
    importLogger.onAllDataChunksCompleted();

    // Assert
    assertTransactionBatchResultsForRawRecords(logRawRecords);
  }

  private void assertTransactionBatchResultsForRawRecords(boolean logRawRecord) throws IOException {
    DataLoaderObjectMapper objectMapper = new DataLoaderObjectMapper();

    Path logFileName = tempDir.resolve(SingleFileImportLogger.FAILURE_LOG_FILE_NAME);
    assertTrue(Files.exists(logFileName), "Log file should exist");
    String logContent = new String(Files.readAllBytes(logFileName), StandardCharsets.UTF_8);
    List<ImportTransactionBatchResult> logEntries =
        objectMapper.readValue(
            logContent, new TypeReference<List<ImportTransactionBatchResult>>() {});
    ImportTaskResult importTaskResult = logEntries.get(0).getRecords().get(0);
    if (logRawRecord) {
      assertEquals(OBJECT_MAPPER.createObjectNode(), importTaskResult.getRawRecord());
    } else {
      assertNull(importTaskResult.getRawRecord());
    }
  }

  @Test
  void onTransactionBatchCompleted_HasErrorsWithSavedTargetInUnmodifiableList_ShouldLogItAsAborted()
      throws IOException {
    // Arrange
    ImportLoggerConfig config =
        ImportLoggerConfig.builder()
            .logDirectoryPath(tempDir.toString() + "/")
            .isLogRawSourceRecordsEnabled(false)
            .isLogSuccessRecordsEnabled(false)
            .build();
    SingleFileImportLogger importLogger = new SingleFileImportLogger(config, logWriterFactory);

    // A record imported into multiple tables holds its targets in an unmodifiable list
    ImportTargetResult savedTarget =
        ImportTargetResult.builder()
            .namespace("ns")
            .tableName("table1")
            .status(ImportTargetResultStatus.SAVED)
            .build();
    ImportTargetResult failedTarget =
        ImportTargetResult.builder()
            .namespace("ns")
            .tableName("table2")
            .status(ImportTargetResultStatus.SAVE_FAILED)
            .errors(Collections.singletonList("error"))
            .build();
    List<ImportTargetResult> targets =
        Collections.unmodifiableList(Arrays.asList(savedTarget, failedTarget));
    ImportTransactionBatchResult batchResult =
        ImportTransactionBatchResult.builder()
            .dataChunkId(1)
            .transactionBatchId(1)
            .records(
                Collections.singletonList(
                    ImportTaskResult.builder().rowNumber(1).targets(targets).build()))
            .success(false)
            .build();

    // Act
    importLogger.onTransactionBatchCompleted(batchResult);
    importLogger.onDataChunkCompleted(ImportDataChunkStatus.builder().dataChunkId(1).build());
    importLogger.onAllDataChunksCompleted();

    // Assert
    Path logFileName = tempDir.resolve(SingleFileImportLogger.FAILURE_LOG_FILE_NAME);
    String logContent = new String(Files.readAllBytes(logFileName), StandardCharsets.UTF_8);
    JsonNode loggedTargets =
        OBJECT_MAPPER.readTree(logContent).get(0).get("records").get(0).get("targets");
    assertEquals(2, loggedTargets.size());
    assertEquals(
        ImportTargetResultStatus.ABORTED.name(), loggedTargets.get(0).get("status").asText());
    assertEquals(
        Constants.ABORT_TRANSACTION_STATUS, loggedTargets.get(0).get("errors").get(0).asText());
    assertEquals(
        ImportTargetResultStatus.SAVE_FAILED.name(), loggedTargets.get(1).get("status").asText());
  }

  private void assertTransactionBatchResult(
      ImportTransactionBatchResult expected, ImportTransactionBatchResult actual) {
    assertEquals(expected.getDataChunkId(), actual.getDataChunkId(), "Data chunk ID should match");
    assertEquals(
        expected.getTransactionBatchId(),
        actual.getTransactionBatchId(),
        "Transaction batch ID should match");
    assertEquals(
        expected.getTransactionId(), actual.getTransactionId(), "Transaction ID should match");
    assertEquals(expected.isSuccess(), actual.isSuccess(), "Success status should match");

    List<ImportTaskResult> expectedRecords = expected.getRecords();
    List<ImportTaskResult> actualRecords = actual.getRecords();
    assertEquals(expectedRecords.size(), actualRecords.size(), "Number of records should match");
    for (int j = 0; j < expectedRecords.size(); j++) {
      ImportTaskResult expectedRecord = expectedRecords.get(j);
      ImportTaskResult actualRecord = actualRecords.get(j);
      assertEquals(
          expectedRecord.getRowNumber(), actualRecord.getRowNumber(), "Row number should match");
      assertEquals(
          expectedRecord.getRawRecord(), actualRecord.getRawRecord(), "Raw record should match");
      assertEquals(expectedRecord.getTargets(), actualRecord.getTargets(), "Targets should match");
    }
  }

  @Test
  void onDataChunkCompleted_NoErrors_ShouldWriteToSummaryLogFile() throws IOException {
    testDataChunkCompleted(false);
  }

  @Test
  void onDataChunkCompleted_HasErrors_ShouldWriteToSummaryLogFile() throws IOException {
    testDataChunkCompleted(true);
  }

  private void testDataChunkCompleted(boolean hasErrors) throws IOException {
    ImportLoggerConfig config =
        ImportLoggerConfig.builder()
            .logDirectoryPath(tempDir.toString() + "/")
            .isLogRawSourceRecordsEnabled(true)
            .isLogSuccessRecordsEnabled(true)
            .build();
    SingleFileImportLogger importLogger = new SingleFileImportLogger(config, logWriterFactory);

    List<ImportDataChunkStatus> dataChunkStatuses =
        Stream.of(1, 2)
            .map(id -> createDataChunkStatus(id, hasErrors))
            .collect(Collectors.toList());

    dataChunkStatuses.forEach(importLogger::onDataChunkCompleted);
    importLogger.onAllDataChunksCompleted();

    assertDataChunkStatusLog(SingleFileImportLogger.SUMMARY_LOG_FILE_NAME, dataChunkStatuses);
  }

  private ImportDataChunkStatus createDataChunkStatus(int dataChunkId, boolean hasErrors) {
    return ImportDataChunkStatus.builder()
        .dataChunkId(dataChunkId)
        .startTime(Instant.now())
        .endTime(Instant.now())
        .totalRecords(100)
        .successCount(hasErrors ? 90 : 100)
        .failureCount(hasErrors ? 10 : 0)
        .batchCount(5)
        .totalDurationInMilliSeconds(1000)
        .build();
  }

  private void assertDataChunkStatusLog(
      String logFilePattern, List<ImportDataChunkStatus> dataChunkStatuses) throws IOException {
    assertSingleFileLog(tempDir, logFilePattern, dataChunkStatuses);
  }

  private void assertSingleFileLog(
      Path tempDir, String logFileName, List<ImportDataChunkStatus> dataChunkStatuses)
      throws IOException {
    Path summaryLogFile = tempDir.resolve(logFileName);
    assertTrue(Files.exists(summaryLogFile));

    String logContent = new String(Files.readAllBytes(summaryLogFile), StandardCharsets.UTF_8);
    DataLoaderObjectMapper objectMapper = new DataLoaderObjectMapper();
    List<ImportDataChunkStatus> logEntries =
        objectMapper.readValue(logContent, new TypeReference<List<ImportDataChunkStatus>>() {});

    assertEquals(dataChunkStatuses.size(), logEntries.size());
    for (int i = 0; i < dataChunkStatuses.size(); i++) {
      assertDataChunkStatusEquals(dataChunkStatuses.get(i), logEntries.get(i));
    }
  }

  private void assertDataChunkStatusEquals(
      ImportDataChunkStatus expected, ImportDataChunkStatus actual) {
    assertEquals(expected.getDataChunkId(), actual.getDataChunkId());
    assertEquals(expected.getStartTime(), actual.getStartTime());
    assertEquals(expected.getEndTime(), actual.getEndTime());
    assertEquals(expected.getTotalRecords(), actual.getTotalRecords());
    assertEquals(expected.getSuccessCount(), actual.getSuccessCount());
    assertEquals(expected.getFailureCount(), actual.getFailureCount());
    assertEquals(expected.getBatchCount(), actual.getBatchCount());
    assertEquals(
        expected.getTotalDurationInMilliSeconds(), actual.getTotalDurationInMilliSeconds());
  }
}

package com.scalar.db.dataloader.core.dataimport.task;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.scalar.db.api.DistributedTransaction;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.dataloader.core.Constants;
import com.scalar.db.dataloader.core.DataLoaderObjectMapper;
import com.scalar.db.dataloader.core.UnitTestUtils;
import com.scalar.db.dataloader.core.dataimport.ImportMode;
import com.scalar.db.dataloader.core.dataimport.ImportOptions;
import com.scalar.db.dataloader.core.dataimport.controlfile.ControlFile;
import com.scalar.db.dataloader.core.dataimport.controlfile.ControlFileTable;
import com.scalar.db.dataloader.core.dataimport.controlfile.ControlFileTableFieldMapping;
import com.scalar.db.dataloader.core.dataimport.dao.ScalarDbDao;
import com.scalar.db.dataloader.core.dataimport.dao.ScalarDbDaoException;
import com.scalar.db.dataloader.core.dataimport.processor.TableColumnDataTypes;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTargetResult;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTargetResultStatus;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTaskResult;
import com.scalar.db.dataloader.core.util.TableMetadataUtil;
import com.scalar.db.io.Key;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class ImportTransactionalTaskTest {

  private static final String NAMESPACE = UnitTestUtils.TEST_NAMESPACE;
  private static final String TABLE = UnitTestUtils.TEST_TABLE_NAME;
  private static final String ANOTHER_TABLE = "another_table";

  @Mock private ScalarDbDao dao;
  @Mock private DistributedTransaction transaction;

  private AtomicBoolean transactionFailed;

  @BeforeEach
  void setUp() {
    transactionFailed = new AtomicBoolean();
  }

  @Test
  void execute_withAllDataOperationsSucceeding_shouldReturnSavedWithoutMarkingTransactionAsFailed()
      throws ScalarDbDaoException {
    // Arrange
    ImportTransactionalTask task =
        createTask(singleTableImportOptions(), UnitTestUtils.getOutputDataWithoutMetadata());

    // Act
    ImportTaskResult result = task.execute();

    // Assert
    assertEquals(Collections.singletonList(ImportTargetResultStatus.SAVED), getStatuses(result));
    assertFalse(transactionFailed.get());
    verify(dao).get(eq(NAMESPACE), eq(TABLE), any(Key.class), any(Key.class), eq(transaction));
    verify(dao)
        .put(eq(NAMESPACE), eq(TABLE), any(Key.class), any(Key.class), anyList(), eq(transaction));
  }

  @Test
  void execute_withGetFailing_shouldReturnRetrievalFailedAndMarkTransactionAsFailed()
      throws ScalarDbDaoException {
    // Arrange
    when(dao.get(eq(NAMESPACE), eq(TABLE), any(Key.class), any(Key.class), eq(transaction)))
        .thenThrow(new ScalarDbDaoException("get failed", new RuntimeException()));
    ImportTransactionalTask task =
        createTask(singleTableImportOptions(), UnitTestUtils.getOutputDataWithoutMetadata());

    // Act
    ImportTaskResult result = task.execute();

    // Assert
    assertEquals(
        Collections.singletonList(ImportTargetResultStatus.RETRIEVAL_FAILED), getStatuses(result));
    assertTrue(transactionFailed.get());
    verify(dao, never())
        .put(any(), any(), any(Key.class), any(Key.class), anyList(), eq(transaction));
  }

  @Test
  void execute_withPutFailing_shouldReturnSaveFailedAndMarkTransactionAsFailed()
      throws ScalarDbDaoException {
    // Arrange
    doThrow(new ScalarDbDaoException("put failed", new RuntimeException()))
        .when(dao)
        .put(eq(NAMESPACE), eq(TABLE), any(Key.class), any(Key.class), anyList(), eq(transaction));
    ImportTransactionalTask task =
        createTask(singleTableImportOptions(), UnitTestUtils.getOutputDataWithoutMetadata());

    // Act
    ImportTaskResult result = task.execute();

    // Assert
    assertEquals(
        Collections.singletonList(ImportTargetResultStatus.SAVE_FAILED), getStatuses(result));
    assertTrue(transactionFailed.get());
  }

  @Test
  void execute_withTransactionAlreadyFailed_shouldReturnAbortedWithoutValidationOrDataOperations() {
    // Arrange
    transactionFailed.set(true);
    // The source record has no key columns, so it would fail the validation
    ImportTransactionalTask task =
        createTask(singleTableImportOptions(), new DataLoaderObjectMapper().createObjectNode());

    // Act
    ImportTaskResult result = task.execute();

    // Assert
    assertEquals(1, result.getTargets().size());
    ImportTargetResult target = result.getTargets().get(0);
    assertEquals(NAMESPACE, target.getNamespace());
    assertEquals(TABLE, target.getTableName());
    assertEquals(ImportTargetResultStatus.ABORTED, target.getStatus());
    assertEquals(Collections.singletonList(Constants.ABORT_TRANSACTION_STATUS), target.getErrors());
    // The source record is not included because logging raw records is disabled
    assertNull(target.getImportedRecord());
    verifyNoInteractions(dao, transaction);
  }

  @Test
  void execute_withValidationFailing_shouldNotMarkTransactionAsFailed() {
    // Arrange
    ImportTransactionalTask task =
        createTask(singleTableImportOptions(), new DataLoaderObjectMapper().createObjectNode());

    // Act
    ImportTaskResult result = task.execute();

    // Assert
    assertEquals(
        Collections.singletonList(ImportTargetResultStatus.VALIDATION_FAILED), getStatuses(result));
    assertFalse(transactionFailed.get());
    verifyNoInteractions(dao, transaction);
  }

  @Test
  void execute_withExistingDataInInsertMode_shouldNotMarkTransactionAsFailed()
      throws ScalarDbDaoException {
    // Arrange
    when(dao.get(eq(NAMESPACE), eq(TABLE), any(Key.class), any(Key.class), eq(transaction)))
        .thenReturn(UnitTestUtils.getResult(1));
    ImportOptions importOptions =
        ImportOptions.builder()
            .namespace(NAMESPACE)
            .tableName(TABLE)
            .importMode(ImportMode.INSERT)
            .build();
    ImportTransactionalTask task =
        createTask(importOptions, UnitTestUtils.getOutputDataWithoutMetadata());

    // Act
    ImportTaskResult result = task.execute();

    // Assert
    assertEquals(
        Collections.singletonList(ImportTargetResultStatus.DATA_ALREADY_EXISTS),
        getStatuses(result));
    assertFalse(transactionFailed.get());
  }

  @Test
  void execute_withPutFailingForFirstTable_shouldReturnAbortedForSecondTable()
      throws ScalarDbDaoException {
    // Arrange
    doThrow(new ScalarDbDaoException("put failed", new RuntimeException()))
        .when(dao)
        .put(eq(NAMESPACE), eq(TABLE), any(Key.class), any(Key.class), anyList(), eq(transaction));
    ImportTransactionalTask task =
        createTask(multiTableImportOptions(false), UnitTestUtils.getOutputDataWithoutMetadata());

    // Act
    ImportTaskResult result = task.execute();

    // Assert
    assertEquals(
        Arrays.asList(ImportTargetResultStatus.SAVE_FAILED, ImportTargetResultStatus.ABORTED),
        getStatuses(result));
    assertEquals(ANOTHER_TABLE, result.getTargets().get(1).getTableName());
    verify(dao, never())
        .get(eq(NAMESPACE), eq(ANOTHER_TABLE), any(Key.class), any(Key.class), eq(transaction));
    verify(dao, never())
        .put(
            eq(NAMESPACE),
            eq(ANOTHER_TABLE),
            any(Key.class),
            any(Key.class),
            anyList(),
            eq(transaction));
  }

  @Test
  void execute_withTransactionAlreadyFailedAndMultipleTables_shouldReturnAbortedForAllTables() {
    // Arrange
    transactionFailed.set(true);
    ObjectNode sourceRecord = UnitTestUtils.getOutputDataWithoutMetadata();
    ImportTransactionalTask task = createTask(multiTableImportOptions(true), sourceRecord);

    // Act
    ImportTaskResult result = task.execute();

    // Assert
    assertEquals(
        Arrays.asList(ImportTargetResultStatus.ABORTED, ImportTargetResultStatus.ABORTED),
        getStatuses(result));
    assertEquals(TABLE, result.getTargets().get(0).getTableName());
    assertEquals(ANOTHER_TABLE, result.getTargets().get(1).getTableName());
    for (ImportTargetResult target : result.getTargets()) {
      assertEquals(
          Collections.singletonList(Constants.ABORT_TRANSACTION_STATUS), target.getErrors());
      assertEquals(sourceRecord, target.getImportedRecord());
    }
    verifyNoInteractions(dao, transaction);
  }

  @Test
  void
      execute_withTransactionAlreadyFailedAndMissingMappedFieldInMultipleTables_shouldReturnAbortedWithoutValidation() {
    // Arrange
    transactionFailed.set(true);
    // The source record has neither the source field nor the target column of the mappings, so it
    // would fail the validation of the mappings
    List<ControlFileTableFieldMapping> mappings =
        Collections.singletonList(
            new ControlFileTableFieldMapping("missing_field", "missing_column"));
    ControlFile controlFile =
        new ControlFile(
            Arrays.asList(
                new ControlFileTable(NAMESPACE, TABLE, mappings),
                new ControlFileTable(NAMESPACE, ANOTHER_TABLE, mappings)));
    ImportTransactionalTask task =
        createTask(
            ImportOptions.builder().controlFile(controlFile).build(),
            UnitTestUtils.getOutputDataWithoutMetadata());

    // Act
    ImportTaskResult result = task.execute();

    // Assert
    assertEquals(
        Arrays.asList(ImportTargetResultStatus.ABORTED, ImportTargetResultStatus.ABORTED),
        getStatuses(result));
    verifyNoInteractions(dao, transaction);
  }

  private ImportOptions singleTableImportOptions() {
    return ImportOptions.builder().namespace(NAMESPACE).tableName(TABLE).build();
  }

  private ImportOptions multiTableImportOptions(boolean logRawRecord) {
    ControlFile controlFile =
        new ControlFile(
            Arrays.asList(
                new ControlFileTable(NAMESPACE, TABLE),
                new ControlFileTable(NAMESPACE, ANOTHER_TABLE)));
    return ImportOptions.builder().controlFile(controlFile).logRawRecord(logRawRecord).build();
  }

  private ImportTransactionalTask createTask(ImportOptions importOptions, ObjectNode sourceRecord) {
    Map<String, TableMetadata> tableMetadataByTableName = new HashMap<>();
    TableColumnDataTypes tableColumnDataTypes = new TableColumnDataTypes();
    for (String table : Arrays.asList(TABLE, ANOTHER_TABLE)) {
      String tableLookupKey = TableMetadataUtil.getTableLookupKey(NAMESPACE, table);
      TableMetadata tableMetadata = UnitTestUtils.createTestTableMetadata();
      tableMetadataByTableName.put(tableLookupKey, tableMetadata);
      tableMetadata
          .getColumnDataTypes()
          .forEach(
              (columnName, dataType) ->
                  tableColumnDataTypes.addColumnDataType(tableLookupKey, columnName, dataType));
    }
    ImportTaskParams params =
        ImportTaskParams.builder()
            .sourceRecord(sourceRecord)
            .dataChunkId(1)
            .rowNumber(1)
            .importOptions(importOptions)
            .tableMetadataByTableName(tableMetadataByTableName)
            .tableColumnDataTypes(tableColumnDataTypes)
            .dao(dao)
            .build();
    return new ImportTransactionalTask(params, transaction, transactionFailed);
  }

  private List<ImportTargetResultStatus> getStatuses(ImportTaskResult result) {
    List<ImportTargetResultStatus> statuses = new ArrayList<>();
    for (ImportTargetResult target : result.getTargets()) {
      statuses.add(target.getStatus());
    }
    return statuses;
  }
}

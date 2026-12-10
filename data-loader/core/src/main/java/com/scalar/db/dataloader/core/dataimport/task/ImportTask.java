package com.scalar.db.dataloader.core.dataimport.task;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.scalar.db.api.Result;
import com.scalar.db.api.TableMetadata;
import com.scalar.db.dataloader.core.Constants;
import com.scalar.db.dataloader.core.DataLoaderError;
import com.scalar.db.dataloader.core.dataimport.ImportMode;
import com.scalar.db.dataloader.core.dataimport.ImportOptions;
import com.scalar.db.dataloader.core.dataimport.controlfile.ControlFile;
import com.scalar.db.dataloader.core.dataimport.controlfile.ControlFileTable;
import com.scalar.db.dataloader.core.dataimport.controlfile.ControlFileTableFieldMapping;
import com.scalar.db.dataloader.core.dataimport.dao.ScalarDbDaoException;
import com.scalar.db.dataloader.core.dataimport.processor.TableColumnDataTypes;
import com.scalar.db.dataloader.core.dataimport.task.mapping.ImportDataMapping;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTargetResult;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTargetResultStatus;
import com.scalar.db.dataloader.core.dataimport.task.result.ImportTaskResult;
import com.scalar.db.dataloader.core.dataimport.task.validation.ImportSourceRecordValidationResult;
import com.scalar.db.dataloader.core.dataimport.task.validation.ImportSourceRecordValidator;
import com.scalar.db.dataloader.core.exception.Base64Exception;
import com.scalar.db.dataloader.core.exception.ColumnParsingException;
import com.scalar.db.dataloader.core.util.ColumnUtils;
import com.scalar.db.dataloader.core.util.KeyUtils;
import com.scalar.db.dataloader.core.util.TableMetadataUtil;
import com.scalar.db.io.Column;
import com.scalar.db.io.DataType;
import com.scalar.db.io.Key;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;

/**
 * Abstract base class for handling data import tasks into ScalarDB tables. This class provides
 * functionality to import data into single or multiple tables based on the provided import options
 * and control file configurations.
 */
@SuppressWarnings({"SameNameButDifferent"})
@RequiredArgsConstructor
public abstract class ImportTask {

  protected final ImportTaskParams params;

  /**
   * Executes the import task by importing data into one or more database tables. If a control file
   * is specified in the import options, performs a multi-table import. Otherwise, performs a single
   * table import.
   *
   * @return ImportTaskResult containing the results of the import operation including
   *     success/failure status and any error messages for each target table
   */
  public ImportTaskResult execute() {

    ObjectNode mutableSourceRecord = params.getSourceRecord().deepCopy();
    ImportOptions importOptions = params.getImportOptions();

    // Single table import
    if (importOptions.getControlFile() == null) {
      String tableLookupKey =
          TableMetadataUtil.getTableLookupKey(
              importOptions.getNamespace(), importOptions.getTableName());
      ImportTargetResult singleTargetResult =
          isAborted()
              ? createAbortedTargetResult(
                  importOptions.getNamespace(), importOptions.getTableName(), mutableSourceRecord)
              : importIntoSingleTable(
                  importOptions.getNamespace(),
                  importOptions.getTableName(),
                  params.getTableMetadataByTableName().get(tableLookupKey),
                  params.getTableColumnDataTypes().getColumnDataTypes(tableLookupKey),
                  null,
                  mutableSourceRecord);
      // Add the single target result to the list of targets and return the result
      return ImportTaskResult.builder()
          .rawRecord(params.getSourceRecord())
          .rowNumber(params.getRowNumber())
          .targets(new ArrayList<>(Collections.singletonList(singleTargetResult)))
          .build();
    }

    // Multi-table import
    List<ImportTargetResult> multiTargetResults =
        startMultiTableImportProcess(
            importOptions.getControlFile(),
            params.getTableMetadataByTableName(),
            params.getTableColumnDataTypes(),
            mutableSourceRecord);

    return ImportTaskResult.builder()
        .targets(multiTargetResults)
        .rawRecord(params.getSourceRecord())
        .rowNumber(params.getRowNumber())
        .build();
  }

  /**
   * Processes multi-table import based on the control file configuration. For each table specified
   * in the control file, validates the source data and performs the import operation.
   *
   * @param controlFile control file which maps source data columns to target table columns
   * @param tableMetadataByTableName map of table metadata indexed by table name
   * @param tableColumnDataTypes map of column data types indexed by table name
   * @param mutableSourceRecord source record data that can be modified during import
   * @return List of ImportTargetResult objects containing the results for each table import
   */
  private List<ImportTargetResult> startMultiTableImportProcess(
      ControlFile controlFile,
      Map<String, TableMetadata> tableMetadataByTableName,
      TableColumnDataTypes tableColumnDataTypes,
      ObjectNode mutableSourceRecord) {

    List<ImportTargetResult> targetResults = new ArrayList<>();

    // Import for every table mapping specified in the control file
    for (ControlFileTable controlFileTable : controlFile.getTables()) {
      if (isAborted()) {
        targetResults.add(
            createAbortedTargetResult(
                controlFileTable.getNamespace(), controlFileTable.getTable(), mutableSourceRecord));
        continue;
      }

      for (ControlFileTableFieldMapping mapping : controlFileTable.getMappings()) {
        if (!mutableSourceRecord.has(mapping.getSourceField())
            && !mutableSourceRecord.has(mapping.getTargetColumn())) {
          String errorMessage =
              DataLoaderError.MISSING_SOURCE_FIELD.buildMessage(
                  mapping.getSourceField(), controlFileTable.getTable());

          ImportTargetResult targetResult =
              ImportTargetResult.builder()
                  .namespace(controlFileTable.getNamespace())
                  .tableName(controlFileTable.getTable())
                  .errors(Collections.singletonList(errorMessage))
                  .status(ImportTargetResultStatus.VALIDATION_FAILED)
                  .build();
          return Collections.singletonList(targetResult);
        }
      }

      // Import into a single table
      String tableLookupKey = TableMetadataUtil.getTableLookupKey(controlFileTable);
      TableMetadata tableMetadata = tableMetadataByTableName.get(tableLookupKey);
      Map<String, DataType> dataTypesByColumns =
          tableColumnDataTypes.getColumnDataTypes(tableLookupKey);
      // Copied data to an object node data was overwritten by following operations and data check
      // fails when same object is referenced again in logic before
      ObjectNode copyNode = mutableSourceRecord.deepCopy();
      ImportTargetResult result =
          importIntoSingleTable(
              controlFileTable.getNamespace(),
              controlFileTable.getTable(),
              tableMetadata,
              dataTypesByColumns,
              controlFileTable,
              copyNode);
      targetResults.add(result);
    }
    // Wrapped in unmodifiable list to fix MixedMutabilityReturnType error-prone warning
    return Collections.unmodifiableList(targetResults);
  }

  /**
   * Imports data into a single table with validation and error handling. The method performs the
   * following steps: 1. Validates table metadata and source record 2. Creates partition and
   * clustering keys 3. Determines whether to insert or update based on existing data 4. Applies the
   * import operation according to specified import mode
   *
   * @param namespace database namespace name
   * @param table target table name
   * @param tableMetadata metadata describing the table structure
   * @param dataTypeByColumnName map of column names to their data types
   * @param controlFileTable optional control file table configuration for column mapping
   * @param mutableSourceRecord source record to be imported
   * @return ImportTargetResult containing the result of the import operation
   */
  private ImportTargetResult importIntoSingleTable(
      String namespace,
      String table,
      TableMetadata tableMetadata,
      Map<String, DataType> dataTypeByColumnName,
      ControlFileTable controlFileTable,
      ObjectNode mutableSourceRecord) {

    ImportOptions importOptions = params.getImportOptions();

    if (dataTypeByColumnName == null || tableMetadata == null) {
      return ImportTargetResult.builder()
          .namespace(namespace)
          .tableName(table)
          .status(ImportTargetResultStatus.VALIDATION_FAILED)
          .errors(Collections.singletonList(DataLoaderError.TABLE_METADATA_MISSING.buildMessage()))
          .importedRecord(getRecordForLogging(mutableSourceRecord))
          .build();
    }

    LinkedHashSet<String> partitionKeyNames = tableMetadata.getPartitionKeyNames();
    LinkedHashSet<String> clusteringKeyNames = tableMetadata.getClusteringKeyNames();
    LinkedHashSet<String> columnNames = tableMetadata.getColumnNames();

    applyDataMapping(controlFileTable, mutableSourceRecord);

    boolean checkForMissingColumns = shouldCheckForMissingColumns(importOptions);

    ImportSourceRecordValidationResult validationResult =
        validateSourceRecord(
            partitionKeyNames,
            clusteringKeyNames,
            columnNames,
            mutableSourceRecord,
            checkForMissingColumns,
            tableMetadata);

    if (!validationResult.isValid()) {
      return ImportTargetResult.builder()
          .namespace(namespace)
          .tableName(table)
          .status(ImportTargetResultStatus.VALIDATION_FAILED)
          .errors(validationResult.getErrorMessages())
          .importedRecord(getRecordForLogging(mutableSourceRecord))
          .build();
    }

    Optional<Key> optionalPartitionKey =
        KeyUtils.createPartitionKeyFromSource(
            partitionKeyNames, dataTypeByColumnName, mutableSourceRecord);
    if (!optionalPartitionKey.isPresent()) {
      return ImportTargetResult.builder()
          .namespace(namespace)
          .tableName(table)
          .status(ImportTargetResultStatus.VALIDATION_FAILED)
          .errors(
              Collections.singletonList(
                  DataLoaderError.COULD_NOT_FIND_PARTITION_KEY.buildMessage()))
          .importedRecord(getRecordForLogging(mutableSourceRecord))
          .build();
    }
    Optional<Key> optionalClusteringKey = Optional.empty();
    if (!clusteringKeyNames.isEmpty()) {
      optionalClusteringKey =
          KeyUtils.createClusteringKeyFromSource(
              clusteringKeyNames, dataTypeByColumnName, mutableSourceRecord);
      if (!optionalClusteringKey.isPresent()) {
        return ImportTargetResult.builder()
            .namespace(namespace)
            .tableName(table)
            .status(ImportTargetResultStatus.VALIDATION_FAILED)
            .errors(
                Collections.singletonList(
                    DataLoaderError.COULD_NOT_FIND_CLUSTERING_KEY.buildMessage()))
            .importedRecord(getRecordForLogging(mutableSourceRecord))
            .build();
      }
    }

    Optional<Result> optionalScalarDBResult;

    try {
      optionalScalarDBResult =
          getDataRecord(
              namespace, table, optionalPartitionKey.get(), optionalClusteringKey.orElse(null));
    } catch (ScalarDbDaoException e) {
      return ImportTargetResult.builder()
          .namespace(namespace)
          .tableName(table)
          .status(ImportTargetResultStatus.RETRIEVAL_FAILED)
          .errors(Collections.singletonList(e.getMessage()))
          .importedRecord(getRecordForLogging(mutableSourceRecord))
          .build();
    }
    ImportTaskAction importAction =
        optionalScalarDBResult.isPresent() ? ImportTaskAction.UPDATE : ImportTaskAction.INSERT;

    if (importAction == ImportTaskAction.INSERT
        && shouldRevalidateMissingColumns(importOptions, checkForMissingColumns)) {
      ImportSourceRecordValidationResult validationResultForMissingColumns =
          new ImportSourceRecordValidationResult();
      ImportSourceRecordValidator.checkMissingColumns(
          mutableSourceRecord, columnNames, validationResultForMissingColumns, tableMetadata);
      if (!validationResultForMissingColumns.isValid()) {
        return ImportTargetResult.builder()
            .namespace(namespace)
            .tableName(table)
            .status(ImportTargetResultStatus.MISSING_COLUMNS)
            .errors(
                Collections.singletonList(
                    DataLoaderError.UPSERT_INSERT_MISSING_COLUMNS.buildMessage()))
            .importedRecord(getRecordForLogging(mutableSourceRecord))
            .build();
      }
    }

    if (shouldFailForExistingData(importAction, importOptions)) {
      return ImportTargetResult.builder()
          .namespace(namespace)
          .tableName(table)
          .importedRecord(getRecordForLogging(mutableSourceRecord))
          .importAction(importAction)
          .status(ImportTargetResultStatus.DATA_ALREADY_EXISTS)
          .errors(Collections.singletonList(DataLoaderError.DATA_ALREADY_EXISTS.buildMessage()))
          .build();
    }

    if (shouldFailForMissingData(importAction, importOptions)) {
      return ImportTargetResult.builder()
          .namespace(namespace)
          .tableName(table)
          .importedRecord(getRecordForLogging(mutableSourceRecord))
          .importAction(importAction)
          .status(ImportTargetResultStatus.DATA_NOT_FOUND)
          .errors(Collections.singletonList(DataLoaderError.DATA_NOT_FOUND.buildMessage()))
          .build();
    }

    List<Column<?>> columns;

    try {
      columns =
          ColumnUtils.getColumnsFromResult(
              optionalScalarDBResult.orElse(null),
              mutableSourceRecord,
              importOptions.isIgnoreNullValues(),
              tableMetadata,
              namespace,
              table);
    } catch (Base64Exception | ColumnParsingException e) {
      return ImportTargetResult.builder()
          .namespace(namespace)
          .tableName(table)
          .importedRecord(getRecordForLogging(mutableSourceRecord))
          .status(ImportTargetResultStatus.VALIDATION_FAILED)
          .errors(Collections.singletonList(e.getMessage()))
          .build();
    }

    // Save the record
    try {
      saveRecord(
          namespace,
          table,
          optionalPartitionKey.get(),
          optionalClusteringKey.orElse(null),
          columns);

      return ImportTargetResult.builder()
          .namespace(namespace)
          .tableName(table)
          .importAction(importAction)
          .importedRecord(getRecordForLogging(mutableSourceRecord))
          .status(ImportTargetResultStatus.SAVED)
          .build();

    } catch (ScalarDbDaoException e) {
      return ImportTargetResult.builder()
          .namespace(namespace)
          .importedRecord(getRecordForLogging(mutableSourceRecord))
          .tableName(table)
          .importAction(importAction)
          .status(ImportTargetResultStatus.SAVE_FAILED)
          .errors(Collections.singletonList(e.getMessage()))
          .build();
    }
  }

  /**
   * Creates the result for an import target that is not processed because the import is aborted.
   *
   * @param namespace database namespace name
   * @param table target table name
   * @param sourceRecord source record of the import target
   * @return ImportTargetResult with a status of ABORTED
   */
  private ImportTargetResult createAbortedTargetResult(
      String namespace, String table, ObjectNode sourceRecord) {
    return ImportTargetResult.builder()
        .namespace(namespace)
        .tableName(table)
        .status(ImportTargetResultStatus.ABORTED)
        .errors(Collections.singletonList(Constants.ABORT_TRANSACTION_STATUS))
        .importedRecord(getRecordForLogging(sourceRecord))
        .build();
  }

  /**
   * Applies data mapping to the given source record based on the specified control file table.
   *
   * @param controlFileTable the control file table containing column mappings
   * @param mutableSourceRecord the source record to be modified based on the mappings
   */
  private void applyDataMapping(ControlFileTable controlFileTable, ObjectNode mutableSourceRecord) {
    if (controlFileTable != null) {
      ImportDataMapping.apply(mutableSourceRecord, controlFileTable);
    }
  }

  /**
   * Determines whether missing columns should be checked based on import options.
   *
   * @param importOptions the import options to evaluate
   * @return {@code true} if missing columns should be checked, otherwise {@code false}
   */
  private boolean shouldCheckForMissingColumns(ImportOptions importOptions) {
    return importOptions.getImportMode() == ImportMode.INSERT
        || importOptions.isRequireAllColumns();
  }

  /**
   * Validates a source record against the given table metadata and constraints.
   *
   * @param partitionKeyNames the set of partition key names
   * @param clusteringKeyNames the set of clustering key names
   * @param columnNames the set of expected column names
   * @param mutableSourceRecord the source record to be validated
   * @param checkForMissingColumns whether to check for missing columns
   * @param tableMetadata the table metadata containing schema details
   * @return the validation result containing any validation errors or success status
   */
  private ImportSourceRecordValidationResult validateSourceRecord(
      LinkedHashSet<String> partitionKeyNames,
      LinkedHashSet<String> clusteringKeyNames,
      LinkedHashSet<String> columnNames,
      ObjectNode mutableSourceRecord,
      boolean checkForMissingColumns,
      TableMetadata tableMetadata) {
    return ImportSourceRecordValidator.validateSourceRecord(
        partitionKeyNames,
        clusteringKeyNames,
        columnNames,
        mutableSourceRecord,
        checkForMissingColumns,
        tableMetadata);
  }

  /**
   * Determines whether missing columns should be revalidated when performing an upsert operation.
   *
   * @param importOptions the import options to evaluate
   * @param checkForMissingColumns whether missing columns were initially checked
   * @return {@code true} if missing columns should be revalidated, otherwise {@code false}
   */
  private boolean shouldRevalidateMissingColumns(
      ImportOptions importOptions, boolean checkForMissingColumns) {
    return !checkForMissingColumns && importOptions.getImportMode() == ImportMode.UPSERT;
  }

  /**
   * Determines whether the operation should fail if data already exists.
   *
   * @param importAction the action being performed (e.g., INSERT, UPDATE)
   * @param importOptions the import options specifying behavior
   * @return {@code true} if the operation should fail for existing data, otherwise {@code false}
   */
  private boolean shouldFailForExistingData(
      ImportTaskAction importAction, ImportOptions importOptions) {
    return importAction == ImportTaskAction.UPDATE
        && importOptions.getImportMode() == ImportMode.INSERT;
  }

  /**
   * Returns the given source record only if raw record logging is enabled in the import options.
   *
   * <p>This helper method centralizes the logic for conditionally including the raw source record
   * in {@code ImportTargetResult}. If {@code logRawRecord} is disabled, {@code null} is returned to
   * avoid storing or displaying the raw record.
   *
   * @param record the source record to include conditionally
   * @return the provided record if raw record logging is enabled; otherwise {@code null}
   */
  @Nullable
  private ObjectNode getRecordForLogging(ObjectNode record) {
    return params.getImportOptions().isLogRawRecord() ? record : null;
  }

  /**
   * Determines whether the operation should fail if the expected data is missing.
   *
   * @param importAction the action being performed (e.g., INSERT, UPDATE)
   * @param importOptions the import options specifying behavior
   * @return {@code true} if the operation should fail for missing data, otherwise {@code false}
   */
  private boolean shouldFailForMissingData(
      ImportTaskAction importAction, ImportOptions importOptions) {
    return importAction == ImportTaskAction.INSERT
        && importOptions.getImportMode() == ImportMode.UPDATE;
  }

  /**
   * Returns whether the import is aborted. Import targets are not processed after the import is
   * aborted, and their results have a status of ABORTED.
   *
   * @return {@code true} if the import is aborted, otherwise {@code false}
   */
  protected boolean isAborted() {
    return false;
  }

  /**
   * Retrieves an existing record from the database if it exists.
   *
   * @param namespace the database namespace
   * @param tableName the target table name
   * @param partitionKey the partition key for the record
   * @param clusteringKey the clustering key for the record (can be null)
   * @return Optional containing the Result if found, empty if not found
   * @throws ScalarDbDaoException if there is an error accessing the database
   */
  protected abstract Optional<Result> getDataRecord(
      String namespace, String tableName, Key partitionKey, Key clusteringKey)
      throws ScalarDbDaoException;

  /**
   * Saves a record to the database, either as an insert or update operation.
   *
   * @param namespace the database namespace
   * @param tableName the target table name
   * @param partitionKey the partition key for the record
   * @param clusteringKey the clustering key for the record (can be null)
   * @param columns the columns and their values to be saved
   * @throws ScalarDbDaoException if there is an error saving to the database
   */
  protected abstract void saveRecord(
      String namespace,
      String tableName,
      Key partitionKey,
      Key clusteringKey,
      List<Column<?>> columns)
      throws ScalarDbDaoException;
}

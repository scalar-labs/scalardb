package com.scalar.db.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.scalar.db.api.BranchTransaction.Status;
import com.scalar.db.api.Delete;
import com.scalar.db.api.Get;
import com.scalar.db.api.Insert;
import com.scalar.db.api.Mutation;
import com.scalar.db.api.Put;
import com.scalar.db.api.Scan;
import com.scalar.db.api.TransactionCrudOperable;
import com.scalar.db.api.TwoPhaseCommitParticipant;
import com.scalar.db.api.Update;
import com.scalar.db.api.Upsert;
import com.scalar.db.exception.transaction.CrudConflictException;
import com.scalar.db.exception.transaction.CrudException;
import com.scalar.db.exception.transaction.TransactionException;
import com.scalar.db.exception.transaction.TransactionNotFoundException;
import com.scalar.db.io.Key;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

class TwoPhaseCommitBackedBranchTransactionTest {

  private static final String NS = "ns";
  private static final String TBL = "tbl";
  private static final String TX_ID = "tx-1";

  @Mock private TwoPhaseCommitParticipant participant;

  @BeforeEach
  void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
  }

  private TwoPhaseCommitBackedBranchTransaction branch() {
    return new TwoPhaseCommitBackedBranchTransaction(participant, TX_ID, null);
  }

  private TwoPhaseCommitBackedBranchTransaction branchWithDefaultNamespace() {
    return new TwoPhaseCommitBackedBranchTransaction(participant, TX_ID, NS);
  }

  private static Scan scan() {
    return Scan.newBuilder().namespace(NS).table(TBL).partitionKey(Key.ofInt("pk", 1)).build();
  }

  private static Get get() {
    return Get.newBuilder().namespace(NS).table(TBL).partitionKey(Key.ofInt("pk", 1)).build();
  }

  private static Insert insert(int pk) {
    return Insert.newBuilder()
        .namespace(NS)
        .table(TBL)
        .partitionKey(Key.ofInt("pk", pk))
        .intValue("v", 1)
        .build();
  }

  @Test
  void getId_ShouldReturnTransactionId() {
    assertThat(branch().getId()).isEqualTo(TX_ID);
  }

  @Test
  void getGlobalTransactionId_ShouldReturnTransactionId() {
    assertThat(branch().getGlobalTransactionId()).isEqualTo(TX_ID);
  }

  @Test
  void get_ShouldDelegateToParticipantGet() throws Exception {
    Get get = get();
    when(participant.get(TX_ID, get)).thenReturn(Optional.empty());

    Optional<?> result = branch().get(get);

    verify(participant).get(TX_ID, get);
    assertThat(result).isEmpty();
  }

  @Test
  void getScanner_ShouldReturnScannerOfParticipant() throws Exception {
    TransactionCrudOperable.Scanner scanner = mock(TransactionCrudOperable.Scanner.class);
    when(participant.getScanner(TX_ID, scan())).thenReturn(scanner);

    assertThat(branch().getScanner(scan())).isSameAs(scanner);
  }

  @Test
  void insert_ShouldDelegateToParticipantInsert() throws Exception {
    Insert insert = insert(1);

    branch().insert(insert);

    verify(participant).insert(TX_ID, insert);
  }

  @Test
  void mutate_ShouldDelegateToParticipantMutate() throws Exception {
    List<? extends Mutation> mutations = Arrays.asList(insert(1), insert(2));

    branch().mutate(mutations);

    verify(participant).mutate(TX_ID, mutations);
  }

  @Test
  @SuppressWarnings("deprecation")
  void crud_WithDefaultNamespace_ShouldApplyItToOperationsWithoutNamespace() throws Exception {
    Key key = Key.ofInt("pk", 1);
    Get get = Get.newBuilder().table(TBL).partitionKey(key).build();
    Scan scan = Scan.newBuilder().table(TBL).partitionKey(key).build();
    Put put = Put.newBuilder().table(TBL).partitionKey(key).intValue("v", 1).build();
    Insert insert = Insert.newBuilder().table(TBL).partitionKey(key).intValue("v", 1).build();
    Upsert upsert = Upsert.newBuilder().table(TBL).partitionKey(key).intValue("v", 1).build();
    Update update = Update.newBuilder().table(TBL).partitionKey(key).intValue("v", 1).build();
    Delete delete = Delete.newBuilder().table(TBL).partitionKey(key).build();
    Get expectedGet = Get.newBuilder(get).namespace(NS).build();
    Scan expectedScan = Scan.newBuilder(scan).namespace(NS).build();
    Put expectedPut = Put.newBuilder(put).namespace(NS).build();
    Insert expectedInsert = Insert.newBuilder(insert).namespace(NS).build();
    Upsert expectedUpsert = Upsert.newBuilder(upsert).namespace(NS).build();
    Update expectedUpdate = Update.newBuilder(update).namespace(NS).build();
    Delete expectedDelete = Delete.newBuilder(delete).namespace(NS).build();

    TwoPhaseCommitBackedBranchTransaction branch = branchWithDefaultNamespace();
    branch.get(get);
    branch.scan(scan);
    branch.getScanner(scan);
    branch.put(put);
    branch.put(Collections.singletonList(put));
    branch.insert(insert);
    branch.upsert(upsert);
    branch.update(update);
    branch.delete(delete);
    branch.delete(Collections.singletonList(delete));
    branch.mutate(Arrays.asList(insert, upsert));
    branch.batch(Arrays.asList(get, update));

    verify(participant).get(TX_ID, expectedGet);
    verify(participant).scan(TX_ID, expectedScan);
    verify(participant).getScanner(TX_ID, expectedScan);
    verify(participant).put(TX_ID, expectedPut);
    verify(participant).mutate(TX_ID, Collections.singletonList(expectedPut));
    verify(participant).insert(TX_ID, expectedInsert);
    verify(participant).upsert(TX_ID, expectedUpsert);
    verify(participant).update(TX_ID, expectedUpdate);
    verify(participant).delete(TX_ID, expectedDelete);
    verify(participant).mutate(TX_ID, Collections.singletonList(expectedDelete));
    verify(participant).mutate(TX_ID, Arrays.asList(expectedInsert, expectedUpsert));
    verify(participant).batch(TX_ID, Arrays.asList(expectedGet, expectedUpdate));
    verifyNoMoreInteractions(participant);
  }

  @Test
  void get_WithDefaultNamespaceAndNamespaceSpecified_ShouldUseSpecifiedNamespace()
      throws Exception {
    Get get = Get.newBuilder(get()).namespace("other_ns").build();

    branchWithDefaultNamespace().get(get);

    verify(participant).get(TX_ID, get);
  }

  @Test
  void get_WithoutNamespaceAndDefaultNamespace_ShouldThrowIllegalArgumentException() {
    Get get = Get.newBuilder().table(TBL).partitionKey(Key.ofInt("pk", 1)).build();

    assertThatThrownBy(() -> branch().get(get)).isInstanceOf(IllegalArgumentException.class);

    verifyNoInteractions(participant);
  }

  @Test
  void get_WhenParticipantThrowsTransactionNotFoundException_ShouldThrowCrudConflictException()
      throws Exception {
    Get get = get();
    TransactionNotFoundException cause = new TransactionNotFoundException("expired", TX_ID);
    when(participant.get(TX_ID, get)).thenThrow(cause);

    assertThatThrownBy(() -> branch().get(get))
        .isInstanceOf(CrudConflictException.class)
        .hasCause(cause);
  }

  @Test
  void end_WithSuccess_ShouldNotInteractWithParticipant() throws Exception {
    branch().end(Status.SUCCESS);

    verifyNoInteractions(participant);
  }

  @Test
  void end_WithFailure_ShouldMarkTransactionAsRollbackOnlyOnParticipant() throws Exception {
    branch().end(Status.FAILURE);

    verify(participant).markRollbackOnly(TX_ID);
    verifyNoMoreInteractions(participant);
  }

  @Test
  void end_WithFailure_WhenMarkingFails_ShouldThrowCrudExceptionWithCause() throws Exception {
    for (Exception exception :
        Arrays.asList(
            new TransactionNotFoundException("expired", TX_ID),
            new IllegalStateException("already prepared"),
            new TransactionException("failed", TX_ID),
            // An exception without a message, such as a NullPointerException
            new RuntimeException())) {
      doThrow(exception).when(participant).markRollbackOnly(TX_ID);

      assertThatThrownBy(() -> branch().end(Status.FAILURE))
          .isInstanceOf(CrudException.class)
          .hasCauseReference(exception)
          .hasMessageStartingWith(
              CoreError.MARKING_TRANSACTION_AS_ROLLBACK_ONLY_FAILED.buildMessage(
                  exception.getMessage()))
          .hasMessageEndingWith("Transaction ID: " + TX_ID);
    }
  }
}

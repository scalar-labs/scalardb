package com.scalar.db.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.scalar.db.api.BranchTransaction;
import com.scalar.db.api.DistributedTransactionAdmin;
import com.scalar.db.api.DistributedTransactionManager;
import com.scalar.db.api.GlobalTransaction;
import com.scalar.db.api.GlobalTransactionManager;
import com.scalar.db.api.Insert;
import com.scalar.db.api.TwoPhaseCommitCoordinator;
import com.scalar.db.api.TwoPhaseCommitParticipant;
import com.scalar.db.config.DatabaseConfig;
import com.scalar.db.io.Key;
import java.util.Collections;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class AbstractDistributedTransactionProviderTest {

  private TwoPhaseCommitCoordinator rawCoordinator;
  private TwoPhaseCommitParticipant rawParticipant;
  private AbstractDistributedTransactionProvider provider;
  private DatabaseConfig config;

  @BeforeEach
  void setUp() {
    rawCoordinator = mock(TwoPhaseCommitCoordinator.class);
    rawParticipant = mock(TwoPhaseCommitParticipant.class);
    provider =
        new AbstractDistributedTransactionProvider() {
          @Override
          public String getName() {
            return "test";
          }

          @Override
          protected DistributedTransactionManager createRawDistributedTransactionManager(
              DatabaseConfig config) {
            return mock(DistributedTransactionManager.class);
          }

          @Override
          public DistributedTransactionAdmin createDistributedTransactionAdmin(
              DatabaseConfig config) {
            return mock(DistributedTransactionAdmin.class);
          }

          @Override
          protected TwoPhaseCommitCoordinator createRawTwoPhaseCommitCoordinator(
              DatabaseConfig config) {
            return rawCoordinator;
          }

          @Override
          protected TwoPhaseCommitParticipant createRawTwoPhaseCommitParticipant(
              DatabaseConfig config) {
            return rawParticipant;
          }
        };

    config = mock(DatabaseConfig.class);
    // A non-positive expiration keeps the active-transaction registry from starting a reaper
    // thread.
    when(config.getActiveTransactionManagementExpirationTimeMillis()).thenReturn(-1L);
  }

  @Test
  void
      createDistributedTransactionManager_WhenTwoPhaseCommitActiveTransactionManagementEnabled_ShouldNotApplyIt() {
    when(config.isTwoPhaseCommitActiveTransactionManagementEnabled()).thenReturn(true);

    assertThat(provider.createDistributedTransactionManager(config))
        .isNotInstanceOf(ActiveTransactionManagedDistributedTransactionManager.class);
  }

  @Test
  void createTwoPhaseCommitCoordinator_WhenActiveTransactionManagementDisabled_ShouldReturnRaw() {
    when(config.isTwoPhaseCommitActiveTransactionManagementEnabled()).thenReturn(false);

    TwoPhaseCommitCoordinator coordinator = provider.createTwoPhaseCommitCoordinator(config);

    assertThat(coordinator).isSameAs(rawCoordinator);
  }

  @Test
  void createTwoPhaseCommitCoordinator_WhenActiveTransactionManagementEnabled_ShouldWrap() {
    when(config.isTwoPhaseCommitActiveTransactionManagementEnabled()).thenReturn(true);

    TwoPhaseCommitCoordinator coordinator = provider.createTwoPhaseCommitCoordinator(config);

    assertThat(coordinator).isInstanceOf(ActiveTransactionManagedTwoPhaseCommitCoordinator.class);
  }

  @Test
  void createTwoPhaseCommitCoordinator_WhenUnsupported_ShouldThrowUnsupportedOperationException() {
    // Active transaction management is enabled to prove the raw factory throws before wrapping.
    when(config.isTwoPhaseCommitActiveTransactionManagementEnabled()).thenReturn(true);

    assertThatThrownBy(() -> unsupportedProvider().createTwoPhaseCommitCoordinator(config))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  void createTwoPhaseCommitParticipant_WhenAllDisabled_ShouldReturnRaw() {
    when(config.isAttributePropagationEnabled()).thenReturn(false);
    when(config.isTwoPhaseCommitActiveTransactionManagementEnabled()).thenReturn(false);

    TwoPhaseCommitParticipant participant = provider.createTwoPhaseCommitParticipant(config);

    assertThat(participant).isSameAs(rawParticipant);
  }

  @Test
  void createTwoPhaseCommitParticipant_WhenOnlyAttributePropagationEnabled_ShouldWrapWithIt() {
    when(config.isAttributePropagationEnabled()).thenReturn(true);
    when(config.isTwoPhaseCommitActiveTransactionManagementEnabled()).thenReturn(false);

    TwoPhaseCommitParticipant participant = provider.createTwoPhaseCommitParticipant(config);

    assertThat(participant).isInstanceOf(AttributePropagatingTwoPhaseCommitParticipant.class);
  }

  @Test
  void
      createTwoPhaseCommitParticipant_WhenOnlyActiveTransactionManagementEnabled_ShouldWrapWithIt() {
    when(config.isAttributePropagationEnabled()).thenReturn(false);
    when(config.isTwoPhaseCommitActiveTransactionManagementEnabled()).thenReturn(true);

    TwoPhaseCommitParticipant participant = provider.createTwoPhaseCommitParticipant(config);

    assertThat(participant).isInstanceOf(ActiveTransactionManagedTwoPhaseCommitParticipant.class);
  }

  @Test
  void createTwoPhaseCommitParticipant_WhenActiveTransactionManagementEnabled_ShouldBeOutermost() {
    when(config.isAttributePropagationEnabled()).thenReturn(true);
    when(config.isTwoPhaseCommitActiveTransactionManagementEnabled()).thenReturn(true);

    TwoPhaseCommitParticipant participant = provider.createTwoPhaseCommitParticipant(config);

    // Active transaction management is the outermost wrapping.
    assertThat(participant).isInstanceOf(ActiveTransactionManagedTwoPhaseCommitParticipant.class);
  }

  @Test
  void
      createTwoPhaseCommitParticipant_WhenBothEnabled_ShouldPropagateAttributesInsideActiveManagement()
          throws Exception {
    when(config.isAttributePropagationEnabled()).thenReturn(true);
    when(config.isTwoPhaseCommitActiveTransactionManagementEnabled()).thenReturn(true);

    TwoPhaseCommitParticipant participant = provider.createTwoPhaseCommitParticipant(config);

    // Drive a join carrying a transaction attribute, then a CRUD op, through the full stack. The
    // outermost-type check above does not catch a dropped attribute-propagation layer (the type
    // would still match); this behavioral check does, by confirming the attribute reaches the raw
    // participant — proving the AttributePropagating layer is present and sits inside active
    // transaction management.
    participant.join("tx-1", false, Collections.singletonMap("k", "v"));
    Insert insert =
        Insert.newBuilder()
            .namespace("ns")
            .table("tbl")
            .partitionKey(Key.ofInt("pk", 1))
            .intValue("v", 1)
            .build();
    participant.insert("tx-1", insert);

    ArgumentCaptor<Insert> captor = ArgumentCaptor.forClass(Insert.class);
    verify(rawParticipant).insert(eq("tx-1"), captor.capture());
    assertThat(captor.getValue().getAttributes()).containsEntry("k", "v");
  }

  @Test
  void createGlobalTransactionManager_WhenBothEnabled_ShouldWireDecoratedParticipant()
      throws Exception {
    when(config.isAttributePropagationEnabled()).thenReturn(true);
    when(config.isTwoPhaseCommitActiveTransactionManagementEnabled()).thenReturn(true);
    when(config.getActiveTransactionManagementMaxActiveTransactions()).thenReturn(100);
    when(rawCoordinator.begin(any(), anyBoolean(), anyMap())).thenReturn("tx-1");
    // The coordinator tracks enlisted participants keyed by participant ID.
    when(rawParticipant.getId()).thenReturn("participant-1");

    GlobalTransactionManager manager = provider.createGlobalTransactionManager(config);
    GlobalTransaction global = manager.begin();
    BranchTransaction branch = manager.beginBranch(global.getId());
    branch.end(BranchTransaction.Status.SUCCESS);

    // The manager must compose from the decorating factory methods, not the raw ones. Switching to
    // createRawTwoPhaseCommitParticipant would still compile and leave every other test green,
    // while silently dropping attribute propagation and active transaction management from the
    // global-transaction path only. Capturing what the coordinator was handed proves the decorated
    // participant is the one wired in.
    ArgumentCaptor<TwoPhaseCommitParticipant> captor =
        ArgumentCaptor.forClass(TwoPhaseCommitParticipant.class);
    verify(rawCoordinator).enlist(eq("tx-1"), captor.capture());
    assertThat(captor.getValue())
        .isInstanceOf(ActiveTransactionManagedTwoPhaseCommitParticipant.class);
  }

  @Test
  void createGlobalTransactionManager_WithDefaultNamespace_ShouldApplyItToOperationsOfBranch()
      throws Exception {
    when(config.getDefaultNamespaceName()).thenReturn(Optional.of("ns"));
    GlobalTransactionManager manager = provider.createGlobalTransactionManager(config);
    BranchTransaction branch = manager.beginBranch("tx-1");
    Insert withoutNamespace =
        Insert.newBuilder().table("tbl").partitionKey(Key.ofInt("pk", 1)).build();

    branch.insert(withoutNamespace);

    verify(rawParticipant)
        .insert("tx-1", Insert.newBuilder(withoutNamespace).namespace("ns").build());
  }

  @Test
  void createTwoPhaseCommitParticipant_WhenUnsupported_ShouldThrowUnsupportedOperationException() {
    // Both wrappings are enabled to prove the raw factory throws before either wrapping.
    when(config.isAttributePropagationEnabled()).thenReturn(true);
    when(config.isTwoPhaseCommitActiveTransactionManagementEnabled()).thenReturn(true);

    assertThatThrownBy(() -> unsupportedProvider().createTwoPhaseCommitParticipant(config))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  // A provider that does not support the two-phase commit interface: its raw two-phase-commit
  // factory methods throw UnsupportedOperationException.
  private AbstractDistributedTransactionProvider unsupportedProvider() {
    return new AbstractDistributedTransactionProvider() {
      @Override
      public String getName() {
        return "unsupported";
      }

      @Override
      protected DistributedTransactionManager createRawDistributedTransactionManager(
          DatabaseConfig config) {
        return mock(DistributedTransactionManager.class);
      }

      @Override
      public DistributedTransactionAdmin createDistributedTransactionAdmin(DatabaseConfig config) {
        return mock(DistributedTransactionAdmin.class);
      }

      @Override
      protected TwoPhaseCommitCoordinator createRawTwoPhaseCommitCoordinator(
          DatabaseConfig config) {
        throw new UnsupportedOperationException();
      }

      @Override
      protected TwoPhaseCommitParticipant createRawTwoPhaseCommitParticipant(
          DatabaseConfig config) {
        throw new UnsupportedOperationException();
      }
    };
  }
}

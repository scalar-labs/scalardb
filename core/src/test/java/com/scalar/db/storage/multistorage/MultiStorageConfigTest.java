package com.scalar.db.storage.multistorage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.scalar.db.common.CoreError;
import com.scalar.db.config.DatabaseConfig;
import java.util.Collections;
import java.util.Properties;
import org.junit.jupiter.api.Test;

public class MultiStorageConfigTest {

  @Test
  public void constructor_AllPropertiesGiven_ShouldLoadProperly() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");

    props.setProperty(MultiStorageConfig.STORAGES, "cassandra,mysql");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.storage", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_points", "localhost");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_port", "7000");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.username", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.password", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.storage", "jdbc");
    props.setProperty(
        MultiStorageConfig.STORAGES + ".mysql.contact_points", "jdbc:mysql://localhost:3306/");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.username", "root");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.password", "mysql");

    props.setProperty(
        MultiStorageConfig.TABLE_MAPPING,
        "user.order:cassandra,user.customer:mysql,coordinator.state:cassandra");

    props.setProperty(
        MultiStorageConfig.NAMESPACE_MAPPING, "namespace1:cassandra,namespace2:mysql");

    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "cassandra");

    // Global properties for all storages
    props.setProperty(DatabaseConfig.SYSTEM_NAMESPACE_NAME, "system_ns");
    props.setProperty(DatabaseConfig.CROSS_PARTITION_SCAN, "true");

    // Act
    MultiStorageConfig config = new MultiStorageConfig(new DatabaseConfig(props));

    // Assert
    assertThat(config.getDatabasePropertiesMap().size()).isEqualTo(2);

    assertThat(config.getDatabasePropertiesMap().containsKey("cassandra")).isTrue();
    DatabaseConfig c = new DatabaseConfig(config.getDatabasePropertiesMap().get("cassandra"));
    assertThat(c.getStorage()).isEqualTo("cassandra");
    assertThat(c.getContactPoints()).isEqualTo(Collections.singletonList("localhost"));
    assertThat(c.getContactPort()).isEqualTo(7000);
    assertThat(c.getUsername().isPresent()).isTrue();
    assertThat(c.getUsername().get()).isEqualTo("cassandra");
    assertThat(c.getPassword().isPresent()).isTrue();
    assertThat(c.getPassword().get()).isEqualTo("cassandra");
    assertThat(c.getSystemNamespaceName()).isEqualTo("system_ns");
    assertThat(c.isCrossPartitionScanEnabled()).isTrue();

    assertThat(config.getDatabasePropertiesMap().containsKey("mysql")).isTrue();
    c = new DatabaseConfig(config.getDatabasePropertiesMap().get("mysql"));
    assertThat(c.getStorage()).isEqualTo("jdbc");
    assertThat(c.getContactPoints())
        .isEqualTo(Collections.singletonList("jdbc:mysql://localhost:3306/"));
    assertThat(c.getUsername().isPresent()).isTrue();
    assertThat(c.getUsername().get()).isEqualTo("root");
    assertThat(c.getPassword().isPresent()).isTrue();
    assertThat(c.getPassword().get()).isEqualTo("mysql");
    assertThat(c.getSystemNamespaceName()).isEqualTo("system_ns");
    assertThat(c.isCrossPartitionScanEnabled()).isTrue();

    assertThat(config.getTableStorageMap().size()).isEqualTo(3);
    assertThat(config.getTableStorageMap().get("user.order")).isEqualTo("cassandra");
    assertThat(config.getTableStorageMap().get("user.customer")).isEqualTo("mysql");
    assertThat(config.getTableStorageMap().get("coordinator.state")).isEqualTo("cassandra");

    assertThat(config.getNamespaceStorageMap().size()).isEqualTo(2);
    assertThat(config.getNamespaceStorageMap().get("namespace1")).isEqualTo("cassandra");
    assertThat(config.getNamespaceStorageMap().get("namespace2")).isEqualTo("mysql");

    assertThat(config.getDefaultStorage()).isEqualTo("cassandra");
  }

  @Test
  public void constructor_StoragesNotGiven_ShouldLoadInSameWayAsWhenStoragesGiven() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");

    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.storage", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_points", "localhost");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_port", "7000");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.username", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.password", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.storage", "jdbc");
    props.setProperty(
        MultiStorageConfig.STORAGES + ".mysql.contact_points", "jdbc:mysql://localhost:3306/");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.username", "root");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.password", "mysql");

    props.setProperty(
        MultiStorageConfig.NAMESPACE_MAPPING, "namespace1:cassandra,namespace2:mysql");

    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "cassandra");

    // Global properties for all storages
    props.setProperty(DatabaseConfig.CROSS_PARTITION_SCAN, "true");

    Properties propsWithStorages = new Properties();
    propsWithStorages.putAll(props);
    propsWithStorages.setProperty(MultiStorageConfig.STORAGES, "cassandra,mysql");

    // Act
    MultiStorageConfig actual = new MultiStorageConfig(new DatabaseConfig(props));

    // Assert
    MultiStorageConfig expected = new MultiStorageConfig(new DatabaseConfig(propsWithStorages));
    assertThat(actual.getDatabasePropertiesMap()).containsOnlyKeys("cassandra", "mysql");
    assertThat(actual.getDatabasePropertiesMap()).isEqualTo(expected.getDatabasePropertiesMap());
    assertThat(actual.getNamespaceStorageMap()).isEqualTo(expected.getNamespaceStorageMap());
    assertThat(actual.getDefaultStorage()).isEqualTo(expected.getDefaultStorage());
  }

  @Test
  public void constructor_StorageNotInStoragesGiven_ShouldIgnoreIt() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");
    props.setProperty(MultiStorageConfig.STORAGES, "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.storage", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.storage", "jdbc");
    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "cassandra");

    // Act
    MultiStorageConfig config = new MultiStorageConfig(new DatabaseConfig(props));

    // Assert
    assertThat(config.getDatabasePropertiesMap()).containsOnlyKeys("cassandra");
  }

  @Test
  public void constructor_StorageNameContainingPeriodGivenInStorages_ShouldLoadProperly() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");
    props.setProperty(MultiStorageConfig.STORAGES, "my.db");
    props.setProperty(MultiStorageConfig.STORAGES + ".my.db.storage", "jdbc");
    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "my.db");

    // Act
    MultiStorageConfig config = new MultiStorageConfig(new DatabaseConfig(props));

    // Assert
    assertThat(config.getDatabasePropertiesMap()).containsOnlyKeys("my.db");
    assertThat(config.getDatabasePropertiesMap().get("my.db").getProperty(DatabaseConfig.STORAGE))
        .isEqualTo("jdbc");
  }

  @Test
  public void constructor_NoStorageGiven_ShouldThrowIllegalArgumentException() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");
    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "cassandra");

    // Act Assert
    assertThatThrownBy(() -> new MultiStorageConfig(new DatabaseConfig(props)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(CoreError.MULTI_STORAGE_STORAGE_NOT_FOUND.buildMessage("cassandra"));
  }

  @Test
  public void constructor_WrongStorageNameGiven_ShouldThrowIllegalArgumentException() {
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "aaa"); // wrong

    props.setProperty(MultiStorageConfig.STORAGES, "cassandra,mysql");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.storage", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_points", "localhost");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_port", "7000");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.username", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.password", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.storage", "jdbc");
    props.setProperty(
        MultiStorageConfig.STORAGES + ".mysql.contact_points", "jdbc:mysql://localhost:3306/");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.username", "root");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.password", "mysql");

    props.setProperty(
        MultiStorageConfig.TABLE_MAPPING,
        "user.order:cassandra,user.customer:mysql,coordinator.state:cassandra");

    props.setProperty(
        MultiStorageConfig.NAMESPACE_MAPPING, "namespace1:cassandra,namespace2:mysql");

    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "cassandra");

    // Act Assert
    assertThatThrownBy(() -> new MultiStorageConfig(new DatabaseConfig(props)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      constructor_NonExistentStorageGivenInTableMapping_ShouldThrowIllegalArgumentException() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");

    props.setProperty(MultiStorageConfig.STORAGES, "cassandra,mysql");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.storage", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_points", "localhost");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_port", "7000");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.username", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.password", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.storage", "jdbc");
    props.setProperty(
        MultiStorageConfig.STORAGES + ".mysql.contact_points", "jdbc:mysql://localhost:3306/");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.username", "root");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.password", "mysql");

    props.setProperty(
        MultiStorageConfig.TABLE_MAPPING,
        "user.order:cassandra,user.customer:mysql,"
            + "coordinator.state:dynamo"); // non-existent storage

    props.setProperty(
        MultiStorageConfig.NAMESPACE_MAPPING, "namespace1:cassandra,namespace2:mysql");

    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "cassandra");

    // Act Assert
    assertThatThrownBy(() -> new MultiStorageConfig(new DatabaseConfig(props)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void
      constructor_NonExistentStorageGivenInNamespaceMapping_ShouldThrowIllegalArgumentException() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");

    props.setProperty(MultiStorageConfig.STORAGES, "cassandra,mysql");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.storage", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_points", "localhost");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_port", "7000");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.username", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.password", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.storage", "jdbc");
    props.setProperty(
        MultiStorageConfig.STORAGES + ".mysql.contact_points", "jdbc:mysql://localhost:3306/");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.username", "root");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.password", "mysql");

    props.setProperty(
        MultiStorageConfig.TABLE_MAPPING,
        "user.order:cassandra,user.customer:mysql,coordinator.state:cassandra");

    props.setProperty(
        MultiStorageConfig.NAMESPACE_MAPPING,
        "namespace1:cassandra,namespace2:dynamo"); // non-existent storage

    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "cassandra");

    // Act Assert
    assertThatThrownBy(() -> new MultiStorageConfig(new DatabaseConfig(props)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void constructor_NonExistentStorageForDefaultGiven_ShouldThrowIllegalArgumentException() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");

    props.setProperty(MultiStorageConfig.STORAGES, "cassandra,mysql");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.storage", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_points", "localhost");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.contact_port", "7000");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.username", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.password", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.storage", "jdbc");
    props.setProperty(
        MultiStorageConfig.STORAGES + ".mysql.contact_points", "jdbc:mysql://localhost:3306/");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.username", "root");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.password", "mysql");

    props.setProperty(
        MultiStorageConfig.TABLE_MAPPING,
        "user.order:cassandra,user.customer:mysql,coordinator.state:cassandra");

    props.setProperty(
        MultiStorageConfig.NAMESPACE_MAPPING, "namespace1:cassandra,namespace2:mysql");

    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "dynamo"); // non-existent storage

    // Act Assert
    assertThatThrownBy(() -> new MultiStorageConfig(new DatabaseConfig(props)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void constructor_NestedMultiStorageGiven_ShouldThrowIllegalArgumentException() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");

    props.setProperty(MultiStorageConfig.STORAGES, "db,mysql");
    props.setProperty(MultiStorageConfig.STORAGES + ".db.storage", "multi-storage"); // nested
    props.setProperty(MultiStorageConfig.STORAGES + ".db.contact_points", "localhost");
    props.setProperty(MultiStorageConfig.STORAGES + ".db.username", "user");
    props.setProperty(MultiStorageConfig.STORAGES + ".db.password", "pass");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.storage", "jdbc");
    props.setProperty(
        MultiStorageConfig.STORAGES + ".mysql.contact_points", "jdbc:mysql://localhost:3306/");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.username", "root");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.password", "mysql");

    props.setProperty(
        MultiStorageConfig.TABLE_MAPPING,
        "user.order:cassandra,user.customer:mysql,coordinator.state:cassandra");

    props.setProperty(
        MultiStorageConfig.NAMESPACE_MAPPING, "namespace1:cassandra,namespace2:mysql");

    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "cassandra");

    // Act Assert
    assertThatThrownBy(() -> new MultiStorageConfig(new DatabaseConfig(props)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            CoreError.MULTI_STORAGE_NESTED_MULTI_STORAGE_DEFINITION_NOT_SUPPORTED.buildMessage(
                "db"));
  }

  @Test
  public void
      constructor_StoragePropertyNotGivenForStorageInStorages_ShouldThrowIllegalArgumentException() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");
    props.setProperty(MultiStorageConfig.STORAGES, "cassandra,mysql");
    props.setProperty(MultiStorageConfig.STORAGES + ".cassandra.storage", "cassandra");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.username", "root");
    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "cassandra");

    // Act Assert
    assertThatThrownBy(() -> new MultiStorageConfig(new DatabaseConfig(props)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            CoreError.MULTI_STORAGE_STORAGE_PROPERTY_NOT_SPECIFIED.buildMessage(
                "mysql", "scalar.db.multi_storage.storages.mysql.storage"));
  }

  @Test
  public void
      constructor_StoragesNotGivenAndStorageNameMistyped_ShouldThrowIllegalArgumentException() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysql.storage", "jdbc");
    props.setProperty(MultiStorageConfig.STORAGES + ".mysq.username", "root"); // mistyped
    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "mysql");

    // Act Assert
    assertThatThrownBy(() -> new MultiStorageConfig(new DatabaseConfig(props)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            CoreError.MULTI_STORAGE_STORAGE_PROPERTY_NOT_SPECIFIED.buildMessage(
                "mysq", "scalar.db.multi_storage.storages.mysq.storage"));
  }

  @Test
  public void constructor_EmptyStoragePropertyGiven_ShouldLoadProperly() {
    // Arrange
    Properties props = new Properties();
    props.setProperty(DatabaseConfig.STORAGE, "multi-storage");
    props.setProperty(MultiStorageConfig.STORAGES + ".db.storage", "");
    props.setProperty(MultiStorageConfig.DEFAULT_STORAGE, "db");

    // Act
    MultiStorageConfig config = new MultiStorageConfig(new DatabaseConfig(props));

    // Assert
    assertThat(new DatabaseConfig(config.getDatabasePropertiesMap().get("db")).getStorage())
        .isEqualTo("cassandra");
  }
}

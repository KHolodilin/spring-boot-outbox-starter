package com.kholodilin.outbox.jdbc;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import javax.sql.DataSource;

import com.kholodilin.outbox.channel.OutboxChannelProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class OutboxSchemaManagerTest {

    @Test
    void noneModeIsNoOp() {
        DataSource ds = mock(DataSource.class);
        new OutboxSchemaManager(ds).apply("outbox_events", OutboxChannelProperties.SchemaMode.NONE);
    }

    @Test
    void validateFailsWhenMissing() throws Exception {
        SchemaMocks mocks = schemaMocks(false);

        assertThatThrownBy(() -> new OutboxSchemaManager(mocks.dataSource())
                        .apply("outbox_events", OutboxChannelProperties.SchemaMode.VALIDATE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("does not exist");
    }

    @Test
    void createExecutesDdl() throws Exception {
        SchemaMocks mocks = schemaMocks(false);
        Statement statement = mock(Statement.class);
        when(mocks.connection().createStatement()).thenReturn(statement);

        new OutboxSchemaManager(mocks.dataSource()).apply("outbox_events", OutboxChannelProperties.SchemaMode.CREATE);
        verify(statement, atLeastOnce()).execute(contains("CREATE TABLE"));
    }

    @Test
    void validateSucceedsWhenTableExists() throws Exception {
        DataSource ds = existingTable();
        new OutboxSchemaManager(ds).apply("outbox_events", OutboxChannelProperties.SchemaMode.VALIDATE);
        verify(ds.getConnection(), never()).createStatement();
    }

    @Test
    void createSkipsDdlWhenTableExists() throws Exception {
        DataSource ds = existingTable();
        new OutboxSchemaManager(ds).apply("outbox_events", OutboxChannelProperties.SchemaMode.CREATE);
        verify(ds.getConnection(), never()).createStatement();
    }

    @Test
    void createWrapsStatementFailure() throws Exception {
        SchemaMocks mocks = schemaMocks(false);
        Statement statement = mock(Statement.class);
        when(mocks.connection().createStatement()).thenReturn(statement);
        when(statement.execute(anyString())).thenThrow(new SQLException("boom"));

        assertThatThrownBy(() -> new OutboxSchemaManager(mocks.dataSource())
                        .apply("outbox_events", OutboxChannelProperties.SchemaMode.CREATE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Failed to create outbox schema")
                .hasCauseInstanceOf(SQLException.class);
    }

    @Test
    void metadataFailureFailsTheCheck() throws Exception {
        DataSource ds = mock(DataSource.class);
        when(ds.getConnection()).thenThrow(new SQLException("down"));

        assertThatThrownBy(() ->
                        new OutboxSchemaManager(ds).apply("outbox_events", OutboxChannelProperties.SchemaMode.VALIDATE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Failed to check outbox table")
                .hasCauseInstanceOf(SQLException.class);
    }

    private static DataSource existingTable() throws Exception {
        return schemaMocks(true).dataSource();
    }

    private static SchemaMocks schemaMocks(boolean tableExists) throws Exception {
        DataSource ds = mock(DataSource.class);
        Connection connection = mock(Connection.class);
        DatabaseMetaData meta = mock(DatabaseMetaData.class);
        ResultSet rs = resultSet(tableExists);
        when(ds.getConnection()).thenReturn(connection);
        when(connection.getMetaData()).thenReturn(meta);
        when(meta.getTables(any(), any(), anyString(), any())).thenReturn(rs);
        return new SchemaMocks(ds, connection);
    }

    private static ResultSet resultSet(boolean tableExists) {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(), new Class<?>[] {ResultSet.class}, (proxy, method, args) -> {
                    return switch (method.getName()) {
                        case "next" -> tableExists;
                        case "close" -> null;
                        case "isClosed" -> false;
                        default -> defaultValue(method.getReturnType());
                    };
                });
    }

    private static Object defaultValue(Class<?> type) {
        if (type == boolean.class) {
            return false;
        }
        if (type.isPrimitive() && type != void.class) {
            return 0;
        }
        return null;
    }

    private record SchemaMocks(DataSource dataSource, Connection connection) {}
}

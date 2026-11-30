/*
 * Copyright 2019-2026 The Polypheny Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.polypheny.db.prisminterface;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.prisminterface.CypherTest.PrismConnection;
import org.polypheny.db.prisminterface.statementProcessing.StatementProcessor;
import org.polypheny.db.prisminterface.statements.BatchProgress;
import org.polypheny.db.prisminterface.statements.PIPreparedIndexedStatement;
import org.polypheny.db.prisminterface.statements.PIUnparameterizedStatement;
import org.polypheny.db.processing.ConstraintStrategy;
import org.polypheny.prism.BatchGeneratedKeys;
import org.polypheny.prism.ClientInfoProperties;
import org.polypheny.prism.ExecuteIndexedStatementBatchRequest;
import org.polypheny.prism.ExecuteUnparameterizedStatementBatchRequest;
import org.polypheny.prism.ExecuteUnparameterizedStatementRequest;
import org.polypheny.prism.GeneratedKeysRequest;
import org.polypheny.prism.IndexedParameters;
import org.polypheny.prism.PrepareStatementRequest;
import org.polypheny.prism.RelationalFrame;
import org.polypheny.prism.Request;
import org.polypheny.prism.Response;
import org.polypheny.prism.StatementBatchResponse;
import org.polypheny.prism.StatementResult;

@Tag("adapter")
class PrismIdentityKeysTest {

    @BeforeAll
    static void init() {
        TestHelper.getInstance();
    }


    @Test
    void preservesTheUpdateCountAndReturnsKeysInSeparateFrames() throws SQLException {
        try ( JdbcConnection connection = new JdbcConnection( true );
                Statement setup = connection.getConnection().createStatement() ) {
            setup.executeUpdate( "CREATE TABLE prism_identity_keys (id BIGSERIAL PRIMARY KEY, label VARCHAR(100))" );
            PIClient client = new PIClient( "prism-identity-keys", Catalog.snapshot().getUser( Catalog.USER_NAME ).orElseThrow(),
                    TestHelper.getInstance().getTransactionManager(), Catalog.snapshot().getNamespace( Catalog.DEFAULT_NAMESPACE_NAME ).orElseThrow(),
                    new MonitoringPage( "prism-identity-keys", "Prism identity keys test" ), true );
            try {
                GeneratedKeysRequest all = GeneratedKeysRequest.newBuilder().setAll( true ).build();
                StatementResult single = execute( client, "INSERT INTO prism_identity_keys VALUES (DEFAULT, 'one'), (50, 'explicit'), (DEFAULT, 'two')", all );
                assertEquals( 3, single.getScalar() );
                assertFalse( single.hasFrame() );
                RelationalFrame keys = single.getGeneratedKeys().getRelationalFrame();
                assertEquals( "id", keys.getColumnMeta( 0 ).getColumnName() );
                assertTrue( keys.getColumnMeta( 0 ).getIsAutoIncrement() );
                assertEquals( List.of( 1L, 2L ), longs( keys ) );
                StatementResult explicit = execute( client, "INSERT INTO prism_identity_keys VALUES (51, 'explicit')", all );
                assertEquals( 1, explicit.getScalar() );
                assertEquals( 0, explicit.getGeneratedKeys().getRelationalFrame().getRowsCount() );

                GeneratedKeysRequest selection = GeneratedKeysRequest.newBuilder()
                        .setColumnIndexes( GeneratedKeysRequest.ColumnIndexes.newBuilder().addIndexes( 1 ) )
                        .build();
                PIPreparedIndexedStatement prepared = client.getStatementManager().createIndexedPreparedInterfaceStatement( PrepareStatementRequest.newBuilder()
                        .setLanguageName( "sql" )
                        .setStatement( "INSERT INTO prism_identity_keys DEFAULT VALUES" )
                        .setGeneratedKeys( selection )
                        .build() );
                StatementProcessor.prepare( prepared );
                StatementBatchResponse batch = prepared.executeSequentialBatch( List.of( List.of(), List.of() ), new BatchProgress( prepared.getId() ) );
                assertEquals( List.of( 1L, 1L ), batch.getScalarsList() );
                assertEquals( List.of( 0, 1 ), batch.getGeneratedKeysList().stream().map( BatchGeneratedKeys::getStatementIndex ).toList() );
                assertEquals( List.of( 3L, 4L ), batch.getGeneratedKeysList().stream()
                        .flatMap( result -> longs( result.getKeys().getRelationalFrame() ).stream() )
                        .toList() );
            } finally {
                client.rollbackCurrentTransaction( null );
                client.getStatementManager().closeAll();
                setup.executeUpdate( "DROP TABLE prism_identity_keys" );
            }
        }
    }


    @Test
    void sendsCommittedBatchCountsAndKeysOnlyToOptedInClients() throws IOException, SQLException {
        String table = "prism_identity_batch_progress";
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement setup = jdbc.getConnection().createStatement() ) {
            setup.executeUpdate( "CREATE TABLE " + table + " (id BIGSERIAL PRIMARY KEY)" );
            try {
                for ( boolean optIn : new boolean[]{ false, true } ) {
                    try ( PrismConnection connection = new PrismConnection( true, 5 ) ) {
                        if ( optIn ) {
                            enableBatchProgress( connection );
                        }
                        GeneratedKeysRequest all = GeneratedKeysRequest.newBuilder().setAll( true ).build();
                        Request.Builder batch = Request.newBuilder().setExecuteUnparameterizedStatementBatchRequest(
                                ExecuteUnparameterizedStatementBatchRequest.newBuilder()
                                        .addStatements( ExecuteUnparameterizedStatementRequest.newBuilder().setLanguageName( "sql" )
                                                .setStatement( "INSERT INTO " + table + " DEFAULT VALUES; -- first member" ).setGeneratedKeys( all ) )
                                        .addStatements( ExecuteUnparameterizedStatementRequest.newBuilder().setLanguageName( "sql" )
                                                .setStatement( "INSERT INTO " + table + "_missing DEFAULT VALUES" ).setGeneratedKeys( all ) ) );
                        List<Response> intermediate = new ArrayList<>();
                        Response failure = connection.send( batch, intermediate::add );
                        assertTrue( failure.hasErrorResponse() );
                        assertEquals( "42P01", failure.getErrorResponse().getDetails().getState() );
                        assertEquals( optIn ? 2 : 1, intermediate.size() );
                        StatementBatchResponse started = intermediate.get( 0 ).getStatementBatchResponse();
                        assertEquals( 0, started.getScalarsCount() );
                        if ( optIn ) {
                            StatementBatchResponse completed = intermediate.get( 1 ).getStatementBatchResponse();
                            assertEquals( started.getBatchId(), completed.getBatchId() );
                            assertEquals( List.of( 1L ), completed.getScalarsList() );
                            assertEquals( 0, completed.getGeneratedKeys( 0 ).getStatementIndex() );
                            assertEquals( List.of( 2L ), longs( completed.getGeneratedKeys( 0 ).getKeys().getRelationalFrame() ) );
                        }
                    }
                }
            } finally {
                setup.executeUpdate( "DROP TABLE " + table );
            }
        }
    }


    @Test
    void rejectsRawReturningBatchForLegacyClient() throws IOException, SQLException {
        assertRejectsRawReturningBatch( 4, false );
    }


    @Test
    void rejectsRawReturningBatchWithoutProgressOptIn() throws IOException, SQLException {
        assertRejectsRawReturningBatch( 5, false );
    }


    @Test
    void rejectsRawReturningBatchWithProgressOptIn() throws IOException, SQLException {
        assertRejectsRawReturningBatch( 5, true );
    }


    private static void assertRejectsRawReturningBatch( int minorVersion, boolean optIn ) throws IOException, SQLException {
        String table = "prism_identity_raw_returning_batch";
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE " + table + " (id BIGINT GENERATED BY DEFAULT AS IDENTITY (MAXVALUE 2) PRIMARY KEY, payload INTEGER)" );
            try ( PrismConnection connection = new PrismConnection( true, minorVersion ) ) {
                if ( optIn ) {
                    enableBatchProgress( connection );
                }
                String insert = "INSERT INTO " + table + " (payload) VALUES ";
                Request.Builder batch = Request.newBuilder().setExecuteUnparameterizedStatementBatchRequest(
                        ExecuteUnparameterizedStatementBatchRequest.newBuilder()
                                .addStatements( ExecuteUnparameterizedStatementRequest.newBuilder().setLanguageName( "sql" ).setStatement( insert + "(71)" ) )
                                .addStatements( ExecuteUnparameterizedStatementRequest.newBuilder().setLanguageName( "sql" ).setStatement( insert + "(72) RETURNING id" ) ) );
                List<Response> intermediate = new ArrayList<>();
                Response failure = connection.send( batch, intermediate::add );
                assertTrue( failure.hasErrorResponse() );
                assertEquals( "0A000", failure.getErrorResponse().getDetails().getState() );
                assertEquals( optIn ? 2 : 1, intermediate.size() );
                StatementBatchResponse started = assertEmptyProgress( intermediate.get( 0 ) );
                if ( optIn ) {
                    Response progress = intermediate.get( 1 );
                    assertTrue( progress.hasStatementBatchResponse() );
                    assertEquals( started.getBatchId(), progress.getStatementBatchResponse().getBatchId() );
                    assertEquals( List.of( 1L ), progress.getStatementBatchResponse().getScalarsList() );
                }
                try ( ResultSet rows = sql.executeQuery( "SELECT id, payload FROM " + table ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 1, rows.getLong( 1 ) );
                    assertEquals( 71, rows.getInt( 2 ) );
                    assertFalse( rows.next() );
                }
                try ( ResultSet rows = sql.executeQuery( insert + "(99) RETURNING id" ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 2, rows.getLong( 1 ) );
                    assertFalse( rows.next() );
                }
            } finally {
                sql.executeUpdate( "DROP TABLE " + table );
            }
        }
    }


    @Test
    void acknowledgesRawBatchBeforeReportingEmptyProgressFromValidation() throws IOException {
        for ( boolean optIn : new boolean[]{ false, true } ) {
            try ( PrismConnection connection = new PrismConnection( true, 5 ) ) {
                if ( optIn ) {
                    enableBatchProgress( connection );
                }
                Request.Builder batch = Request.newBuilder().setExecuteUnparameterizedStatementBatchRequest(
                        ExecuteUnparameterizedStatementBatchRequest.newBuilder()
                                .addStatements( ExecuteUnparameterizedStatementRequest.newBuilder().setLanguageName( "cypher" ).setStatement( "RETURN 1" ) ) );
                List<Response> intermediate = new ArrayList<>();
                Response failure = connection.send( batch, intermediate::add );
                assertTrue( failure.hasErrorResponse() );
                assertEquals( "0A000", failure.getErrorResponse().getDetails().getState() );
                assertEquals( optIn ? 2 : 0, intermediate.size() );
                if ( optIn ) {
                    StatementBatchResponse started = assertEmptyProgress( intermediate.get( 0 ) );
                    StatementBatchResponse completed = assertEmptyProgress( intermediate.get( 1 ) );
                    assertEquals( started.getBatchId(), completed.getBatchId() );
                }
            }
        }
    }


    @Test
    void reportsEmptyProgressAfterSequentialBatchRollbackOnlyToOptedInClients() throws IOException, SQLException {
        String table = "prism_identity_atomic_progress";
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement setup = jdbc.getConnection().createStatement() ) {
            setup.executeUpdate( "CREATE TABLE " + table + " (id BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 10 MAXVALUE 10) PRIMARY KEY)" );
            try {
                for ( boolean optIn : new boolean[]{ false, true } ) {
                    setup.executeUpdate( "ALTER TABLE " + table + " ALTER COLUMN id RESTART WITH 10" );
                    try ( PrismConnection connection = new PrismConnection( true, 5 ) ) {
                        if ( optIn ) {
                            enableBatchProgress( connection );
                        }
                        Response signature = connection.send( Request.newBuilder().setPrepareIndexedStatementRequest( PrepareStatementRequest.newBuilder()
                                .setLanguageName( "sql" )
                                .setStatement( "INSERT INTO " + table + " DEFAULT VALUES" )
                                .setGeneratedKeys( GeneratedKeysRequest.newBuilder().setAll( true ) ) ) );
                        assertTrue( signature.hasPreparedStatementSignature() );
                        int statementId = signature.getPreparedStatementSignature().getStatementId();
                        Request.Builder batch = Request.newBuilder().setExecuteIndexedStatementBatchRequest(
                                ExecuteIndexedStatementBatchRequest.newBuilder().setStatementId( statementId )
                                        .addParameters( IndexedParameters.getDefaultInstance() )
                                        .addParameters( IndexedParameters.getDefaultInstance() ) );
                        List<Response> intermediate = new ArrayList<>();
                        Response failure = connection.send( batch, intermediate::add );
                        assertTrue( failure.hasErrorResponse() );
                        assertEquals( "2200H", failure.getErrorResponse().getDetails().getState() );
                        assertEquals( optIn ? 1 : 0, intermediate.size() );
                        if ( optIn ) {
                            assertEquals( statementId, assertEmptyProgress( intermediate.get( 0 ) ).getBatchId() );
                        }
                    }
                }
            } finally {
                setup.executeUpdate( "DROP TABLE " + table );
            }
        }
    }


    @Test
    void rejectsPreparedReturningValuesBatchBeforeReservingIdentityValues() throws SQLException {
        assertRejectsPreparedReturningBatch( "VALUES (?)" );
    }


    @Test
    void rejectsPreparedReturningSelectBatchBeforeReservingIdentityValues() throws SQLException {
        assertRejectsPreparedReturningBatch( "SELECT CAST(? AS INTEGER)" );
    }


    private static void assertRejectsPreparedReturningBatch( String source ) throws SQLException {
        String table = "prism_identity_rejected_returning_batch";
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE " + table + " (id BIGINT GENERATED BY DEFAULT AS IDENTITY (MAXVALUE 2) PRIMARY KEY, payload INTEGER)" );
            try {
                SQLException failure;
                try ( PreparedStatement batch = jdbc.getConnection().prepareStatement( "INSERT INTO " + table + " (payload) " + source + " RETURNING id" ) ) {
                    batch.setInt( 1, 71 );
                    batch.addBatch();
                    batch.setInt( 1, 72 );
                    batch.addBatch();
                    failure = assertThrows( SQLException.class, batch::executeBatch );
                }
                try ( ResultSet rows = sql.executeQuery( "SELECT COUNT(*) FROM " + table ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 0, rows.getLong( 1 ) );
                }
                try ( ResultSet rows = sql.executeQuery( "INSERT INTO " + table + " (payload) VALUES (99) RETURNING id" ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 1, rows.getLong( 1 ) );
                    assertFalse( rows.next() );
                }
                assertEquals( "0A000", failure.getSQLState() );
            } finally {
                sql.executeUpdate( "DROP TABLE " + table );
            }
        }
    }


    private static StatementBatchResponse assertEmptyProgress( Response response ) {
        assertFalse( response.getLast() );
        assertTrue( response.hasStatementBatchResponse() );
        StatementBatchResponse progress = response.getStatementBatchResponse();
        assertTrue( progress.getBatchId() > 0 );
        assertEquals( 0, progress.getScalarsCount() );
        assertEquals( 0, progress.getGeneratedKeysCount() );
        return progress;
    }


    private static void enableBatchProgress( PrismConnection connection ) throws IOException {
        Response optedIn = connection.send( Request.newBuilder().setSetClientInfoPropertiesRequest( ClientInfoProperties.newBuilder()
                .putProperties( PIClientInfoProperties.PARTIAL_BATCH_RESULTS, "true" ) ) );
        assertEquals( Response.TypeCase.SET_CLIENT_INFO_PROPERTIES_RESPONSE, optedIn.getTypeCase() );
    }


    @Test
    void reportsTheUniqueSqlStateForIdentityUpdatesUnderBothStrategies() throws SQLException {
        boolean uniqueConstraints = RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.getBoolean();
        Enum<?> previousStrategy = RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.getEnum();
        RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( true );
        try ( JdbcConnection connection = new JdbcConnection( true );
                Statement setup = connection.getConnection().createStatement() ) {
            setup.executeUpdate( "CREATE TABLE prism_identity_sqlstate (pk INTEGER PRIMARY KEY, seq SERIAL, u INTEGER, CONSTRAINT identity_state_u UNIQUE (u))" );
            PIClient client = new PIClient( "prism-identity-sqlstate", Catalog.snapshot().getUser( Catalog.USER_NAME ).orElseThrow(),
                    TestHelper.getInstance().getTransactionManager(), Catalog.snapshot().getNamespace( Catalog.DEFAULT_NAMESPACE_NAME ).orElseThrow(),
                    new MonitoringPage( "prism-identity-sqlstate", "Prism identity SQLSTATE test" ), true );
            try {
                setup.executeUpdate( "INSERT INTO prism_identity_sqlstate (pk, u) VALUES (1, 10), (2, 20)" );
                for ( ConstraintStrategy strategy : ConstraintStrategy.values() ) {
                    RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.setEnum( strategy );
                    PIUnparameterizedStatement write = client.getStatementManager().createUnparameterizedStatement( ExecuteUnparameterizedStatementRequest.newBuilder()
                            .setLanguageName( "sql" )
                            .setStatement( "UPDATE prism_identity_sqlstate SET seq = DEFAULT, u = 99" )
                            .build() );
                    RuntimeException error = assertThrows( RuntimeException.class, () -> write.execute( -1 ) );
                    assertEquals( "23505", PIService.createErrorResponse( 1, error ).getErrorResponse().getDetails().getState(), strategy.name() );
                }
            } finally {
                client.rollbackCurrentTransaction( null );
                client.getStatementManager().closeAll();
                setup.executeUpdate( "DROP TABLE prism_identity_sqlstate" );
            }
        } finally {
            RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.setEnum( previousStrategy );
            RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( uniqueConstraints );
        }
    }


    private static StatementResult execute( PIClient client, String query, GeneratedKeysRequest request ) {
        PIUnparameterizedStatement statement = client.getStatementManager().createUnparameterizedStatement( ExecuteUnparameterizedStatementRequest.newBuilder()
                .setLanguageName( "sql" )
                .setStatement( query )
                .setGeneratedKeys( request )
                .build() );
        return statement.execute( -1 );
    }


    private static List<Long> longs( RelationalFrame keys ) {
        return keys.getRowsList().stream().map( row -> row.getValues( 0 ).getLong().getLong() ).toList();
    }

}

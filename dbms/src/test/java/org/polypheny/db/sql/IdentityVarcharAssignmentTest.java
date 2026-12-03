/*
 * Copyright 2019-2026 The Polypheny Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.polypheny.db.sql;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.polypheny.db.PolyphenyDb;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.processing.ConstraintStrategy;

@Tag("adapter")
class IdentityVarcharAssignmentTest {

    @BeforeAll
    static void start() {
        TestHelper.getInstance();
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
    }


    @ParameterizedTest
    @EnumSource(value = ConstraintStrategy.class, names = { "BEFORE_QUERY_EXECUTION", "AFTER_QUERY_EXECUTION" })
    void rejectedReturningInsertLeavesOnlyTheCommittedVarcharKey( ConstraintStrategy strategy ) throws SQLException {
        boolean parameterize = RuntimeConfig.PARAMETERIZE_DML.getBoolean();
        boolean enforceUnique = RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.getBoolean();
        Enum<?> previousStrategy = RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.getEnum();
        RuntimeConfig.PARAMETERIZE_DML.setBoolean( false );
        RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( true );
        RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.setEnum( strategy );
        try ( JdbcConnection observer = new JdbcConnection( true ); Statement sql = observer.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE returning_varchar_duplicate (id VARCHAR(3) PRIMARY KEY, payload INTEGER)" );
            try {
                assertEquals( 1, sql.executeUpdate( "INSERT INTO returning_varchar_duplicate VALUES ('dup', 10)" ) );
                SQLException failure;
                try ( JdbcConnection writer = new JdbcConnection( false );
                        Connection connection = writer.getConnection();
                        Statement insert = connection.createStatement() ) {
                    try {
                        failure = assertThrows( SQLException.class, () -> insert.executeQuery(
                                "INSERT INTO returning_varchar_duplicate VALUES ('dup  ', 20) RETURNING id, payload" ) );
                        connection.commit();
                    } finally {
                        connection.rollback();
                    }
                }
                List<Integer> payloads = new ArrayList<>();
                try ( ResultSet rows = sql.executeQuery( "SELECT payload FROM returning_varchar_duplicate ORDER BY payload" ) ) {
                    while ( rows.next() ) {
                        payloads.add( rows.getInt( 1 ) );
                    }
                }
                assertAll(
                        () -> assertEquals( "23505", failure.getSQLState(), failure.getMessage() ),
                        () -> assertEquals( List.of( 10 ), payloads ) );
            } finally {
                sql.executeUpdate( "DROP TABLE returning_varchar_duplicate" );
            }
        } finally {
            RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.setEnum( previousStrategy );
            RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( enforceUnique );
            RuntimeConfig.PARAMETERIZE_DML.setBoolean( parameterize );
        }
    }


    @Test
    void returnedVarcharPartitionKeyCanDeleteItsRow() throws SQLException {
        boolean parameterize = RuntimeConfig.PARAMETERIZE_DML.getBoolean();
        RuntimeConfig.PARAMETERIZE_DML.setBoolean( false );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE returning_varchar_partition (id VARCHAR(3) PRIMARY KEY, payload INTEGER) "
                    + "PARTITION BY HASH (id) PARTITIONS 3" );
            try {
                String key;
                try ( ResultSet returned = sql.executeQuery( "INSERT INTO returning_varchar_partition VALUES ('key  ', 1) RETURNING id" ) ) {
                    assertTrue( returned.next() );
                    key = returned.getString( 1 );
                    assertEquals( "key", key );
                    assertFalse( returned.next() );
                }
                int deleted = sql.executeUpdate( "DELETE FROM returning_varchar_partition WHERE id = '" + key + "'" );
                try ( ResultSet rows = sql.executeQuery( "SELECT payload FROM returning_varchar_partition" ) ) {
                    assertAll( () -> assertEquals( 1, deleted ), () -> assertFalse( rows.next() ) );
                }
            } finally {
                sql.executeUpdate( "DROP TABLE returning_varchar_partition" );
            }
        } finally {
            RuntimeConfig.PARAMETERIZE_DML.setBoolean( parameterize );
        }
    }

}

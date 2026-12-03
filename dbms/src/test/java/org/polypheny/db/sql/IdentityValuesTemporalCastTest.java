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

package org.polypheny.db.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.TimeZone;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.polypheny.db.PolyphenyDb;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.config.RuntimeConfig;

@Tag("adapter")
class IdentityValuesTemporalCastTest {

    private static final String PLAIN = "temporal_cast_plain";
    private static final String IDENTITY = "temporal_cast_identity";
    private static final String COLUMNS = "stamp TIMESTAMP(3), clock_val TIME(3)";
    private static final String SELECT_VALUES = "SELECT stamp, clock_val FROM ";
    private static final String RETURNING = " RETURNING stamp, clock_val";
    private static final String RAW_VALUES = "TIMESTAMP '2024-12-31 23:59:59.995', TIME '12:34:56.789'";
    private static final String RAW_CASTS = "CAST(TIMESTAMP '2024-12-31 23:59:59.995' AS TIMESTAMP(2)), CAST(TIME '12:34:56.789' AS TIME(2))";
    private static final String PREPARED_CASTS = "CAST(? AS TIMESTAMP(2)), CAST(? AS TIME(2))";


    @BeforeAll
    static void start() {
        TestHelper.getInstance();
        assumeTrue( List.of( "hsqldb", "postgresql" ).contains( PolyphenyDb.defaultStoreName ) );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void rawValuesApplySourcePrecisionBeforeAssignment( boolean parameterize ) throws SQLException {
        withTables( parameterize, (connection, sql, utc) -> {
            assertEquals( 1, sql.executeUpdate( "INSERT INTO " + PLAIN + " VALUES (1, " + RAW_CASTS + ")" ) );
            assertProjectedAndStored( sql, sql.executeQuery( "INSERT INTO " + IDENTITY + "(stamp, clock_val) VALUES (" + RAW_CASTS + ")" + RETURNING ), utc, 1 );

            assertEquals( 2, sql.executeUpdate( "INSERT INTO " + PLAIN + " VALUES (2, " + RAW_CASTS + "), (3, " + RAW_CASTS + ")" ) );
            assertProjectedAndStored( sql, sql.executeQuery( "INSERT INTO " + IDENTITY + "(stamp, clock_val) VALUES (" + RAW_CASTS + "), (" + RAW_CASTS + ")" + RETURNING ), utc, 2 );
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void preparedValuesKeepDirectAndNestedSourceCasts( boolean parameterize ) throws SQLException {
        withTables( parameterize, (connection, sql, utc) -> {
            String nested = "CAST(CAST(? AS TIMESTAMP(2)) AS TIMESTAMP(3)), CAST(CAST(? AS TIME(2)) AS TIME(3))";
            assertPreparedInsert( connection, sql, utc, "VALUES (1, " + PREPARED_CASTS + ")", "VALUES (" + PREPARED_CASTS + ")" );
            assertPreparedInsert( connection, sql, utc, "VALUES (2, " + PREPARED_CASTS + ")", "VALUES (" + nested + ")" );
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void insertSelectKeepsExplicitSourceCasts( boolean parameterize ) throws SQLException {
        withTables( parameterize, (connection, sql, utc) -> {
            // Bound control values reach the store with their original fractions.
            insertPreparedTemporalControl( connection, utc, "SELECT 1, " + PREPARED_CASTS );
            assertProjectedAndStored( sql, sql.executeQuery(
                    "INSERT INTO " + IDENTITY + "(stamp, clock_val) SELECT " + RAW_CASTS + RETURNING ), utc, 1 );
            assertPreparedInsert( connection, sql, utc, "SELECT 2, " + PREPARED_CASTS, "SELECT " + PREPARED_CASTS );

            insertPreparedTemporalControl( connection, utc, "SELECT 3, " + PREPARED_CASTS );
            assertEquals( 1, sql.executeUpdate( "INSERT INTO " + PLAIN + " SELECT 4, " + RAW_VALUES ) );
            String castBranch = "SELECT 2, " + RAW_CASTS;
            String literalBranch = "SELECT 1, " + RAW_VALUES;
            assertProjectedAndStored( sql, sql.executeQuery( "INSERT INTO " + IDENTITY + "(stamp, clock_val) SELECT "
                    + "stamp, clock_val FROM (" + literalBranch + " UNION ALL " + castBranch
                    + ") AS source_rows (source_order, stamp, clock_val) ORDER BY source_order DESC FETCH NEXT 2 ROWS ONLY" + RETURNING ), utc, 2 );

            String from = " FROM " + PLAIN + " WHERE id = 1";
            insertPreparedTemporalControl( connection, utc, "SELECT 5, " + PREPARED_CASTS + from );
            assertProjectedAndStored( sql, sql.executeQuery(
                    "INSERT INTO " + IDENTITY + "(stamp, clock_val) SELECT " + RAW_CASTS + from + RETURNING ), utc, 1 );
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void insertSelectOrdersByTheCastResultBeforeLimitingRows( boolean parameterize ) throws SQLException {
        assumeTrue( "hsqldb".equals( PolyphenyDb.defaultStoreName ) );
        withTables( parameterize, "stamp TIMESTAMP(3)", (connection, sql, utc) -> {
            String source = """
                    SELECT stamp FROM (
                        SELECT CAST(TIMESTAMP '2024-12-31 23:59:59.949' AS TIMESTAMP(2)) AS stamp
                        UNION ALL
                        SELECT TIMESTAMP '2024-12-31 23:59:59.945' AS stamp
                    ) AS source_rows ORDER BY stamp DESC
                    """;
            Timestamp converted = timestampWithMillis( "940" );
            Timestamp plain = timestampWithMillis( "945" );
            assertInsertedTimestamps( sql, utc, source + "LIMIT 2", List.of( plain, converted ) );
            assertInsertedTimestamps( sql, utc, source + "LIMIT 1", List.of( plain ) );
            assertInsertedTimestamps( sql, utc, source + "LIMIT 1 OFFSET 1", List.of( converted ) );
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void insertSelectAppliesTemporalCastsBeforeUnionDistinct( boolean parameterize ) throws SQLException {
        withTables( parameterize, "stamp TIMESTAMP(3)", (connection, sql, utc) -> {
            String source = """
                    SELECT stamp FROM (
                        SELECT CAST(TIMESTAMP '2024-12-31 23:59:59.944' AS TIMESTAMP(2)) AS stamp
                        UNION DISTINCT
                        SELECT TIMESTAMP '2024-12-31 23:59:59.%s' AS stamp
                    ) AS source_rows ORDER BY stamp FETCH NEXT 2 ROWS ONLY
                    """;
            Timestamp converted = timestampWithMillis( "940" );
            Timestamp unconverted = timestampWithMillis( "944" );
            assertInsertedTimestamps( sql, utc, source.formatted( "944" ), List.of( converted, unconverted ) );
            assertInsertedTimestamps( sql, utc, source.formatted( "940" ), List.of( converted ) );
            sql.executeUpdate( "DELETE FROM " + IDENTITY );
            String prepared = source.replace( "CAST(TIMESTAMP '2024-12-31 23:59:59.944' AS TIMESTAMP(2))", "CAST(? AS TIMESTAMP(2))" );
            try ( PreparedStatement insert = connection.prepareStatement(
                    "INSERT INTO " + IDENTITY + "(stamp) " + prepared.formatted( "944" ) + " RETURNING stamp" ) ) {
                insert.setTimestamp( 1, unconverted, utc );
                assertSelectedAndStoredTimestamps( sql, utc, insert.executeQuery(), List.of( converted, unconverted ) );
            }
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void orderedUnionAllKeepsThePostgresqlSourceCast( boolean parameterize ) throws SQLException {
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
        withTables( parameterize, "stamp TIMESTAMP(3)", (connection, sql, utc) -> {
            sql.executeUpdate( "INSERT INTO " + PLAIN + " VALUES (1, TIMESTAMP '2024-12-31 23:59:59.949')" );
            String source = """
                    SELECT stamp FROM (
                        SELECT CAST(TIMESTAMP '2024-12-31 23:59:59.949' AS TIMESTAMP(2)) AS stamp, 1 AS source_order FROM %1$s
                        UNION ALL
                        SELECT TIMESTAMP '2024-12-31 23:59:59.949' AS stamp, 2 AS source_order FROM %1$s
                    ) AS source_rows ORDER BY stamp DESC, source_order DESC
                    """.formatted( PLAIN );
            Timestamp converted = timestampWithMillis( "950" );
            Timestamp unconverted = timestampWithMillis( "949" );
            List<Timestamp> expected = List.of( converted, unconverted );
            assertEquals( expected, readTimestamps( sql.executeQuery( source ), utc ) );
            assertInsertedTimestamps( sql, utc, source + "LIMIT 2", expected );
            assertInsertedTimestamps( sql, utc, source + "LIMIT 1", List.of( converted ) );
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void preparedTimestampToTimeCastUsesPostgresqlPrecisionBeforeRowSelection( boolean parameterize ) throws SQLException {
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
        withTables( parameterize, (connection, sql, utc) -> {
            sql.executeUpdate( "INSERT INTO " + PLAIN + " (id) VALUES (1)" );
            Timestamp input = Timestamp.from( Instant.parse( "2024-12-31T12:34:56.949Z" ) );
            String cast = "CAST(CAST(? AS TIMESTAMP(3)) AS TIME(2))";
            long expectedMillis = LocalTime.parse( "12:34:56.950" ).toNanoOfDay() / 1_000_000L;
            List<CapturedTime> expected = List.of( new CapturedTime( null, expectedMillis ) );
            try ( PreparedStatement control = connection.prepareStatement( "SELECT stamp, " + cast + " FROM " + PLAIN ) ) {
                control.setTimestamp( 1, input, utc );
                assertEquals( expected, readTimes( control.executeQuery(), utc ) );
            }

            List<String> sources = List.of(
                    "SELECT " + cast + " FROM (SELECT 1 AS k) AS seed WHERE k = 1",
                    "SELECT clock_val FROM (SELECT " + cast + " AS clock_val UNION DISTINCT SELECT TIME '12:34:56.950') AS source_rows",
                    "SELECT clock_val FROM (SELECT " + cast + " AS clock_val) AS source_rows WHERE clock_val >= TIME '12:34:56.950'" );
            for ( String source : sources ) {
                sql.executeUpdate( "DELETE FROM " + IDENTITY );
                try ( PreparedStatement insert = connection.prepareStatement( "INSERT INTO " + IDENTITY + "(clock_val) " + source + RETURNING ) ) {
                    insert.setTimestamp( 1, input, utc );
                    assertEquals( expected, readTimes( insert.executeQuery(), utc ), source );
                    assertEquals( expected, readTimes( sql.executeQuery( SELECT_VALUES + IDENTITY + " ORDER BY id" ), utc ), source );
                }
            }
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void preparedTimestampToTimeCastUsesPostgresqlRangeOnlyForSelectedRows( boolean parameterize ) throws SQLException {
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
        withTables( parameterize, (connection, sql, utc) -> {
            sql.executeUpdate( "INSERT INTO " + PLAIN + " (id) VALUES (1)" );
            String cast = "CAST(CAST(? AS TIMESTAMP(2)) AS TIME(2))";
            Timestamp lastDay = Timestamp.from( Instant.parse( "+294276-12-31T23:59:59.995Z" ) );
            Timestamp outOfRange = Timestamp.from( Instant.parse( "+294277-01-01T00:00:00.949Z" ) );
            String source = "SELECT " + cast + " FROM (SELECT 1) AS seed WHERE CAST(? AS INTEGER) = 0";
            List<CapturedTime> midnight = List.of( new CapturedTime( null, 0L ) );
            try ( PreparedStatement control = connection.prepareStatement( "SELECT stamp, " + cast + " FROM " + PLAIN );
                    PreparedStatement insert = connection.prepareStatement( "INSERT INTO " + IDENTITY + "(clock_val) " + source + RETURNING ) ) {
                control.setTimestamp( 1, lastDay, utc );
                assertEquals( midnight, readTimes( control.executeQuery(), utc ) );
                insert.setTimestamp( 1, lastDay, utc );
                insert.setInt( 2, 0 );
                assertEquals( midnight, readTimes( insert.executeQuery(), utc ) );
                assertEquals( midnight, readTimes( sql.executeQuery( SELECT_VALUES + IDENTITY ), utc ) );
                sql.executeUpdate( "DELETE FROM " + IDENTITY );

                insert.setTimestamp( 1, outOfRange, utc );
                insert.setInt( 2, 1 );
                assertEquals( List.of(), readTimes( insert.executeQuery(), utc ) );
                insert.setInt( 2, 0 );
                assertEquals( "22008", assertThrows( SQLException.class, insert::executeQuery ).getSQLState() );
                assertEquals( List.of(), readTimes( sql.executeQuery( SELECT_VALUES + IDENTITY ), utc ) );
            }
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void excludedPostgresqlRangeErrorPreservesNativeCaseAndFilter( boolean parameterize ) throws SQLException {
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
        withTables( parameterize, (connection, sql, utc) -> {
            String store = "temporal_case_hsqldb";
            String hsqlTarget = "temporal_case_identity";
            TestHelper.addHsqldb( store, sql );
            try {
                sql.executeUpdate( "CREATE TABLE " + hsqlTarget + " (id BIGSERIAL PRIMARY KEY, " + COLUMNS + ") ON STORE " + store );
                try {
                    sql.executeUpdate( "INSERT INTO " + PLAIN + " (id, stamp) VALUES (1, TIMESTAMP '2024-12-31 12:34:56.949')" );
                    String source = "SELECT CASE WHEN id = 2 THEN CAST(CAST(? AS TIMESTAMP(2)) AS TIME(2))"
                            + " ELSE CAST(stamp AS TIME(2)) END AS clock_val FROM " + PLAIN;
                    String filtered = "SELECT clock_val FROM (" + source + ") AS case_rows WHERE clock_val >= TIME '12:34:56.945'";
                    List<CapturedTime> expected = List.of( new CapturedTime( null, LocalTime.parse( "12:34:56.950" ).toNanoOfDay() / 1_000_000L ) );
                    List<Timestamp> bindings = List.of( Timestamp.from( Instant.parse( "2024-12-31T12:34:56.944Z" ) ),
                            Timestamp.from( Instant.parse( "+294277-01-01T00:00:00.949Z" ) ) );
                    for ( String target : List.of( IDENTITY, hsqlTarget ) ) {
                        for ( String query : List.of( source, filtered ) ) {
                            try ( PreparedStatement insert = connection.prepareStatement( "INSERT INTO " + target + "(clock_val) " + query + RETURNING ) ) {
                                for ( Timestamp binding : bindings ) {
                                    sql.executeUpdate( "DELETE FROM " + target );
                                    insert.setTimestamp( 1, binding, utc );
                                    assertEquals( expected, readTimes( insert.executeQuery(), utc ) );
                                    assertEquals( expected, readTimes( sql.executeQuery( SELECT_VALUES + target ), utc ) );
                                }
                            }
                        }
                    }
                    sql.executeUpdate( "UPDATE " + PLAIN + " SET id = 2" );
                    try ( PreparedStatement insert = connection.prepareStatement( "INSERT INTO " + IDENTITY + "(clock_val) " + filtered + RETURNING ) ) {
                        insert.setTimestamp( 1, bindings.get( 1 ), utc );
                        assertEquals( "22008", assertThrows( SQLException.class, insert::executeQuery ).getSQLState() );
                        assertEquals( expected, readTimes( sql.executeQuery( SELECT_VALUES + IDENTITY ), utc ) );
                    }
                } finally {
                    sql.executeUpdate( "DROP TABLE " + hsqlTarget );
                }
            } finally {
                TestHelper.dropAdapter( store, sql );
            }
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void filteredEnumerableCaseEvaluatesOnlyTheSelectedBranch( boolean parameterize ) throws SQLException {
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
        withTables( parameterize, (connection, sql, utc) -> {
            sql.executeUpdate( "INSERT INTO " + PLAIN + " (id, stamp) VALUES (1, TIMESTAMP '2024-12-31 12:34:56.949')" );
            String cast = "CAST(CAST(? AS TIMESTAMP(2)) AS TIME(2))";
            String scanless = "SELECT CASE WHEN CAST(? AS INTEGER) = 2 THEN " + cast
                    + " ELSE TIME '12:34:56.940' END AS clock_val FROM (SELECT 1) AS seed";
            // Seeded RAND keeps the CASE and its filter on Enumerable even with a PostgreSQL table.
            String table = "SELECT CASE WHEN RAND(id) + CAST(? AS INTEGER) >= 2 THEN " + cast
                    + " ELSE CAST(stamp AS TIME(2)) END AS clock_val FROM " + PLAIN;
            Timestamp valid = Timestamp.from( Instant.parse( "2024-12-31T12:34:56.944Z" ) );
            Timestamp invalid = Timestamp.from( Instant.parse( "+294277-01-01T00:00:00.949Z" ) );
            CapturedTime expected = new CapturedTime( null, LocalTime.parse( "12:34:56.940" ).toNanoOfDay() / 1_000_000L );
            for ( String source : List.of( scanless, table ) ) {
                sql.executeUpdate( "DELETE FROM " + IDENTITY );
                String query = "INSERT INTO " + IDENTITY + "(clock_val) SELECT clock_val FROM (" + source
                        + ") AS case_rows WHERE clock_val >= TIME '12:34:56.935'" + RETURNING;
                try ( PreparedStatement insert = connection.prepareStatement( query ) ) {
                    insert.setInt( 1, 0 );
                    for ( Timestamp binding : List.of( valid, invalid ) ) {
                        insert.setTimestamp( 2, binding, utc );
                        assertEquals( List.of( expected ), readTimes( insert.executeQuery(), utc ), source );
                    }
                    insert.setInt( 1, 2 );
                    assertEquals( "22008", assertThrows( SQLException.class, insert::executeQuery ).getSQLState(), source );
                }
                assertEquals( List.of( expected, expected ), readTimes( sql.executeQuery( SELECT_VALUES + IDENTITY ), utc ), source );
            }
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void postgresTemporalSourceRoundsTiesAwayFromItsEpoch( boolean parameterize ) throws SQLException {
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
        withTables( parameterize, "stamp TIMESTAMP(3)", (connection, sql, utc) -> {
            sql.executeUpdate( "INSERT INTO " + PLAIN + " (id) VALUES (1)" );
            String source = "SELECT CAST(? AS TIMESTAMP(2)) FROM " + PLAIN;
            try ( PreparedStatement control = connection.prepareStatement( source );
                    PreparedStatement insert = connection.prepareStatement( "INSERT INTO " + IDENTITY + "(stamp) " + source + " RETURNING stamp" ) ) {
                for ( String value : List.of( "1999-12-31T23:59:59.995Z", "2000-01-01T00:00:00.005Z" ) ) {
                    sql.executeUpdate( "DELETE FROM " + IDENTITY );
                    Timestamp bound = Timestamp.from( Instant.parse( value ) );
                    control.setTimestamp( 1, bound, utc );
                    insert.setTimestamp( 1, bound, utc );
                    List<Timestamp> expected = readTimestamps( control.executeQuery(), utc );
                    assertEquals( 1, expected.size() );
                    assertSelectedAndStoredTimestamps( sql, utc, insert.executeQuery(), expected );
                }
            }
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void temporalFilterOnMixedSourcesIsIndependentOfTheInsertTarget( boolean parameterize ) throws SQLException {
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
        withTables( parameterize, "stamp TIMESTAMP(3)", (connection, sql, utc) -> {
            String store = "temporal_mixed_store";
            String hsqlSource = "temporal_mixed_source";
            String hsqlTarget = "temporal_mixed_identity";
            TestHelper.addHsqldb( store, sql );
            try {
                sql.executeUpdate( "CREATE TABLE " + hsqlSource + " (id INTEGER PRIMARY KEY) ON STORE " + store );
                try {
                    sql.executeUpdate( "CREATE TABLE " + hsqlTarget + " (id BIGSERIAL PRIMARY KEY, stamp TIMESTAMP(3)) ON STORE " + store );
                    try {
                        sql.executeUpdate( "INSERT INTO " + PLAIN + " (id) VALUES (1)" );
                        sql.executeUpdate( "INSERT INTO " + hsqlSource + " VALUES (2)" );
                        String source = """
                                SELECT CAST(TIMESTAMP '2024-12-31 23:59:59.949' AS TIMESTAMP(2)) AS stamp
                                FROM (SELECT id FROM %s UNION ALL SELECT id FROM %s) AS source_rows
                                WHERE CAST(TIMESTAMP '2024-12-31 23:59:59.949' AS TIMESTAMP(2)) >= TIMESTAMP '2024-12-31 23:59:59.950'
                                """.formatted( PLAIN, hsqlSource );
                        List<Timestamp> expected = List.of();
                        assertEquals( expected, readTimestamps( sql.executeQuery( source ), utc ) );
                        for ( String target : List.of( hsqlTarget, IDENTITY ) ) {
                            assertEquals( expected, readTimestamps( sql.executeQuery(
                                    "INSERT INTO " + target + "(stamp) " + source + " RETURNING stamp" ), utc ), target );
                            assertEquals( expected, readTimestamps( sql.executeQuery( "SELECT stamp FROM " + target ), utc ), target );
                        }
                    } finally {
                        sql.executeUpdate( "DROP TABLE " + hsqlTarget );
                    }
                } finally {
                    sql.executeUpdate( "DROP TABLE " + hsqlSource );
                }
            } finally {
                TestHelper.dropAdapter( store, sql );
            }
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void preparedTemporalProjectionDoesNotCastAnExcludedRow( boolean parameterize ) throws SQLException {
        withTables( parameterize, "stamp TIMESTAMP(3)", (connection, sql, utc) -> {
            String source = "CAST(? AS TIMESTAMP(2)) FROM (SELECT 1 AS id) AS seed WHERE CAST(? AS INTEGER) = 0";
            Timestamp valid = timestampWithMillis( "944" );
            try ( PreparedStatement plain = connection.prepareStatement( "INSERT INTO " + PLAIN + " SELECT id, " + source );
                    PreparedStatement projected = connection.prepareStatement( "INSERT INTO " + IDENTITY + "(stamp) SELECT " + source + " RETURNING stamp" ) ) {
                projected.setTimestamp( 1, Timestamp.from( Instant.parse( "+294277-01-01T00:00:00.949Z" ) ), utc );
                projected.setInt( 2, 1 );
                assertSelectedAndStoredTimestamps( sql, utc, projected.executeQuery(), List.of() );

                plain.setTimestamp( 1, valid, utc );
                plain.setInt( 2, 0 );
                assertEquals( 1, plain.executeUpdate() );
                List<Timestamp> expected = List.of( timestampWithMillis( "940" ) );
                assertEquals( expected, readTimestamps( sql.executeQuery( "SELECT stamp FROM " + PLAIN ), utc ) );

                projected.setTimestamp( 1, valid, utc );
                projected.setInt( 2, 0 );
                assertSelectedAndStoredTimestamps( sql, utc, projected.executeQuery(), expected );
            }
        } );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void nativeFilterStillRejectsAnOutOfRangeTimestamp( boolean parameterize ) throws SQLException {
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
        withTables( parameterize, "stamp TIMESTAMP(3)", (connection, sql, utc) -> {
            sql.executeUpdate( "INSERT INTO " + PLAIN + " VALUES (1, TIMESTAMP '2024-12-31 23:59:59.945')" );
            String source = "SELECT stamp FROM " + PLAIN + " WHERE CAST(? AS TIMESTAMP(2)) >= TIMESTAMP '2024-12-31 23:59:59.945'";
            try ( PreparedStatement insert = connection.prepareStatement( "INSERT INTO " + IDENTITY + "(stamp) " + source + " RETURNING stamp" ) ) {
                insert.setTimestamp( 1, Timestamp.from( Instant.parse( "+294277-01-01T00:00:00.949Z" ) ), utc );
                assertEquals( "22008", assertThrows( SQLException.class, insert::executeQuery ).getSQLState() );
                assertEquals( List.of(), readTimestamps( sql.executeQuery( "SELECT stamp FROM " + IDENTITY ), utc ) );

                insert.setTimestamp( 1, timestampWithMillis( "949" ), utc );
                assertSelectedAndStoredTimestamps( sql, utc, insert.executeQuery(), List.of( timestampWithMillis( "945" ) ) );
            }
        } );
    }


    @Test
    void emptyTemporalSourceDoesNotWriteToReplicas() throws SQLException {
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
        String table = "temporal_empty_identity";
        String replica = "temporal_empty_replica";
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            TestHelper.addHsqldb( replica, sql );
            try {
                sql.executeUpdate( "CREATE TABLE " + table + " (id BIGSERIAL PRIMARY KEY, stamp TIMESTAMP(3)) ON STORE hsqldb" );
                try {
                    sql.executeUpdate( "ALTER TABLE " + table + " ADD PLACEMENT ON STORE " + replica );
                    try ( PreparedStatement insert = jdbc.getConnection().prepareStatement( "INSERT INTO " + table + "(stamp)"
                            + " SELECT CAST(TIMESTAMP '2024-12-31 23:59:59.949' AS TIMESTAMP(2)) FROM (SELECT 1) AS seed"
                            + " WHERE CAST(? AS INTEGER) = 0 RETURNING stamp" ) ) {
                        insert.setInt( 1, 1 );
                        try ( ResultSet rows = insert.executeQuery() ) {
                            assertFalse( rows.next() );
                        }
                    }
                    try ( ResultSet rows = sql.executeQuery( "SELECT id FROM " + table ) ) {
                        assertFalse( rows.next() );
                    }
                } finally {
                    sql.executeUpdate( "DROP TABLE " + table );
                }
            } finally {
                TestHelper.dropAdapter( replica, sql );
            }
        }
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void temporalLiteralsUseNativeDestinationPrecision( boolean parameterize ) throws SQLException {
        withTables( parameterize, "stamp TIMESTAMP(2), clock_val TIME(2)", (connection, sql, utc) -> {
            String explicit = "CAST(TIMESTAMP '2024-12-31 23:59:59.995' AS TIMESTAMP(3)), CAST(TIME '12:34:56.789' AS TIME(3))";
            assertEquals( 2, sql.executeUpdate( "INSERT INTO " + PLAIN + " VALUES (1, " + RAW_VALUES + "), (2, " + explicit + ")" ) );
            assertProjectedAndStored( sql, sql.executeQuery( "INSERT INTO " + IDENTITY + "(stamp, clock_val) VALUES ("
                    + RAW_VALUES + "), (" + explicit + ")" + RETURNING ), utc, 2 );
        } );
    }


    @Test
    void parameterizedSelectKeepsTheSourceAdaptersCast() throws SQLException {
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
        withTables( true, (connection, sql, utc) -> {
            String store = "temporal_cast_source_store";
            String source = "temporal_cast_source";
            TestHelper.addHsqldb( store, sql );
            try {
                sql.executeUpdate( "CREATE TABLE " + source + " (id INTEGER PRIMARY KEY) ON STORE " + store );
                try {
                    sql.executeUpdate( "INSERT INTO " + source + " VALUES (1)" );
                    String from = " FROM " + source;
                    assertEquals( 1, sql.executeUpdate( "INSERT INTO " + PLAIN + " SELECT id, " + RAW_CASTS + from ) );
                    assertProjectedAndStored( sql, sql.executeQuery(
                            "INSERT INTO " + IDENTITY + "(stamp, clock_val) SELECT " + RAW_CASTS + from + RETURNING ), utc, 1 );
                } finally {
                    sql.executeUpdate( "DROP TABLE " + source );
                }
            } finally {
                TestHelper.dropAdapter( store, sql );
            }
        } );
    }


    private static Timestamp timestampWithMillis( String millis ) {
        return Timestamp.from( Instant.parse( "2024-12-31T23:59:59." + millis + "Z" ) );
    }


    private static void assertInsertedTimestamps( Statement sql, Calendar utc, String source, List<Timestamp> expected ) throws SQLException {
        sql.executeUpdate( "DELETE FROM " + IDENTITY );
        assertSelectedAndStoredTimestamps( sql, utc,
                sql.executeQuery( "INSERT INTO " + IDENTITY + "(stamp) " + source + " RETURNING stamp" ), expected );
    }


    private static void assertSelectedAndStoredTimestamps( Statement sql, Calendar utc, ResultSet projected, List<Timestamp> expected ) throws SQLException {
        assertEquals( expected, readTimestamps( projected, utc ) );
        assertEquals( expected, readTimestamps( sql.executeQuery( "SELECT stamp FROM " + IDENTITY + " ORDER BY id" ), utc ) );
    }


    private static List<Timestamp> readTimestamps( ResultSet rows, Calendar utc ) throws SQLException {
        List<Timestamp> values = new ArrayList<>();
        try ( rows ) {
            while ( rows.next() ) {
                values.add( rows.getTimestamp( 1, utc ) );
            }
        }
        return values;
    }


    private static void assertPreparedInsert( Connection connection, Statement sql, Calendar utc, String plainSource, String identitySource ) throws SQLException {
        insertPreparedTemporalControl( connection, utc, plainSource );
        try ( PreparedStatement projected = connection.prepareStatement( "INSERT INTO " + IDENTITY + "(stamp, clock_val) "
                        + identitySource + RETURNING ) ) {
            bindTimeAndTimestamp( projected, utc );
            assertProjectedAndStored( sql, projected.executeQuery(), utc, 1 );
        }
    }


    private static void insertPreparedTemporalControl( Connection connection, Calendar utc, String source ) throws SQLException {
        try ( PreparedStatement plain = connection.prepareStatement( "INSERT INTO " + PLAIN + " " + source ) ) {
            bindTimeAndTimestamp( plain, utc );
            assertEquals( 1, plain.executeUpdate() );
        }
    }


    private static void bindTimeAndTimestamp( PreparedStatement insert, Calendar utc ) throws SQLException {
        insert.setTimestamp( 1, timestampWithMillis( "995" ), utc );
        insert.setTime( 2, new Time( LocalTime.parse( "12:34:56.789" ).toNanoOfDay() / 1_000_000L ), utc );
    }


    private static void assertProjectedAndStored( Statement sql, ResultSet projection, Calendar utc, int count ) throws SQLException {
        List<CapturedTime> projected = readTimes( projection, utc );
        List<CapturedTime> ordinary = readTimes( sql.executeQuery( SELECT_VALUES + PLAIN + " ORDER BY id" ), utc );
        List<CapturedTime> stored = readTimes( sql.executeQuery( SELECT_VALUES + IDENTITY + " ORDER BY id" ), utc );
        assertEquals( ordinary, stored );
        assertEquals( count, projected.size() );
        assertEquals( ordinary.subList( ordinary.size() - count, ordinary.size() ), projected );
    }


    private static List<CapturedTime> readTimes( ResultSet rows, Calendar utc ) throws SQLException {
        List<CapturedTime> values = new ArrayList<>();
        try ( rows ) {
            while ( rows.next() ) {
                values.add( new CapturedTime( rows.getTimestamp( 1, utc ), rows.getTime( 2, utc ).getTime() ) );
            }
        }
        return values;
    }


    private static void withTables( boolean parameterize, TableCheck check ) throws SQLException {
        withTables( parameterize, COLUMNS, check );
    }


    private static void withTables( boolean parameterize, String columns, TableCheck check ) throws SQLException {
        boolean previousParameterization = RuntimeConfig.PARAMETERIZE_DML.getBoolean();
        Calendar utc = Calendar.getInstance( TimeZone.getTimeZone( "UTC" ) );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE " + PLAIN + " (id INTEGER PRIMARY KEY, " + columns + ")" );
            try {
                sql.executeUpdate( "CREATE TABLE " + IDENTITY + " (id BIGSERIAL PRIMARY KEY, " + columns + ")" );
                try {
                    sql.executeUpdate( "ALTER CONFIG 'runtime/parameterizeDML' SET " + parameterize );
                    check.run( jdbc.getConnection(), sql, utc );
                } finally {
                    sql.executeUpdate( "ALTER CONFIG 'runtime/parameterizeDML' SET " + previousParameterization );
                    sql.executeUpdate( "DROP TABLE " + IDENTITY );
                }
            } finally {
                sql.executeUpdate( "DROP TABLE " + PLAIN );
            }
        }
    }


    private record CapturedTime( Timestamp timestamp, long millisOfDay ) {
    }


    @FunctionalInterface
    private interface TableCheck {

        void run( Connection connection, Statement sql, Calendar utc ) throws SQLException;

    }

}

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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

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
class IdentityEnumerableTemporalCastTest {

    private static final String PRIMARY_SOURCE = "enumerable_temporal_primary";
    private static final String SECONDARY_SOURCE = "enumerable_temporal_secondary";
    private static final String SECONDARY_STORE = "enumerable_temporal_store";
    private static final String TARGET = "enumerable_temporal_identity";
    private static final String COLUMNS = "stamp TIMESTAMP(3), clock_val TIME(3)";


    @BeforeAll
    static void start() {
        TestHelper.getInstance();
        assumeTrue( List.of( "hsqldb", "postgresql", "monetdb" ).contains( PolyphenyDb.defaultStoreName ) );
    }


    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void nonconstantCastsTakeEffectBeforeSortAndDistinct( boolean parameterize ) throws SQLException {
        assumeTrue( List.of( "hsqldb", "postgresql" ).contains( PolyphenyDb.defaultStoreName ) );
        boolean previousParameterization = RuntimeConfig.PARAMETERIZE_DML.getBoolean();
        Calendar utc = Calendar.getInstance( TimeZone.getTimeZone( "UTC" ) );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            TestHelper.addHsqldb( SECONDARY_STORE, sql );
            try {
                sql.executeUpdate( "CREATE TABLE " + PRIMARY_SOURCE + " (id INTEGER PRIMARY KEY, " + COLUMNS + ") ON STORE hsqldb" );
                sql.executeUpdate( "CREATE TABLE " + SECONDARY_SOURCE + " (id INTEGER PRIMARY KEY, " + COLUMNS + ") ON STORE " + SECONDARY_STORE );
                sql.executeUpdate( "CREATE TABLE " + TARGET + " (id BIGSERIAL PRIMARY KEY, " + COLUMNS + ")" );
                sql.executeUpdate( "ALTER CONFIG 'runtime/parameterizeDML' SET " + parameterize );
                sql.executeUpdate( "INSERT INTO " + PRIMARY_SOURCE + " VALUES (1, " + literals( "944" ) + "), (2, NULL, NULL)" );
                sql.executeUpdate( "INSERT INTO " + SECONDARY_SOURCE + " VALUES (1, " + literals( "999" ) + "), (2, NULL, NULL)" );

                // Each cast depends on columns from both stores, so its evaluation is on the coordinator.
                String from = " FROM " + PRIMARY_SOURCE + " AS a JOIN " + SECONDARY_SOURCE + " AS b ON a.id=b.id";
                String stampValue = "CASE WHEN a.id=1 THEN a.stamp ELSE b.stamp END";
                String stamp = "CAST(" + stampValue + " AS TIMESTAMP(2))";
                String clock = "CAST(CASE WHEN a.id=1 THEN a.clock_val ELSE b.clock_val END AS TIME(2))";
                String select = "SELECT " + stamp + " AS stamp, " + clock + " AS clock_val" + from;
                String nonNull = select + " WHERE a.id=1";
                String setSource = "SELECT stamp, clock_val FROM (" + nonNull;
                Times truncated = values( "940" );
                Times middle = values( "942" );
                Times original = values( "944" );

                String ordered = setSource + " UNION ALL SELECT " + literals( "942" )
                        + ") AS source_rows ORDER BY stamp DESC, clock_val DESC";
                assertInserted( sql, utc, ordered + " LIMIT 1", List.of( middle ) );
                assertInserted( sql, utc, ordered + " LIMIT 1 OFFSET 1", List.of( truncated ) );
                String timeOrdered = setSource + " UNION ALL SELECT " + literals( "942" )
                        + ") AS source_rows ORDER BY clock_val DESC LIMIT 1";
                assertInserted( sql, utc, timeOrdered, List.of( middle ) );

                String distinct = setSource + " UNION DISTINCT SELECT ";
                String distinctOrder = ") AS source_rows ORDER BY stamp, clock_val FETCH NEXT 2 ROWS ONLY";
                assertInserted( sql, utc, distinct + literals( "944" ) + distinctOrder, List.of( truncated, original ) );
                assertInserted( sql, utc, distinct + literals( "940" ) + distinctOrder, List.of( truncated ) );

                String extractedTime = "SELECT " + stamp + " AS stamp, CAST(" + stampValue + " AS TIME(2)) AS clock_val" + from + " WHERE a.id=1";
                String extractionSource = "SELECT stamp, clock_val FROM (" + extractedTime;
                String extractedOrder = extractionSource + " UNION ALL SELECT " + literals( "942" )
                        + ") AS source_rows ORDER BY clock_val DESC LIMIT 1";
                assertInserted( sql, utc, extractedOrder, List.of( middle ) );
                assertInserted( sql, utc, extractionSource + " UNION DISTINCT SELECT " + literals( "944" ) + distinctOrder, List.of( truncated, original ) );
                assertInserted( sql, utc, extractionSource + " UNION DISTINCT SELECT " + literals( "940" ) + distinctOrder, List.of( truncated ) );
                assertInserted( sql, utc, extractionSource + ") AS source_rows WHERE clock_val < TIME '23:59:59.942'", List.of( truncated ) );

                String widening = "SELECT CAST(" + stamp + " AS TIMESTAMP(3)), CAST(" + clock + " AS TIME(3))" + from + " WHERE a.id=1";
                assertInserted( sql, utc, widening, List.of( truncated ) );
                assertInserted( sql, utc, select + " WHERE a.id=2", List.of( new Times( null, null ) ) );

                String contextualCast = "CAST(CASE WHEN a.id=1 THEN a.clock_val ELSE b.clock_val END AS TIMESTAMP(2))";
                Timestamp contextualTimestamp;
                try ( ResultSet rows = sql.executeQuery( "SELECT CURRENT_DATE, " + contextualCast + from + " ORDER BY a.id" ) ) {
                    assertTrue( rows.next() );
                    contextualTimestamp = assertCurrentTimestampFromTime( rows, utc, "940" );
                    assertTrue( rows.next() );
                    assertNull( rows.getString( 2 ) );
                    assertFalse( rows.next() );
                }
                assertCurrentDateAndTimestamp( sql.executeQuery( "SELECT CURRENT_DATE, CAST(clock_val AS TIMESTAMP(2)) FROM " + PRIMARY_SOURCE + " WHERE id=1" ), utc, "940" );

                String fallback = "TIME '23:59:59.944'";
                String singleStoreCoalesce = "SELECT CURRENT_DATE, CAST(COALESCE(clock_val, " + fallback + ") AS TIMESTAMP(2)) FROM "
                        + PRIMARY_SOURCE + " WHERE id=2";
                assertCurrentDateAndTimestamp( sql.executeQuery( singleStoreCoalesce ), utc, "940" );
                String coalesced = "SELECT CAST(COALESCE(a.clock_val, b.clock_val, " + fallback + ") AS TIMESTAMP(2)), a.clock_val"
                        + from + " WHERE a.id=2";
                String nullFilter = "SELECT CAST(" + fallback + " AS TIMESTAMP(2)), a.clock_val" + from
                        + " WHERE a.id=2 AND CASE WHEN a.id=2 THEN a.clock_val ELSE b.clock_val END IS NULL";
                List<Times> fallbackRow = List.of( new Times( contextualTimestamp, null ) );
                assertInserted( sql, utc, coalesced, fallbackRow );
                assertInserted( sql, utc, nullFilter, fallbackRow );

                String contextualSource = "SELECT " + contextualCast + " AS stamp, a.clock_val" + from + " WHERE a.id=1";
                String contextualUnion = "SELECT stamp, clock_val FROM (" + contextualSource;
                String contextualOrder = contextualUnion + " UNION ALL SELECT CAST(TIME '23:59:59.942' AS TIMESTAMP(3)), TIME '23:59:59.944'"
                        + ") AS source_rows ORDER BY stamp DESC LIMIT 1";
                String contextualDistinct = contextualUnion + " UNION DISTINCT SELECT CAST(TIME '23:59:59.940' AS TIMESTAMP(3)), TIME '23:59:59.944'"
                        + ") AS source_rows ORDER BY stamp";
                assertInserted( sql, utc, contextualOrder, List.of( new Times( new Timestamp( contextualTimestamp.getTime() + 2 ), original.clockMillis() ) ) );
                assertInserted( sql, utc, contextualDistinct, List.of( new Times( contextualTimestamp, original.clockMillis() ) ) );
                String contextualValues = "VALUES (CAST(TIME '23:59:59.944' AS TIMESTAMP(2)), TIME '23:59:59.944')";
                assertInserted( sql, utc, contextualValues, List.of( new Times( contextualTimestamp, original.clockMillis() ) ) );
            } finally {
                sql.executeUpdate( "ALTER CONFIG 'runtime/parameterizeDML' SET " + previousParameterization );
                sql.executeUpdate( "DROP TABLE IF EXISTS " + TARGET );
                sql.executeUpdate( "DROP TABLE IF EXISTS " + SECONDARY_SOURCE );
                sql.executeUpdate( "DROP TABLE IF EXISTS " + PRIMARY_SOURCE );
                TestHelper.dropAdapter( SECONDARY_STORE, sql );
            }
        }
    }


    @Test
    void monetdbTimeToTimestampTakesEffectBeforeSortAndDistinct() throws SQLException {
        assumeTrue( "monetdb".equals( PolyphenyDb.defaultStoreName ) );
        Calendar utc = Calendar.getInstance( TimeZone.getTimeZone( "UTC" ) );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE " + PRIMARY_SOURCE + " (id INTEGER PRIMARY KEY, clock_val TIME(3))" );
            try {
                sql.executeUpdate( "INSERT INTO " + PRIMARY_SOURCE + " VALUES (1, TIME '23:59:59'), (2, NULL)" );
                String cast = "CAST(clock_val AS TIMESTAMP(2))";
                String from = " FROM " + PRIMARY_SOURCE;
                Timestamp timestamp = assertCurrentDateAndTimestamp(
                        sql.executeQuery( "SELECT CURRENT_DATE, " + cast + from + " WHERE id=1" ), utc, "000" );
                try ( ResultSet rows = sql.executeQuery( "SELECT id" + from + " WHERE " + cast + " IS NULL" ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 2, rows.getInt( 1 ) );
                    assertFalse( rows.next() );
                }

                String union = "SELECT stamp FROM (SELECT " + cast + " AS stamp" + from + " WHERE id=1";
                String ordered = union + " UNION ALL SELECT CAST(TIME '23:59:59.002' AS TIMESTAMP(3))"
                        + ") AS source_rows ORDER BY stamp DESC LIMIT 1";
                String distinct = union + " UNION DISTINCT SELECT CAST(TIME '23:59:59.000' AS TIMESTAMP(3))"
                        + ") AS source_rows ORDER BY stamp";
                assertTimestamp( sql.executeQuery( ordered ), utc, new Timestamp( timestamp.getTime() + 2 ) );
                assertTimestamp( sql.executeQuery( distinct ), utc, timestamp );
            } finally {
                sql.executeUpdate( "DROP TABLE " + PRIMARY_SOURCE );
            }
        }
    }


    @Test
    void stringCastsProduceTypedTemporalValuesBeforeNarrowing() throws SQLException {
        Calendar utc = Calendar.getInstance( TimeZone.getTimeZone( "UTC" ) );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            String direct = """
                    SELECT CAST('2024-12-31 23:59:59.944' AS TIMESTAMP(2)), CAST('23:59:59.944' AS TIME(2))
                    """;
            Times directExpected = new Times( Timestamp.from( Instant.parse( "2024-12-31T23:59:59.940Z" ) ),
                    LocalTime.parse( "23:59:59.940" ).toNanoOfDay() / 1_000_000L );
            assertEquals( List.of( directExpected ), readTimes( sql.executeQuery( direct ), utc ) );

            String nestedLiteral = """
                    SELECT CAST(CAST('1969-12-31 23:59:59.944' AS TIMESTAMP(3)) AS TIMESTAMP(2)),
                           CAST(CAST('23:59:59.944' AS TIME(3)) AS TIME(2))
                    """;
            assertEquals( List.of( values( "940" ) ), readTimes( sql.executeQuery( nestedLiteral ), utc ) );

            String constantCase = """
                    SELECT CAST(CASE WHEN 1=1 THEN TIMESTAMP '1969-12-31 23:59:59.944' ELSE TIMESTAMP '1969-12-31 23:59:59.999' END AS TIMESTAMP(2)),
                           CAST(CAST(CASE WHEN 1=1 THEN '23:59:59.944' ELSE '23:59:59.999' END AS TIME(3)) AS TIME(2))
                    """;
            assertEquals( List.of( values( "940" ) ), readTimes( sql.executeQuery( constantCase ), utc ) );

            String nested = """
                    SELECT CAST(CAST(CAST(? AS VARCHAR(29)) AS TIMESTAMP(3)) AS TIMESTAMP(2)),
                           CAST(CAST(CAST(? AS VARCHAR(15)) AS TIME(3)) AS TIME(2))
                    """;
            try ( PreparedStatement bound = jdbc.getConnection().prepareStatement( nested ) ) {
                bound.setString( 1, "1969-12-31 23:59:59.944" );
                bound.setString( 2, "23:59:59.944" );
                assertEquals( List.of( values( "940" ) ), readTimes( bound.executeQuery(), utc ) );
            }
        }
    }


    @Test
    void timeToTimestampUsesCurrentDateAndTargetPrecision() throws SQLException {
        Calendar utc = Calendar.getInstance( TimeZone.getTimeZone( "UTC" ) );
        String casts = """
                SELECT CURRENT_DATE, CAST(TIME '23:59:59.944' AS TIMESTAMP(2)),
                       CAST(CAST(NULL AS TIME(3)) AS TIMESTAMP(2))
                """;
        try ( JdbcConnection jdbc = new JdbcConnection( true );
                Statement sql = jdbc.getConnection().createStatement();
                ResultSet rows = sql.executeQuery( casts ) ) {
            assertTrue( rows.next() );
            assertCurrentTimestampFromTime( rows, utc, "940" );
            assertNull( rows.getString( 3 ) );
            assertFalse( rows.next() );
        }
    }


    @Test
    void nestedStringCastsKeepNativePostgresqlRounding() throws SQLException {
        assumeTrue( "postgresql".equals( PolyphenyDb.defaultStoreName ) );
        Calendar utc = Calendar.getInstance( TimeZone.getTimeZone( "UTC" ) );
        String source = "enumerable_temporal_native_cast";
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE " + source + " (id INTEGER PRIMARY KEY) ON STORE hsqldb" );
            try {
                sql.executeUpdate( "INSERT INTO " + source + " VALUES (1)" );
                String nested = """
                        SELECT CAST(CAST('1969-12-31 23:59:59.949' AS TIMESTAMP(3)) AS TIMESTAMP(2)),
                               CAST(CAST('23:59:59.949' AS TIME(3)) AS TIME(2))
                        FROM %s ORDER BY id LIMIT 1
                        """.formatted( source );
                assertEquals( List.of( values( "950" ) ), readTimes( sql.executeQuery( nested ), utc ) );

                String cases = """
                        SELECT CAST(CASE WHEN 1=1 THEN TIMESTAMP '1969-12-31 23:59:59.949' ELSE TIMESTAMP '1969-12-31 23:59:59.999' END AS TIMESTAMP(2)),
                               CAST(CASE WHEN id=1 THEN TIME '23:59:59.949' ELSE TIME '23:59:59.999' END AS TIME(2))
                        FROM %s
                        """.formatted( source );
                assertEquals( List.of( values( "950" ) ), readTimes( sql.executeQuery( cases ), utc ) );
            } finally {
                sql.executeUpdate( "DROP TABLE " + source );
            }
        }
    }


    private static String literals( String milliseconds ) {
        return "TIMESTAMP '1969-12-31 23:59:59." + milliseconds + "', TIME '23:59:59." + milliseconds + "'";
    }


    private static Times values( String milliseconds ) {
        return new Times( Timestamp.from( Instant.parse( "1969-12-31T23:59:59." + milliseconds + "Z" ) ),
                LocalTime.parse( "23:59:59." + milliseconds ).toNanoOfDay() / 1_000_000L );
    }


    private static void assertInserted( Statement sql, Calendar utc, String source, List<Times> expected ) throws SQLException {
        sql.executeUpdate( "DELETE FROM " + TARGET );
        assertEquals( expected, readTimes( sql.executeQuery(
                "INSERT INTO " + TARGET + "(stamp, clock_val) " + source + " RETURNING stamp, clock_val" ), utc ) );
        assertEquals( expected, readTimes( sql.executeQuery( "SELECT stamp, clock_val FROM " + TARGET + " ORDER BY id" ), utc ) );
    }


    private static List<Times> readTimes( ResultSet rows, Calendar utc ) throws SQLException {
        List<Times> times = new ArrayList<>();
        try ( rows ) {
            while ( rows.next() ) {
                Timestamp timestamp = rows.getString( 1 ) == null ? null : rows.getTimestamp( 1, utc );
                Time time = rows.getString( 2 ) == null ? null : rows.getTime( 2, utc );
                times.add( new Times( timestamp, time == null ? null : time.getTime() ) );
            }
        }
        return times;
    }


    private static void assertTimestamp( ResultSet rows, Calendar utc, Timestamp expected ) throws SQLException {
        try ( rows ) {
            assertTrue( rows.next() );
            assertEquals( expected, rows.getTimestamp( 1, utc ) );
            assertFalse( rows.next() );
        }
    }


    private static Timestamp assertCurrentDateAndTimestamp( ResultSet rows, Calendar utc, String milliseconds ) throws SQLException {
        try ( rows ) {
            assertTrue( rows.next() );
            Timestamp timestamp = assertCurrentTimestampFromTime( rows, utc, milliseconds );
            assertFalse( rows.next() );
            return timestamp;
        }
    }


    private static Timestamp assertCurrentTimestampFromTime( ResultSet rows, Calendar utc, String milliseconds ) throws SQLException {
        long expected = rows.getDate( 1, utc ).getTime() + values( milliseconds ).clockMillis();
        Timestamp timestamp = rows.getTimestamp( 2, utc );
        assertEquals( expected, timestamp.getTime() );
        return timestamp;
    }


    private record Times( Timestamp timestamp, Long clockMillis ) {
    }

}

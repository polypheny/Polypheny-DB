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

package org.polypheny.db.sql.type;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Array;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;

@Tag("adapter")
class LargeTextTest {

    @Test
    void largeTextRoundTripsWithoutTruncation() throws SQLException {
        TestHelper.getInstance();
        String prefix = "x".repeat( 200_000 );
        String longer = prefix + "y";
        String unicode = "Aé😀".repeat( 150_000 ) + "!";
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE large_text_values (id INTEGER PRIMARY KEY, body TEXT NOT NULL)" );
            try ( PreparedStatement insert = jdbc.getConnection().prepareStatement( "INSERT INTO large_text_values VALUES (?, ?)" );
                    PreparedStatement read = jdbc.getConnection().prepareStatement( "SELECT body FROM large_text_values WHERE id = ?" );
                    PreparedStatement match = jdbc.getConnection().prepareStatement( "SELECT id FROM large_text_values WHERE body = ?" );
                    PreparedStatement update = jdbc.getConnection().prepareStatement( "UPDATE large_text_values SET body = ? WHERE id = 1" ) ) {
                insert.setInt( 1, 1 );
                insert.setString( 2, prefix );
                insert.executeUpdate();
                assertStoredText( read, 1, prefix );

                insert.setInt( 1, 2 );
                insert.setString( 2, longer );
                insert.executeUpdate();
                assertStoredText( read, 2, longer );
                match.setString( 1, longer );
                try ( ResultSet rows = match.executeQuery() ) {
                    assertTrue( rows.next() );
                    assertEquals( 2, rows.getInt( 1 ) );
                    assertFalse( rows.next() );
                }

                update.setString( 1, unicode );
                update.executeUpdate();
                assertStoredText( read, 1, unicode );
            } finally {
                sql.executeUpdate( "DROP TABLE large_text_values" );
            }
        }
    }


    @Test
    void largeSqlLiteralsKeepTheirFullValue() throws SQLException {
        TestHelper.getInstance();
        String prefix = "x".repeat( 200_000 );
        String text = prefix + "😀";
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE large_text_literals (id INTEGER PRIMARY KEY, body TEXT NOT NULL)" );
            try ( PreparedStatement read = jdbc.getConnection().prepareStatement( "SELECT body FROM large_text_literals WHERE id = ?" ) ) {
                sql.executeUpdate( "INSERT INTO large_text_literals VALUES (1, '" + text + "')" );
                assertStoredText( read, 1, text );
                String select = "SELECT id FROM large_text_literals WHERE body = '";
                try ( ResultSet rows = sql.executeQuery( select + text + "'" ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 1, rows.getInt( 1 ) );
                    assertFalse( rows.next() );
                }
                try ( ResultSet rows = sql.executeQuery( select + prefix + "😁'" ) ) {
                    assertFalse( rows.next(), "A literal with a different final code point must not match" );
                }
            } finally {
                sql.executeUpdate( "DROP TABLE large_text_literals" );
            }
        }
    }


    @Test
    @EnabledIfSystemProperty(named = "store.default", matches = "hsqldb|monetdb", disabledReason = "These JDBC adapters store arrays as typed JSON")
    void largeTextArrayRoundTrips() throws SQLException {
        TestHelper.getInstance();
        String text = "x".repeat( 21_000_000 ) + "😀";
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE large_text_arrays (id INTEGER PRIMARY KEY, words TEXT ARRAY(1,2))" );
            try ( PreparedStatement insert = jdbc.getConnection().prepareStatement( "INSERT INTO large_text_arrays VALUES (1, ?)" ) ) {
                insert.setArray( 1, jdbc.getConnection().createArrayOf( "VARCHAR", new String[]{ text, "tail" } ) );
                insert.executeUpdate();
                try ( ResultSet rows = sql.executeQuery( "SELECT words FROM large_text_arrays WHERE id = 1" ) ) {
                    assertTrue( rows.next() );
                    Array array = rows.getArray( 1 );
                    assertNotNull( array );
                    Object[] values = (Object[]) array.getArray();
                    assertEquals( 2, values.length );
                    assertTrue( text.equals( values[0] ), "Large array element changed" );
                    assertEquals( "tail", values[1] );
                    assertFalse( rows.next() );
                }
            } finally {
                sql.executeUpdate( "DROP TABLE large_text_arrays" );
            }
        }
    }


    private static void assertStoredText( PreparedStatement read, int id, String expected ) throws SQLException {
        read.setInt( 1, id );
        try ( ResultSet rows = read.executeQuery() ) {
            assertTrue( rows.next(), "Missing row " + id );
            String actual = rows.getString( 1 );
            assertNotNull( actual );
            assertEquals( -1, Arrays.mismatch( expected.getBytes( UTF_8 ), actual.getBytes( UTF_8 ) ),
                    "First differing UTF-8 byte in row " + id );
            assertFalse( rows.next() );
        }
    }

}

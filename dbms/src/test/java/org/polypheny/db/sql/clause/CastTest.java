/*
 * Copyright 2019-2024 The Polypheny Project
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

package org.polypheny.db.sql.clause;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.PolyphenyDb;
import org.polypheny.db.TestHelper;

@SuppressWarnings({ "SqlDialectInspection", "SqlNoDataSourceInspection" })
public class CastTest {

    @BeforeAll
    public static void start() throws SQLException {
        // Ensures that Polypheny-DB is running
        //noinspection ResultOfMethodCallIgnored
        TestHelper.getInstance();
    }


    @Test
    public void floatToIntTest() {
        List<Object[]> data = List.of(
                new Object[][]{ new Object[]{ 1 } }
        );

        TestHelper.executeSql(
                ( c, s ) -> TestHelper.checkResultSet( s.executeQuery( "SELECT CAST(1.1 as INTEGER)" ), data, true, true ),
                ( c, s ) -> TestHelper.checkResultSet( s.executeQuery( "SELECT CAST('1.1' as INTEGER)" ), data, true, true ),
                ( c, s ) -> c.commit()
        );
    }


    @Test
    public void nullAsTest() {
        List<Object[]> data = List.of(
                new Object[][]{ new Object[]{ null } }
        );

        TestHelper.executeSql(
                ( c, s ) -> TestHelper.checkResultSet( s.executeQuery( "SELECT CAST(null as INTEGER)" ), data, true ),
                ( c, s ) -> TestHelper.checkResultSet( s.executeQuery( "SELECT CAST(null as VARCHAR)" ), data, true ),
                ( c, s ) -> c.commit()
        );
    }


    @Test
    @Tag("adapter")
    public void boundedCharacterCastsCountUnicodeCodePoints() throws SQLException {
        try ( var jdbc = new TestHelper.JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            try ( PreparedStatement query = jdbc.getConnection().prepareStatement( """
                    SELECT CAST(? AS VARCHAR(1)), CAST(? AS CHAR(2)), CAST(? AS VARCHAR(2)),
                           CHAR_LENGTH(CAST('😀a' AS VARCHAR(1))), CHARACTER_LENGTH(CAST('😀' AS CHAR(2)))
                    """ ) ) {
                query.setString( 1, "😀ab" );
                query.setString( 2, "😀" );
                query.setString( 3, "a😀z" );
                TestHelper.checkResultSet( query.executeQuery(), List.<Object[]>of( new Object[]{ "😀", "😀 ", "a😀", 1, 2 } ) );
                query.setNull( 1, Types.VARCHAR );
                query.setNull( 2, Types.VARCHAR );
                query.setNull( 3, Types.VARCHAR );
                TestHelper.checkResultSet( query.executeQuery(), List.<Object[]>of( new Object[]{ null, null, null, 1, 2 } ) );
            }

            sql.executeUpdate( "CREATE TABLE unicode_cast (id INTEGER PRIMARY KEY, label VARCHAR(16))" );
            try {
                sql.executeUpdate( "INSERT INTO unicode_cast VALUES (1, '😀a'), (2, '😁b'), (3, 'a😀z'), (4, 'é'), (5, NULL)" );
                TestHelper.checkResultSet( sql.executeQuery( """
                        SELECT id, CAST(label AS VARCHAR(1)), CAST(label AS VARCHAR(2)), CAST(label AS CHAR(2)),
                               CHAR_LENGTH(CAST(label AS VARCHAR(1))), CHARACTER_LENGTH(CAST(label AS CHAR(2))),
                               SUBSTRING(label FROM 1 FOR CHAR_LENGTH(label))
                        FROM unicode_cast ORDER BY id
                        """ ), List.of( new Object[]{ 1, "😀", "😀a", "😀a", 1, 2, "😀a" }, new Object[]{ 2, "😁", "😁b", "😁b", 1, 2, "😁b" },
                        new Object[]{ 3, "a", "a😀", "a😀", 1, 2, "a😀z" }, new Object[]{ 4, "é", "é", "é ", 1, 2, "é" }, new Object[]{ 5, null, null, null, null, null, null } ) );
                TestHelper.checkResultSet( sql.executeQuery( "SELECT id FROM unicode_cast WHERE CAST(label AS VARCHAR(1)) = '😀'" ),
                        List.<Object[]>of( new Object[]{ 1 } ) );
                TestHelper.checkResultSet( sql.executeQuery( """
                        SELECT SUBSTRING(label FROM 2 FOR 1), SUBSTRING(label FROM 2) FROM unicode_cast WHERE id = 3
                        """ ), List.<Object[]>of( new Object[]{ "😀", "😀z" } ) );
                TestHelper.checkResultSet( sql.executeQuery( """
                        SELECT CAST(CASE WHEN id = 1 THEN '😀' ELSE '😁' END AS VARCHAR(1))
                        FROM unicode_cast WHERE id IN (1, 2) ORDER BY id
                        """ ), List.of( new Object[]{ "😀" }, new Object[]{ "😁" } ) );
                sql.executeUpdate( "INSERT INTO unicode_cast VALUES (6, '\n😀x'), (7, '')" );
                TestHelper.checkResultSet( sql.executeQuery( "SELECT CAST(label AS VARCHAR(2)) FROM unicode_cast WHERE id >= 5 ORDER BY id" ),
                        List.of( new Object[]{ null }, new Object[]{ "\n😀" }, new Object[]{ "" } ) );
            } finally {
                sql.executeUpdate( "DROP TABLE unicode_cast" );
            }
        }
    }


    @Test
    @Tag("adapter")
    public void unboundedHsqldbCastsPreserveTheEntireColumnValue() throws SQLException {
        assumeTrue( "hsqldb".equalsIgnoreCase( PolyphenyDb.defaultStoreName ) );
        String text = "x".repeat( 20000 ) + "y";
        byte[] bytes = new byte[20001];
        bytes[20000] = 1;
        try ( var jdbc = new TestHelper.JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE wide_cast (id INTEGER PRIMARY KEY, s VARCHAR(40000), b VARBINARY(40000))" );
            try {
                try ( PreparedStatement insert = jdbc.getConnection().prepareStatement( "INSERT INTO wide_cast VALUES (1, ?, ?)" ) ) {
                    insert.setString( 1, text );
                    insert.setBytes( 2, bytes );
                    insert.executeUpdate();
                }
                try ( ResultSet row = sql.executeQuery( "SELECT CAST(s AS TEXT), CAST(s AS VARCHAR), CAST(b AS VARBINARY), CAST(s AS VARCHAR(3)) FROM wide_cast" ) ) {
                    assertTrue( row.next() );
                    assertEquals( text.length(), row.getString( 1 ).length() );
                    assertEquals( text, row.getString( 1 ) );
                    assertEquals( text, row.getString( 2 ) );
                    assertArrayEquals( bytes, row.getBytes( 3 ) );
                    assertEquals( "xxx", row.getString( 4 ) );
                    assertFalse( row.next() );
                }
                try ( PreparedStatement query = jdbc.getConnection().prepareStatement( "SELECT id FROM wide_cast WHERE CAST(s AS TEXT) = CAST(? AS VARCHAR)" ) ) {
                    query.setString( 1, "x".repeat( text.length() ) );
                    try ( ResultSet rows = query.executeQuery() ) {
                        assertFalse( rows.next(), "Different final characters must not compare equal" );
                    }
                }
                String prefix = "😀".repeat( 16385 );
                try ( PreparedStatement insert = jdbc.getConnection().prepareStatement( "INSERT INTO wide_cast (id, s) VALUES (2, ?)" ) ) {
                    insert.setString( 1, prefix + "x" );
                    insert.executeUpdate();
                }
                TestHelper.checkResultSet( sql.executeQuery( "SELECT CAST(s AS VARCHAR(16385)) FROM wide_cast WHERE id = 2" ),
                        List.<Object[]>of( new Object[]{ prefix } ) );
            } finally {
                sql.executeUpdate( "DROP TABLE wide_cast" );
            }
        }
    }

}

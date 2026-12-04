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
            } finally {
                sql.executeUpdate( "DROP TABLE wide_cast" );
            }
        }
    }

}

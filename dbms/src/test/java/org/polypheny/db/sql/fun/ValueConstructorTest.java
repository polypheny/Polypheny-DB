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

package org.polypheny.db.sql.fun;

import com.google.common.collect.ImmutableList;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;


@SuppressWarnings({ "SqlDialectInspection", "SqlNoDataSourceInspection" })
@Slf4j
@Tag("adapter")
public class ValueConstructorTest {


    @BeforeAll
    public static void start() throws SQLException {
        // Ensures that Polypheny-DB is running
        //noinspection ResultOfMethodCallIgnored
        TestHelper.getInstance();
    }

    // --------------- Tests ---------------


    @Test
    public void binaryValuesCompareAndGroupByContent() throws SQLException {
        try ( TestHelper.JdbcConnection jdbc = new TestHelper.JdbcConnection( true ); Statement statement = jdbc.getConnection().createStatement() ) {
            TestHelper.checkResultSet(
                    statement.executeQuery( "SELECT X'00' = X'68', X'00' <> X'68', X'00' < X'68', X'80' > X'7F'" ),
                    ImmutableList.of( new Object[]{ false, true, true, true } ) );
            TestHelper.checkResultSet(
                    statement.executeQuery( "SELECT COUNT(*) FROM (VALUES (X'68'), (X'FF'), (X'00'), (X'00')) AS t(v) GROUP BY v ORDER BY v" ),
                    ImmutableList.of( new Object[]{ 2L }, new Object[]{ 1L }, new Object[]{ 1L } ) );
        }
    }


    @Test
    public void equalDecimalsWithDifferentScalesGroupTogether() throws SQLException {
        try ( TestHelper.JdbcConnection jdbc = new TestHelper.JdbcConnection( true ); Statement statement = jdbc.getConnection().createStatement() ) {
            String decimals = "(SELECT CAST(s AS DECIMAL(19,5)) AS n FROM (VALUES ('1.0'), ('1.00'), ('1.10')) AS v(s)) AS t";
            TestHelper.checkResultSet( statement.executeQuery( "SELECT COUNT(*) FROM " + decimals + " GROUP BY n ORDER BY n" ),
                    ImmutableList.of( new Object[]{ 2L }, new Object[]{ 1L } ) );
            TestHelper.checkResultSet( statement.executeQuery( "SELECT COUNT(*) FROM (SELECT DISTINCT n FROM " + decimals + ") AS d" ),
                    ImmutableList.of( new Object[]{ 2L } ) );
            TestHelper.checkResultSet( statement.executeQuery( "SELECT COUNT(*) FROM (SELECT 1.0 UNION SELECT 1.00) AS u" ),
                    ImmutableList.of( new Object[]{ 1L } ) );
        }
    }


    @Test
    public void joinMatchesEquivalentBigintAndDecimalKeys() throws SQLException {
        try ( TestHelper.JdbcConnection jdbc = new TestHelper.JdbcConnection( true ); Statement statement = jdbc.getConnection().createStatement() ) {
            TestHelper.checkResultSet( statement.executeQuery( """
                    SELECT l.id, r.id
                    FROM (VALUES (1, CAST(10 AS BIGINT)), (2, CAST(NULL AS BIGINT)), (3, CAST(9007199254740993 AS BIGINT))) AS l(id, n)
                    LEFT JOIN (VALUES (4, 10.00), (5, 10.02), (6, CAST(NULL AS DECIMAL(19,2))), (7, 9007199254740993.00)) AS r(id, d)
                    ON l.n = r.d ORDER BY l.id, r.id
                    """ ), ImmutableList.of( new Object[]{ 1, 4 }, new Object[]{ 2, null }, new Object[]{ 3, 7 } ) );
        }
    }


    @Test
    public void testRowConstructor() throws SQLException {
        try ( TestHelper.JdbcConnection polyphenyDbConnection = new TestHelper.JdbcConnection( true ) ) {
            Connection connection = polyphenyDbConnection.getConnection();
            try ( Statement statement = connection.createStatement() ) {
                List<Object[]> expectedResult = ImmutableList.of(
                        new Object[]{ 1, "Alice", "Data Analyst" } // A row with these values is expected
                );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT ROW(1, 'Alice', 'Data Analyst')" ),
                        expectedResult,
                        true
                );
            }
        }
    }


    @Test
    public void testAccessArrayElements() throws SQLException {
        try ( TestHelper.JdbcConnection polyphenyDbConnection = new TestHelper.JdbcConnection( true ) ) {
            Connection connection = polyphenyDbConnection.getConnection();
            try ( Statement statement = connection.createStatement() ) {
                List<Object[]> expectedResult = ImmutableList.of(
                        new Object[]{ "Alice" } // Expecting to retrieve the second element from the array
                );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT ARRAY['Hans', 'Alice', 'Bob'][2] AS secondElement" ),
                        expectedResult,
                        true
                );
            }
        }
    }

}

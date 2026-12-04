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


import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.PolyImplementation;
import org.polypheny.db.ResultIterator;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.core.Join;
import org.polypheny.db.algebra.core.JoinAlgType;
import org.polypheny.db.algebra.rules.FilterJoinRule;
import org.polypheny.db.plan.hep.HepPlanner;
import org.polypheny.db.plan.hep.HepProgramBuilder;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.entity.PolyValue;


@SuppressWarnings({ "SqlDialectInspection", "SqlNoDataSourceInspection" })
@Slf4j
@Tag("adapter")
public class SelectTest {


    @BeforeAll
    public static void start() throws SQLException {
        // Ensures that Polypheny-DB is running
        //noinspection ResultOfMethodCallIgnored
        TestHelper.getInstance();
        addTestData();
    }


    private static void addTestData() throws SQLException {
        try ( JdbcConnection jdbcConnection = new JdbcConnection( false ) ) {
            Connection connection = jdbcConnection.getConnection();
            try ( Statement statement = connection.createStatement() ) {
                statement.executeUpdate( "CREATE TABLE TableA(ID INTEGER NOT NULL, NAME VARCHAR(20), AGE INTEGER, PRIMARY KEY (ID))" );
                statement.executeUpdate( "INSERT INTO TableA VALUES (12, 'Name1', 60)" );
                statement.executeUpdate( "INSERT INTO TableA VALUES (15, 'Name2', 24)" );
                statement.executeUpdate( "INSERT INTO TableA VALUES (99, 'Name3', 11)" );

                statement.executeUpdate( "CREATE TABLE TableB(  ID INTEGER NOT NULL, NAME VARCHAR(20), AGE INTEGER, PRIMARY KEY (ID) )" );
                statement.executeUpdate( "INSERT INTO TableB VALUES (15, 'Name2', 24)" );
                statement.executeUpdate( "INSERT INTO TableB VALUES (25, 'Name4', 40)" );
                statement.executeUpdate( "INSERT INTO TableB VALUES (98, 'Name3', 20)" );

                statement.executeUpdate( "CREATE TABLE TableC(  ID INTEGER NOT NULL, category VARCHAR(2), Tid BIGINT, PRIMARY KEY (ID) )" );
                statement.executeUpdate( "INSERT INTO TableC VALUES (15, 'AB', 8200)" );
                statement.executeUpdate( "INSERT INTO TableC VALUES (25, 'AB', 8201)" );
                statement.executeUpdate( "INSERT INTO TableC VALUES (98, 'AC', 8203)" );

                connection.commit();
            }
        }

    }


    @Test
    public void groupByUnnamedInnerAggregate() throws SQLException {
        String sql = "SELECT n, COUNT(*) FROM (SELECT category, COUNT(*) FROM TableC GROUP BY category) AS t(k, n) GROUP BY n ORDER BY n";
        try ( JdbcConnection connection = new JdbcConnection( true );
                Statement statement = connection.getConnection().createStatement();
                ResultSet rows = statement.executeQuery( sql ) ) {
            TestHelper.checkResultSet( rows, ImmutableList.of( new Object[]{ 1L, 1L }, new Object[]{ 2L, 1L } ), true );
        }
    }


    @Test
    public void sixWayJoinPreservesNullExtendedRowsAndMultiplicity() throws SQLException {
        String sql = "SELECT a.id, COUNT(c.id), COUNT(d.id) FROM TableA a "
                + "JOIN TableA a2 ON a.id = a2.id JOIN TableA a3 ON a2.id = a3.id "
                + "LEFT JOIN TableC c ON c.category = 'AB' AND a3.id = 15 "
                + "LEFT JOIN TableB b ON b.id = c.id LEFT JOIN TableB d ON d.id = b.id "
                + "GROUP BY a.id ORDER BY a.id";
        try ( JdbcConnection connection = new JdbcConnection( true );
                Statement statement = connection.getConnection().createStatement();
                ResultSet rows = statement.executeQuery( sql ) ) {
            TestHelper.checkResultSet( rows, ImmutableList.of(
                    new Object[]{ 12, 0L, 0L }, new Object[]{ 15, 2L, 2L }, new Object[]{ 99, 0L, 0L } ), true );
        }
    }


    @Test
    public void multiJoinPreservesColumnsFromDifferentLookupTables() {
        String sql = """
                SELECT x.label, y.category
                FROM (SELECT a.id, b.name AS label FROM TableA a JOIN TableB b ON a.id = b.id ORDER BY a.id FETCH FIRST 2 ROWS ONLY) x
                JOIN (SELECT a.id, c.category FROM TableA a JOIN TableC c ON a.id = c.id ORDER BY a.id FETCH FIRST 2 ROWS ONLY) y ON x.id = y.id
                JOIN TableA p ON x.id = p.id
                JOIN TableB q ON q.id = p.id
                JOIN TableC r ON r.id = q.id
                """;
        TestHelper.executeSql( ( c, s ) -> TestHelper.checkResultSet( s.executeQuery( sql ),
                List.<Object[]>of( new Object[]{ "Name2", "AB" } ) ) );
    }


    @Test
    public void disjunctiveJoinExposesOnlySharedKeys() {
        Transaction trx = TestHelper.getInstance().getTransaction();
        try {
            AlgBuilder builder = AlgBuilder.create( trx.createStatement() );
            builder.relScan( "public", "TableA" ).relScan( "public", "TableB" ).join( JoinAlgType.INNER, builder.literal( true ) );
            AlgNode cross = builder.peek();
            RexNode key = builder.equals( builder.field( 0 ), builder.field( 3 ) );
            RexNode first = builder.and( key, builder.isNotNull( builder.field( 1 ) ) );
            RexNode second = builder.isNull( builder.field( 4 ) );
            for ( boolean shared : List.of( true, false ) ) {
                RexNode condition = builder.or( first, shared ? builder.and( key, second ) : second );
                HepPlanner planner = new HepPlanner( new HepProgramBuilder().addRuleInstance( FilterJoinRule.FILTER_ON_JOIN ).build() );
                planner.setRoot( builder.push( cross ).filter( condition ).build() );
                Join join = (Join) planner.findBestExp();
                assertEquals( shared ? List.of( 0 ) : List.of(), join.analyzeCondition().leftKeys );
                assertEquals( shared ? List.of( 0 ) : List.of(), join.analyzeCondition().rightKeys );
            }
        } finally {
            trx.rollback( "Test completed" );
        }
    }


    @Test
    public void disjunctiveJoinPreservesNullsAndMultiplicity() {
        String from = """
                FROM (VALUES (1, 1), (1, 1), (2, 0), (CAST(NULL AS INTEGER), 1)) AS a(k, x),
                     (VALUES (1, 1), (2, 1), (3, 0), (CAST(NULL AS INTEGER), 1)) AS b(k, y)
                """;
        TestHelper.executeSql( ( c, s ) -> {
            TestHelper.checkResultSet( s.executeQuery( "SELECT COUNT(*) " + from
                    + "WHERE (a.k = b.k AND a.x = 1) OR (a.k = b.k AND b.y = 1)" ), List.<Object[]>of( new Object[]{ 3L } ) );
            TestHelper.checkResultSet( s.executeQuery( "SELECT COUNT(*) " + from
                    + "WHERE (a.k = b.k AND a.x = 1) OR b.y = 0" ), List.<Object[]>of( new Object[]{ 6L } ) );
        } );
    }


    @Test
    public void nullableJoinKeysPreserveSqlEqualityAndDuplicateMatches() throws SQLException {
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE TABLE nullable_join_keys(id INTEGER NOT NULL, k VARCHAR(8), g INTEGER, PRIMARY KEY(id))" );
            try {
                sql.executeUpdate( "INSERT INTO nullable_join_keys VALUES (1,NULL,10),(2,NULL,10),(3,NULL,11),(4,'x',10),(5,'x',11),(6,'only',NULL)" );
                String select = "SELECT a.id, COUNT(*) FROM nullable_join_keys a JOIN nullable_join_keys b ON ";
                String group = " GROUP BY a.id ORDER BY a.id";
                TestHelper.checkResultSet( sql.executeQuery( select + "a.k = b.k" + group ),
                        List.of( new Object[]{ 4, 2L }, new Object[]{ 5, 2L }, new Object[]{ 6, 1L } ) );
                TestHelper.checkResultSet( sql.executeQuery( select + "a.k IS NOT DISTINCT FROM b.k" + group ),
                        List.of( new Object[]{ 1, 3L }, new Object[]{ 2, 3L }, new Object[]{ 3, 3L },
                                new Object[]{ 4, 2L }, new Object[]{ 5, 2L }, new Object[]{ 6, 1L } ) );
                TestHelper.checkResultSet( sql.executeQuery( select + "a.g = b.g AND a.k IS NOT DISTINCT FROM b.k" + group ),
                        List.of( new Object[]{ 1, 2L }, new Object[]{ 2, 2L }, new Object[]{ 3, 1L },
                                new Object[]{ 4, 1L }, new Object[]{ 5, 1L } ) );
                String outer = "SELECT a.id, COUNT(b.id) FROM nullable_join_keys a LEFT JOIN nullable_join_keys b ON ";
                TestHelper.checkResultSet( sql.executeQuery( outer + "a.k = b.k" + group ),
                        List.of( new Object[]{ 1, 0L }, new Object[]{ 2, 0L }, new Object[]{ 3, 0L },
                                new Object[]{ 4, 2L }, new Object[]{ 5, 2L }, new Object[]{ 6, 1L } ) );
            } finally {
                sql.executeUpdate( "DROP TABLE nullable_join_keys" );
            }
        }
    }


    @Test
    public void selectNullTest() throws SQLException {
        String select = "SELECT NULL";

        try ( TestHelper.JdbcConnection polyphenyDbConnection = new TestHelper.JdbcConnection( true ) ) {
            Connection connection = polyphenyDbConnection.getConnection();
            try ( Statement statement = connection.createStatement() ) {
                statement.execute( select );
            }
        }
    }


    @AfterAll
    public static void stop() throws SQLException {
        try ( JdbcConnection jdbcConnection = new JdbcConnection( true ) ) {
            Connection connection = jdbcConnection.getConnection();
            try ( Statement statement = connection.createStatement() ) {
                statement.executeUpdate( "DROP TABLE TableA" );
                statement.executeUpdate( "DROP TABLE TableB" );
                statement.executeUpdate( "DROP TABLE TableC" );

            }
            connection.commit();
        }
    }

    // --------------- Tests ---------------


    @Test
    public void textEqualityPreservesFullValues() throws SQLException {
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement statement = jdbc.getConnection().createStatement() ) {
            statement.executeUpdate( "CREATE TABLE text_equality (id INTEGER PRIMARY KEY, name TEXT NOT NULL)" );
            try {
                statement.executeUpdate( "INSERT INTO text_equality VALUES (1, 'beat'), (2, 'bronx'), (3, 'bern'), (4, 'julia')" );
                String select = "SELECT * FROM text_equality WHERE ";
                List<Object[]> expected = List.<Object[]>of( new Object[]{ 2, "bronx" } );
                TestHelper.checkResultSet( statement.executeQuery( select + "name = 'bronx'" ), expected );
                TestHelper.checkResultSet( statement.executeQuery( select + "'bronx' = name" ), expected );
                TestHelper.checkResultSet( statement.executeQuery( select + "'bro' = name" ), List.of() );
            } finally {
                statement.executeUpdate( "DROP TABLE text_equality" );
            }
        }
    }


    @Test
    public void nestedSelect() throws SQLException {
        try ( TestHelper.JdbcConnection polyphenyDbConnection = new TestHelper.JdbcConnection( true ) ) {
            Connection connection = polyphenyDbConnection.getConnection();
            try ( Statement statement = connection.createStatement() ) {
                // All with Inner Select
                // ALL is only supported if expand = false
                /*List<Object[]> expectedResult = ImmutableList.of(
                        new Object[]{ 12, "Name1" },
                        new Object[]{ 15, "Name2" }
                );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT TableA.id, TableA.name FROM  TableA WHERE TableA.age > ALL (SELECT age FROM TableB WHERE TableB.name = 'Name3')" ),
                        expectedResult,
                        true
                );

                // SOME with Inner Select
                List<Object[]> expectedResult = ImmutableList.of(
                        new Object[]{ 99, "Name3" }
                );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT TableA.id, TableA.name FROM  TableA WHERE  TableA.age < SOME (SELECT age FROM TableB WHERE TableB.name = 'Name3')" ),
                        expectedResult
                );

                // ANY with inner select
                List<Object[]> expectedResult = ImmutableList.of(
                        new Object[]{ 12, "Name1" },
                        new Object[]{ 15, "Name2" }
                );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT TableA.id, TableA.name FROM  TableA WHERE TableA.age > ANY (SELECT age FROM TableB WHERE TableB.name = 'Name3')" ),
                        expectedResult,
                        true
                );*/

                //NOT IN (SUB-QUERY)
                List<Object[]> expectedResult = ImmutableList.of(
                        new Object[]{ 12, "Name1" },
                        new Object[]{ 15, "Name2" },
                        new Object[]{ 99, "Name3" }
                );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT TableA.id, TableA.name FROM TableA WHERE TableA.age NOT IN (SELECT age FROM TableB WHERE TableB.name = 'Name3')" ),
                        expectedResult,
                        true
                );

                // IN(SUB-QUERY)
                expectedResult = ImmutableList.of(
                        new Object[]{ 12, "Name1" },
                        new Object[]{ 99, "Name3" }
                );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT TableA.id, TableA.name FROM TableA WHERE TableA.age NOT IN (SELECT age FROM TableB WHERE TableB.name = 'Name2')" ),
                        expectedResult,
                        true
                );

                // IN(value)
                expectedResult = ImmutableList.of(
                        new Object[]{ 12, "Name1" },
                        new Object[]{ 99, "Name3" }
                );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT TableA.id, TableA.name FROM TableA WHERE TableA.age IN (60,11,50)" ),
                        expectedResult,
                        true
                );

                // NOT IN(value)
                expectedResult = ImmutableList.of(
                        new Object[]{ 12, "Name1" },
                        new Object[]{ 15, "Name2" }
                );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT TableA.id, TableA.name FROM TableA WHERE TableA.age NOT IN (11)" ),
                        expectedResult,
                        true
                );
            }
        }
    }


    @Test
    public void existsSelect() throws SQLException {
        try ( TestHelper.JdbcConnection polyphenyDbConnection = new TestHelper.JdbcConnection( true ) ) {
            Connection connection = polyphenyDbConnection.getConnection();
            try ( Statement statement = connection.createStatement() ) {
                List<Object[]> expectedResult = ImmutableList.of(
                        new Object[]{ 98 }
                );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT id FROM TABLEC WHERE category='AC' AND EXISTS (SELECT * FROM TABLEB WHERE age > 19 AND TABLEB.id = TABLEC.id)" ),
                        expectedResult
                );
            }
        }
    }


    @Test
    public void getRowsTest() {
        Transaction trx = TestHelper.getInstance().getTransaction();
        org.polypheny.db.transaction.Statement statement = trx.createStatement();

        AlgBuilder builder = AlgBuilder.create( statement );

        AlgNode scan = builder.relScan( "public", "TableC" ).build();
        PolyImplementation impl = statement.getQueryProcessor().prepareQuery( AlgRoot.of( scan, Kind.SELECT ), false );

        ResultIterator iter = impl.execute( statement, 2 );
        List<List<PolyValue>> first = iter.getNextBatch();
        List<List<PolyValue>> others = iter.getNextBatch();

        assertEquals( 2, first.size() );
        assertEquals( 1, others.size() );
        iter.close();
        trx.commit();
    }


    @Test
    public void databaseTest() throws SQLException {
        String sql = "SELECT * FROM APP.public.TableC";

        try ( TestHelper.JdbcConnection polyphenyDbConnection = new TestHelper.JdbcConnection( true ) ) {
            Connection connection = polyphenyDbConnection.getConnection();
            try ( Statement statement = connection.createStatement() ) {
                List<Object[]> expectedResult = ImmutableList.of(
                        new Object[]{ 15, "AB", 8200 },
                        new Object[]{ 25, "AB", 8201 },
                        new Object[]{ 98, "AC", 8203 }
                );
                TestHelper.checkResultSet(
                        statement.executeQuery( sql ),
                        expectedResult,
                        true
                );
            }
        }
    }


    @Test
    public void insertUpdateTest() throws SQLException {
        try ( TestHelper.JdbcConnection polyphenyDbConnection = new TestHelper.JdbcConnection( true );
                Statement statement = polyphenyDbConnection.getConnection().createStatement() ) {
            statement.executeUpdate( "CREATE TABLE select_insert_update_test "
                    + "(column1 INT NOT NULL, column2 VARCHAR(255), column3 INT, PRIMARY KEY (column1))" );
            try {
                statement.executeUpdate( "INSERT INTO select_insert_update_test (column1, column2, column3) "
                        + "VALUES (1, 'v1', 100), (2, 'v2', 200), (3, 'v3', 300)" );
                statement.executeUpdate( "UPDATE select_insert_update_test SET column2 = 'foo' WHERE column1 = 1 AND column3 = 100" );
            } finally {
                statement.executeUpdate( "DROP TABLE select_insert_update_test" );
            }
        }
    }


    @Test
    public void selectNotInSubqueryTest() throws SQLException {
        try ( TestHelper.JdbcConnection polyphenyDbConnection = new TestHelper.JdbcConnection( true ) ) {
            Connection connection = polyphenyDbConnection.getConnection();
            try ( Statement statement = connection.createStatement() ) {
                statement.executeUpdate( "DROP TABLE IF EXISTS partsupp" );
                statement.executeUpdate( "DROP TABLE IF EXISTS supplier" );
                statement.executeUpdate( "CREATE TABLE partsupp ( ps_partkey INTEGER NOT NULL, ps_suppkey INTEGER NOT NULL, PRIMARY KEY (ps_partkey, ps_suppkey) );" );
                statement.executeUpdate( "CREATE TABLE supplier ( s_suppkey INTEGER PRIMARY KEY, s_comment VARCHAR(101) NOT NULL )" );
                statement.executeUpdate( "INSERT INTO partsupp VALUES (1, 1)" );
                statement.executeUpdate( "INSERT INTO supplier VALUES (1, '')" );
                ResultSet rs = statement.executeQuery( "SELECT * FROM partsupp WHERE ps_suppkey NOT IN (SELECT s_suppkey FROM supplier WHERE s_comment <> '')" );
                assertTrue( rs.next() );
            }
        }
    }

}

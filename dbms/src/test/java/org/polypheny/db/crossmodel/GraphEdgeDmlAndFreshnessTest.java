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

package org.polypheny.db.crossmodel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.cypher.CypherTestTemplate;
import org.polypheny.db.transaction.ConcurrencyTestUtils;


@Tag("adapter")
class GraphEdgeDmlAndFreshnessTest {

    @Test
    void edgeSubqueryUpdatesAndDeletesEachMatchingTargetRowOnce() throws Exception {
        TestHelper.getInstance();
        String graph = "edgepredgraph";
        String replica = "edgepredreplica";
        String target = "public.edgepredtarget";
        String matches = " WHERE name IN (SELECT label FROM " + graph + ".\"a->b\"";
        var direct = RuntimeConfig.CROSS_MODEL_DIRECT_EDGE_SCAN;
        boolean previous = direct.getBoolean();
        CypherTestTemplate.createGraph( graph );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            CypherTestTemplate.execute( "CREATE (a:a)-[:R]->(b:b), (a)-[:R]->(b), (a)-[:S]->(b), (b)-[:X]->(a)", graph );
            TestHelper.addHsqldb( replica, sql );
            try {
                for ( boolean enabled : List.of( false, true ) ) {
                    direct.setBoolean( enabled );
                    sql.executeUpdate( "CREATE TABLE " + target + " (name VARCHAR(30), qty INTEGER, id INTEGER PRIMARY KEY) ON STORE hsqldb" );
                    sql.executeUpdate( "ALTER TABLE " + target + " PARTITION BY HASH (id) PARTITIONS 2" );
                    sql.executeUpdate( "ALTER TABLE " + target + " ADD PLACEMENT ON STORE " + replica );
                    sql.executeUpdate( "INSERT INTO " + target + " VALUES ('R',0,1),('R',0,2),('S',0,3),('X',0,4),(NULL,0,5)" );
                    int updated = sql.executeUpdate( "UPDATE " + target + " SET qty=qty+1" + matches + ")" );
                    assertEquals( List.of( "1", "1", "1", "0", "0" ), column( sql, "SELECT qty FROM " + target + " ORDER BY id" ) );
                    int deleted = sql.executeUpdate( "DELETE FROM " + target + matches + " WHERE label='R')" );
                    assertEquals( List.of( "3", "4", "5" ), column( sql, "SELECT id FROM " + target + " ORDER BY id" ) );
                    assertEquals( 0, sql.executeUpdate( "UPDATE " + target + " SET qty=qty+1" + matches + " WHERE label='ABSENT')" ) );
                    assertEquals( 0, sql.executeUpdate( "DELETE FROM " + target + matches + " WHERE label='ABSENT')" ) );
                    sql.executeUpdate( "ALTER TABLE " + target + " DROP PLACEMENT ON STORE hsqldb" );
                    assertEquals( List.of( "3", "4", "5" ), column( sql, "SELECT id FROM " + target + " ORDER BY id" ) );
                    assertEquals( List.of( "1", "0", "0" ), column( sql, "SELECT qty FROM " + target + " ORDER BY id" ) );
                    assertEquals( List.of( 3, 2 ), List.of( updated, deleted ) );
                    sql.executeUpdate( "DROP TABLE " + target );
                }
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS " + target );
                TestHelper.dropAdapter( replica, sql );
            }
        } finally {
            direct.setBoolean( previous );
            CypherTestTemplate.deleteData( graph );
        }
    }


    @Test
    void edgePredicateAndAssignmentCanUseDifferentVerticalFragments() throws Exception {
        TestHelper.getInstance();
        String graph = "edgepredvertical";
        String target = "public.edgepredsplit";
        String replica = "edgeqtyfragment";
        String matches = " WHERE name IN (SELECT label FROM " + graph + ".\"a->b\")";
        CypherTestTemplate.createGraph( graph );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            TestHelper.addHsqldb( replica, sql );
            try {
                CypherTestTemplate.execute( "CREATE (:a)-[:R]->(:b)", graph );
                sql.executeUpdate( "CREATE TABLE " + target + " (name VARCHAR(30), qty INTEGER, id INTEGER PRIMARY KEY) ON STORE hsqldb" );
                sql.executeUpdate( "INSERT INTO " + target + " VALUES ('R',11,1),('X',22,2)" );
                sql.executeUpdate( "ALTER TABLE " + target + " ADD PLACEMENT (id,qty) ON STORE " + replica );
                sql.executeUpdate( "ALTER TABLE " + target + " MODIFY PLACEMENT DROP COLUMN qty ON STORE hsqldb" );
                assertEquals( 1, sql.executeUpdate( "UPDATE " + target + " SET qty=qty+1" + matches ) );
                assertEquals( List.of( "12", "22" ), column( sql, "SELECT qty FROM " + target + " ORDER BY id" ) );
                assertEquals( 1, sql.executeUpdate( "DELETE FROM " + target + matches ) );
                assertEquals( 0, sql.executeUpdate( "DELETE FROM " + target + matches ) );
                assertEquals( List.of( "22" ), column( sql, "SELECT qty FROM " + target ) );
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS " + target );
                TestHelper.dropAdapter( replica, sql );
            }
        } finally {
            CypherTestTemplate.deleteData( graph );
        }
    }


    @Test
    void distinctRowsWithTheSameDeclaredKeyAreModifiedSeparately() throws Exception {
        TestHelper.getInstance();
        String graph = "edgepredduplicate";
        String target = "public.edgepredambiguous";
        String read = " WHERE name IN (SELECT label FROM " + graph + ".\"a->b\" WHERE label=?)";
        var enforcement = RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT;
        boolean previous = enforcement.getBoolean();
        enforcement.setBoolean( false );
        CypherTestTemplate.createGraph( graph );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            try {
                CypherTestTemplate.execute( "CREATE (:a)-[:R]->(:b)", graph );
                sql.executeUpdate( "CREATE TABLE " + target + " (id INTEGER PRIMARY KEY, name VARCHAR(30), qty INTEGER)" );
                sql.executeUpdate( "INSERT INTO " + target + " VALUES (7,'R',11),(7,'X',22)" );
                try ( var update = jdbc.getConnection().prepareStatement( "UPDATE " + target + " SET qty=qty+1" + read );
                        var delete = jdbc.getConnection().prepareStatement( "DELETE FROM " + target + read ) ) {
                    update.setString( 1, "R" );
                    assertEquals( 1, update.executeUpdate() );
                    update.setString( 1, "X" );
                    assertEquals( 0, update.executeUpdate() );
                    assertEquals( List.of( "12", "22" ), column( sql, "SELECT qty FROM " + target + " ORDER BY name" ) );
                    delete.setString( 1, "X" );
                    assertEquals( 0, delete.executeUpdate() );
                    delete.setString( 1, "R" );
                    assertEquals( 1, delete.executeUpdate() );
                }
                assertEquals( List.of( "X" ), column( sql, "SELECT name FROM " + target ) );
                assertEquals( List.of( "22" ), column( sql, "SELECT qty FROM " + target ) );
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS " + target );
            }
        } finally {
            enforcement.setBoolean( previous );
            CypherTestTemplate.deleteData( graph );
        }
    }


    @Test
    void updateFreshnessTracksCommittedGraphChanges() throws Exception {
        TestHelper helper = TestHelper.getInstance();
        String graph = "edgefreshgraph";
        String view = "public.edgefreshview";
        String delayed = "public.edgefreshdelayed";
        String source = " AS SELECT label FROM " + graph + ".\"a->b\" FRESHNESS UPDATE ";
        String read = "SELECT label FROM " + view + " ORDER BY label";
        String readDelayed = "SELECT label FROM " + delayed + " ORDER BY label";
        CypherTestTemplate.createGraph( graph );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            try {
                CypherTestTemplate.execute( "CREATE (:a)-[:R]->(:b)", graph );
                sql.executeUpdate( "CREATE MATERIALIZED VIEW " + view + source + "1" );
                sql.executeUpdate( "CREATE MATERIALIZED VIEW " + delayed + source + "2" );
                assertEquals( List.of( "R" ), column( sql, read ) );
                var tx = helper.getTransaction();
                try {
                    var result = ConcurrencyTestUtils.executeStatement( "CREATE (:a)-[:ABORTED]->(:b)", "cypher", graph, tx, helper ).get( 0 );
                    result.getException().ifPresent( e -> fail( "Cypher write failed", e ) );
                    result.getIterator().getAllRowsAndClose();
                } finally {
                    tx.rollback( null );
                }
                assertEquals( List.of( "R" ), column( sql, read ) );
                CypherTestTemplate.execute( "CREATE (:a)-[:S]->(:b)", graph );
                assertEquals( List.of( "R", "S" ), column( sql, read ) );
                assertEquals( List.of( "R" ), column( sql, readDelayed ) );
                CypherTestTemplate.execute( "MATCH (:a)-[r:R]->(:b) DELETE r", graph );
                assertEquals( List.of( "S" ), column( sql, read ) );
                assertEquals( List.of( "S" ), column( sql, readDelayed ) );
            } finally {
                sql.executeUpdate( "DROP MATERIALIZED VIEW IF EXISTS " + delayed );
                sql.executeUpdate( "DROP MATERIALIZED VIEW IF EXISTS " + view );
            }
        } finally {
            CypherTestTemplate.deleteData( graph );
        }
    }


    @Test
    void failedRefreshPreservesTheCommitAndRetriesOnTheNextGraphWrite() throws Exception {
        TestHelper.getInstance();
        String graph = "edgefreshretry";
        String edges = graph + ".\"a->b\"";
        String numeric = "public.edgenumericview";
        String labels = "public.edgelabelview";
        CypherTestTemplate.createGraph( graph );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            try {
                CypherTestTemplate.execute( "CREATE (:a)-[:`1`]->(:b)", graph );
                sql.executeUpdate( "CREATE MATERIALIZED VIEW " + numeric + " AS SELECT CAST(label AS INTEGER) AS val FROM " + edges + " FRESHNESS UPDATE 2" );
                sql.executeUpdate( "CREATE MATERIALIZED VIEW " + labels + " AS SELECT label FROM " + edges + " FRESHNESS UPDATE 1" );
                CypherTestTemplate.execute( "CREATE (:a)-[:`2`]->(:b)", graph );
                CypherTestTemplate.execute( "CREATE (:a)-[:INVALID]->(:b)", graph );
                assertEquals( List.of( "1", "2", "INVALID" ), column( sql, "SELECT label FROM " + labels + " ORDER BY label" ) );
                assertEquals( List.of( "1" ), column( sql, "SELECT val FROM " + numeric ) );
                CypherTestTemplate.execute( "MATCH (:a)-[r:INVALID]->(:b) DELETE r", graph );
                assertEquals( List.of( "1", "2" ), column( sql, "SELECT val FROM " + numeric + " ORDER BY val" ) );
            } finally {
                sql.executeUpdate( "DROP MATERIALIZED VIEW IF EXISTS " + labels );
                sql.executeUpdate( "DROP MATERIALIZED VIEW IF EXISTS " + numeric );
            }
        } finally {
            CypherTestTemplate.deleteData( graph );
        }
    }


    private static List<String> column( Statement sql, String query ) throws SQLException {
        List<String> values = new ArrayList<>();
        try ( ResultSet rows = sql.executeQuery( query ) ) {
            while ( rows.next() ) {
                values.add( rows.getString( 1 ) );
            }
        }
        return values;
    }

}

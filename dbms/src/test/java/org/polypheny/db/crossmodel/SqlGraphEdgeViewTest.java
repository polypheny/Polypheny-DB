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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonParser;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.cypher.CypherTestTemplate;
import org.polypheny.db.transaction.locking.Lockable.LockType;
import org.polypheny.db.transaction.locking.LockableImpl;
import org.polypheny.db.transaction.locking.LockableUtils;


@Tag("adapter")
class SqlGraphEdgeViewTest {

    private static final String GRAPH = "edgecrm";
    private static final String SALES = "edgesales";
    private static final String STORE = "edgeordersstore";
    private static final String EDGES = GRAPH + ".\"customer->customer\"";

    static final String CONTACT_ORDERS = """
            SELECT o.order_id, o.user_id, o.quantity
            FROM edgesales.orders o
            WHERE EXISTS (
                SELECT 1
                FROM edgecrm."customer->customer" e
                JOIN edgecrm.customer a ON a._id = e.src
                JOIN edgecrm.customer b ON b._id = e.tgt
                WHERE e.label = 'KNOWS'
                  AND CAST(JSON_VALUE(a.properties, 'lax $.id') AS INTEGER) = 1
                  AND CAST(JSON_VALUE(b.properties, 'lax $.id') AS INTEGER) = o.user_id)
            ORDER BY o.order_id
            """;


    @BeforeEach
    void createGraph() throws Exception {
        TestHelper.getInstance();
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            TestHelper.addHsqldb( "edgeprimary", sql );
        }
        CypherTestTemplate.createGraph( GRAPH, "edgeprimary" );
    }


    @AfterEach
    void dropGraph() throws Exception {
        try {
            CypherTestTemplate.deleteData( GRAPH );
        } finally {
            try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
                TestHelper.dropAdapter( "edgeprimary", sql );
            }
        }
    }


    @Test
    void directedEdgesRetainIdentityLabelsAndProperties() throws Exception {
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            CypherTestTemplate.execute( """
                    CREATE (a:customer:staff {id: 1}), (b:customer {id: 2}), (x:visitor {id: 3}),
                           (a)-[:KNOWS {weight: 1}]->(b), (a)-[:KNOWS {weight: 2}]->(b),
                           (b)-[:BACK]->(a), (b)-[:SELF]->(b), (x)-[:OUTSIDE]->(a)
                    """, GRAPH );
            Map<Integer, String> nodes = new HashMap<>();
            try ( ResultSet rows = sql.executeQuery( "SELECT _id, properties FROM " + GRAPH + ".customer" ) ) {
                while ( rows.next() ) {
                    nodes.put( JsonParser.parseString( rows.getString( 2 ) ).getAsJsonObject().get( "id" ).getAsInt(), rows.getString( 1 ) );
                }
            }
            assertEquals( Set.of( 1, 2 ), nodes.keySet() );
            Set<String> ids = new HashSet<>();
            List<Integer> weights = new ArrayList<>();
            try ( ResultSet rows = sql.executeQuery( "SELECT src,tgt,label,properties,_id FROM " + EDGES ) ) {
                while ( rows.next() ) {
                    String label = rows.getString( 3 );
                    assertTrue( ids.add( rows.getString( 5 ) ) );
                    assertEquals( nodes.get( label.equals( "KNOWS" ) ? 1 : 2 ), rows.getString( 1 ) );
                    assertEquals( nodes.get( label.equals( "BACK" ) ? 1 : 2 ), rows.getString( 2 ) );
                    if ( label.equals( "KNOWS" ) ) {
                        weights.add( JsonParser.parseString( rows.getString( 4 ) ).getAsJsonObject().get( "weight" ).getAsInt() );
                    } else {
                        assertTrue( Set.of( "SELF", "BACK" ).contains( label ) );
                    }
                }
            }
            assertEquals( 4, ids.size() );
            assertEquals( List.of( 1, 2 ), weights.stream().sorted().toList() );
            assertEquals( List.of( "KNOWS", "KNOWS" ), labels( sql, "staff->customer" ) );
            assertEquals( List.of( "BACK" ), labels( sql, "customer->staff" ) );
            assertEquals( List.of( "OUTSIDE" ), labels( sql, "visitor->customer" ) );
            assertEquals( List.of(), labels( sql, "customer->missing" ) );
        }
    }


    private static List<String> labels( Statement sql, String pair ) throws Exception {
        List<String> result = new ArrayList<>();
        try ( ResultSet rows = sql.executeQuery( "SELECT label FROM " + GRAPH + ".\"" + pair + "\"" ) ) {
            while ( rows.next() ) {
                result.add( rows.getString( 1 ) );
            }
        }
        return result;
    }


    @Test
    void sqlEdgeReadsLockTheStoredGraphWithForeignKeyEnforcement() throws Exception {
        CypherTestTemplate.execute( "CREATE (a:customer)-[:KNOWS]->(b:customer)", GRAPH );
        var snapshot = Catalog.snapshot();
        var graph = snapshot.graph().getGraph( snapshot.getNamespace( GRAPH ).orElseThrow().id ).orElseThrow();
        var graphLock = (LockableImpl) LockableUtils.deriveLockable( graph );
        var enforcement = RuntimeConfig.FOREIGN_KEY_ENFORCEMENT;
        var directScan = RuntimeConfig.CROSS_MODEL_DIRECT_EDGE_SCAN;
        boolean previousEnforcement = enforcement.getBoolean();
        boolean previousDirectScan = directScan.getBoolean();
        try ( JdbcConnection jdbc = new JdbcConnection( false ); Statement sql = jdbc.getConnection().createStatement() ) {
            enforcement.setBoolean( true );
            for ( boolean direct : List.of( false, true ) ) {
                directScan.setBoolean( direct );
                assertEquals( List.of( "KNOWS" ), labels( sql, "customer->customer" ) );
                assertEquals( 1, graphLock.getCopyOfOwners().size() );
                assertEquals( LockType.SHARED, graphLock.getLockType() );
                jdbc.getConnection().commit();
                assertTrue( graphLock.getCopyOfOwners().isEmpty() );
            }
        } finally {
            directScan.setBoolean( previousDirectScan );
            enforcement.setBoolean( previousEnforcement );
        }
    }


    @Test
    void directContactOrdersAcrossLayoutsAndEdgeDeletion() throws Exception {
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            CypherTestTemplate.execute( """
                    CREATE (a:customer {id: 1}), (b:customer {id: 2}),
                           (a)-[:KNOWS]->(b), (a)-[:KNOWS]->(b), (b)-[:KNOWS]->(a)
                    """, GRAPH );
            sql.executeUpdate( "CREATE RELATIONAL NAMESPACE " + SALES );
            try {
                sql.executeUpdate( "CREATE TABLE edgesales.orders (order_id INTEGER PRIMARY KEY, user_id INTEGER, quantity INTEGER) ON STORE edgeprimary" );
                sql.executeUpdate( "INSERT INTO edgesales.orders VALUES (1,1,2),(2,2,1)" );
                assertContacts( sql, true );
                sql.executeUpdate( "ALTER TABLE edgesales.orders PARTITION BY HASH (user_id) PARTITIONS 2" );
                assertContacts( sql, true );
                TestHelper.addHsqldb( STORE, sql );
                sql.executeUpdate( "ALTER TABLE edgesales.orders ADD PLACEMENT ON STORE " + STORE );
                assertContacts( sql, true );
                sql.executeUpdate( "ALTER TABLE edgesales.orders MODIFY PLACEMENT (order_id, quantity) ON STORE " + STORE );
                sql.executeUpdate( "ALTER TABLE edgesales.orders MODIFY PLACEMENT (order_id, user_id) ON STORE edgeprimary" );
                assertContacts( sql, true );
                CypherTestTemplate.execute( "MATCH (:customer {id: 1})-[r:KNOWS]->(:customer {id: 2}) DELETE r", GRAPH );
                assertEquals( List.of( "KNOWS" ), labels( sql, "customer->customer" ) );
                assertContacts( sql, false );
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS edgesales.orders" );
                sql.executeUpdate( "DROP NAMESPACE " + SALES );
                if ( Catalog.snapshot().getAdapter( STORE ).isPresent() ) {
                    TestHelper.dropAdapter( STORE, sql );
                }
            }
        }
    }


    private static void assertContacts( Statement sql, boolean hasContact ) throws Exception {
        List<List<Integer>> result = new ArrayList<>();
        try ( ResultSet rows = sql.executeQuery( CONTACT_ORDERS ) ) {
            while ( rows.next() ) {
                result.add( List.of( rows.getInt( 1 ), rows.getInt( 2 ), rows.getInt( 3 ) ) );
            }
        }
        assertEquals( hasContact ? List.of( List.of( 2, 2, 1 ) ) : List.of(), result );
    }

}

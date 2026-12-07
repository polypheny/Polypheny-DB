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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.CypherConnection;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.algebra.PlanKeys;
import org.polypheny.db.algebra.logical.relational.LogicalRelScan;
import org.polypheny.db.algebra.polyalg.parser.PolyAlgParser;
import org.polypheny.db.algebra.polyalg.parser.PolyAlgToAlgConverter;
import org.polypheny.db.algebra.polyalg.parser.nodes.PolyAlgNode;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.logical.LogicalGraph;
import org.polypheny.db.catalog.entity.logical.LogicalView;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.cypher.CypherTestTemplate;
import org.polypheny.db.information.InformationPolyAlg.PlanType;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.rex.RexBuilder;


@Tag("adapter")
class GraphEdgeNameTest {

    @Test
    void literalNodeLabelCanCoexistWithAReadOnlyEdgeTable() throws Exception {
        TestHelper.getInstance();
        String graph = "edgeviewnames";
        CypherTestTemplate.createGraph( graph );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            CypherTestTemplate.execute( "CREATE (a:customer)-[:KNOWS]->(b:customer), (c:`customer->customer` {marker:1})", graph );
            String name = "\"customer->customer\"";
            try ( ResultSet row = sql.executeQuery( "SELECT JSON_VALUE(n.properties, 'lax $.marker'), e.label FROM "
                    + graph + ".nodes." + name + " n CROSS JOIN " + graph + "." + name + " e" ) ) {
                assertTrue( row.next() );
                assertEquals( "1", row.getString( 1 ) );
                assertEquals( "KNOWS", row.getString( 2 ) );
                assertFalse( row.next() );
            }
            String edges = graph + "." + name;
            CypherTestTemplate.execute( "MATCH (a:customer)-[:KNOWS]->(b:customer) CREATE (a)-[:KNOWN]->(b)", graph );
            try ( ResultSet row = sql.executeQuery( "SELECT label FROM " + edges + " WHERE label = 'KNOWS'" ) ) {
                assertTrue( row.next() );
                assertEquals( "KNOWS", row.getString( 1 ) );
                assertFalse( row.next() );
            }
            assertRejected( sql, "DELETE FROM " + edges );
            assertRejected( sql, "UPDATE " + edges + " SET label = 'NEW'" );
            assertRejected( sql, "INSERT INTO " + edges + " VALUES ('s','t','NEW','{}','e')" );
            try ( ResultSet row = sql.executeQuery( "SELECT count(*) FROM " + edges ) ) {
                assertTrue( row.next() );
                assertEquals( 2, row.getInt( 1 ) );
            }
        } finally {
            CypherTestTemplate.deleteData( graph );
        }
    }


    @Test
    void endpointPairsComposeInInsertsAndStoredViews() throws Exception {
        TestHelper.getInstance();
        String graph = "edgeviewpairs";
        String left = graph + ".edges.\"a->b\".c";
        String right = graph + ".edges.a.\"b->c\"";
        CypherTestTemplate.createGraph( graph );
        var direct = RuntimeConfig.CROSS_MODEL_DIRECT_EDGE_SCAN;
        boolean previous = direct.getBoolean();
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            try {
                CypherTestTemplate.execute( "CREATE (:`a->b`)-[:FIRST]->(:c), (:a)-[:SECOND]->(:`b->c`)", graph );
                sql.executeUpdate( "CREATE TABLE public.edgepaircopy (id VARCHAR(64) PRIMARY KEY, kind VARCHAR(64))" );
                sql.executeUpdate( "ALTER TABLE public.edgepaircopy PARTITION BY HASH (id) PARTITIONS 2" );
                sql.executeUpdate( "CREATE VIEW public.edgepairview AS SELECT e._id, e.label FROM " + left + " AS e" );
                var view = (LogicalView) Catalog.snapshot().rel().getTable( "public", "edgepairview" ).orElseThrow();
                assertEquals( List.of( "FIRST" ), values( sql, "SELECT label FROM (" + view.query + ") persisted" ) );
                for ( boolean enabled : List.of( false, true ) ) {
                    direct.setBoolean( enabled );
                    assertEquals( List.of( "FIRST" ), values( sql, "SELECT label FROM " + left ) );
                    assertEquals( List.of( "SECOND" ), values( sql, "SELECT label FROM " + right ) );
                    assertEquals( List.of( "FIRST" ), values( sql, "SELECT label FROM public.edgepairview" ) );
                    sql.executeUpdate( "INSERT INTO public.edgepaircopy SELECT _id, label FROM " + right );
                    assertEquals( List.of( "SECOND" ), values( sql, "SELECT kind FROM public.edgepaircopy" ) );
                    sql.executeUpdate( "DELETE FROM public.edgepaircopy" );
                }
                sql.executeUpdate( "INSERT INTO public.edgepaircopy SELECT _id, label FROM public.edgepairview" );
                assertEquals( List.of( "FIRST" ), values( sql, "SELECT kind FROM public.edgepaircopy" ) );
                assertRejected( sql, "DELETE FROM " + left );
                assertPairRoundTrip( graph );
                var drop = assertThrows( SQLException.class, () -> sql.executeUpdate( "DROP SCHEMA " + graph ) );
                assertTrue( drop.getMessage().contains( "edgepairview" ), drop::getMessage );
                String error = CypherConnection.executeGetResponse( "DROP DATABASE " + graph ).getError();
                assertTrue( error != null && error.contains( "edgepairview" ), () -> String.valueOf( error ) );
                CypherTestTemplate.execute( "MATCH (a:`a->b`)-[:FIRST]->(c:c) CREATE (a)-[:THIRD]->(c)", graph );
                assertEquals( List.of( "FIRST", "THIRD" ), values( sql, "SELECT label FROM public.edgepairview ORDER BY label" ) );
            } finally {
                sql.executeUpdate( "DROP VIEW IF EXISTS public.edgepairview" );
                sql.executeUpdate( "DROP TABLE IF EXISTS public.edgepaircopy" );
            }
        } finally {
            direct.setBoolean( previous );
            CypherTestTemplate.deleteData( graph );
        }
    }


    @Test
    void replayKeepsTheGraphAndEachEndpointAsSeparateComponents() throws Exception {
        TestHelper.getInstance();
        String graphName = "edgecomp.scope";
        try ( var jdbc = new JdbcConnection( true ); var sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE GRAPH NAMESPACE edgecomp" );
            try {
                sql.executeUpdate( "CREATE GRAPH NAMESPACE \"edgecomp.scope\"" );
                try {
                    CypherTestTemplate.execute( "CREATE (:`shop:customer`)-[:VISITS]->(:destination)", graphName );
                    assertEquals( List.of( "VISITS" ), values( sql,
                            "SELECT label FROM \"edgecomp.scope\".edges.\"shop:customer\".destination" ) );
                    var snapshot = Catalog.snapshot();
                    var graph = snapshot.graph().getGraph( snapshot.getNamespace( graphName ).orElseThrow().id ).orElseThrow();
                    var cluster = AlgCluster.create( new VolcanoPlanner(), new RexBuilder( AlgDataTypeFactory.DEFAULT ), null, snapshot );
                    var converter = new PolyAlgToAlgConverter( PlanType.LOGICAL, snapshot, cluster );
                    for ( var entity : List.of( LogicalGraph.nodeTable( graph.id, graph.caseSensitive, "shop:customer" ),
                            LogicalGraph.nodeTable( graph.id, graph.caseSensitive, "a->b" ),
                            LogicalGraph.edgeTable( graph.id, graph.caseSensitive, "shop:customer", "destination" ),
                            LogicalGraph.edgeTable( graph.id, graph.caseSensitive, "a->b", "c.\"d" ) ) ) {
                        var scan = LogicalRelScan.create( cluster, entity );
                        String plan = scan.buildPolyAlgebra( "" );
                        var replay = converter.convert( (PolyAlgNode) PolyAlgParser.create( plan ).parseQuery() ).alg;
                        assertEquals( entity, replay.getEntity() );
                        assertEquals( plan, replay.buildPolyAlgebra( "" ) );
                    }

                    String oldPlan = "REL_SCAN[\"edgecomp.scope.edges.shop:customer->destination\"]";
                    assertEquals( LogicalGraph.edgeTable( graph.id, graph.caseSensitive, "shop:customer", "destination" ),
                            converter.convert( (PolyAlgNode) PolyAlgParser.create( oldPlan ).parseQuery() ).alg.getEntity() );
                    var other = snapshot.getNamespace( "edgecomp" ).orElseThrow();
                    assertEquals( LogicalGraph.nodeTable( other.id, other.caseSensitive, "shop:customer" ),
                            converter.convert( (PolyAlgNode) PolyAlgParser.create( "REL_SCAN[edgecomp.shop:customer]" ).parseQuery() ).alg.getEntity() );
                    // Legacy bare names used the first namespace when it existed.
                    assertEquals( LogicalGraph.nodeTable( other.id, other.caseSensitive, "scope.shop:customer" ),
                            converter.convert( (PolyAlgNode) PolyAlgParser.create( "REL_SCAN[edgecomp.scope.shop:customer]" ).parseQuery() ).alg.getEntity() );
                    sql.executeUpdate( "DROP SCHEMA edgecomp" );
                    var remaining = Catalog.snapshot();
                    var remainingCluster = AlgCluster.create( new VolcanoPlanner(), new RexBuilder( AlgDataTypeFactory.DEFAULT ), null, remaining );
                    assertEquals( LogicalGraph.nodeTable( graph.id, graph.caseSensitive, "shop:customer" ),
                            new PolyAlgToAlgConverter( PlanType.LOGICAL, remaining, remainingCluster )
                                    .convert( (PolyAlgNode) PolyAlgParser.create( "REL_SCAN[edgecomp.scope.shop:customer]" ).parseQuery() ).alg.getEntity() );
                } finally {
                    sql.executeUpdate( "DROP SCHEMA \"edgecomp.scope\"" );
                }
            } finally {
                sql.executeUpdate( "DROP SCHEMA IF EXISTS edgecomp" );
            }
        }
    }


    private static List<String> values( Statement sql, String query ) throws SQLException {
        List<String> values = new ArrayList<>();
        try ( ResultSet rows = sql.executeQuery( query ) ) {
            while ( rows.next() ) {
                values.add( rows.getString( 1 ) );
            }
        }
        return values;
    }


    private static void assertPairRoundTrip( String graphName ) throws Exception {
        var snapshot = Catalog.snapshot();
        var graph = snapshot.graph().getGraph( snapshot.getNamespace( graphName ).orElseThrow().id ).orElseThrow();
        var cluster = AlgCluster.create( new VolcanoPlanner(), new RexBuilder( AlgDataTypeFactory.DEFAULT ), null, snapshot );
        var left = LogicalRelScan.create( cluster, LogicalGraph.edgeTable( graph.id, graph.caseSensitive, "a->b", "c" ) );
        var right = LogicalRelScan.create( cluster, LogicalGraph.edgeTable( graph.id, graph.caseSensitive, "a", "b->c" ) );
        assertNotEquals( PlanKeys.forTree( left ).orElseThrow(), PlanKeys.forTree( right ).orElseThrow() );
        var converter = new PolyAlgToAlgConverter( PlanType.LOGICAL, snapshot, cluster );
        for ( var scan : List.of( left, right ) ) {
            String text = scan.buildPolyAlgebra( "" );
            var replay = converter.convert( (PolyAlgNode) PolyAlgParser.create( text ).parseQuery() ).alg;
            assertEquals( scan.entity, replay.getEntity() );
            assertEquals( text, replay.buildPolyAlgebra( "" ) );
        }
    }


    private static void assertRejected( Statement sql, String dml ) {
        SQLException error = assertThrows( SQLException.class, () -> sql.executeUpdate( dml ) );
        assertTrue( error.getMessage().contains( "Not allowed to perform" ), error::getMessage );
    }

}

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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.algebra.PlanKeys;
import org.polypheny.db.algebra.logical.relational.LogicalEdgeEndpointScan;
import org.polypheny.db.algebra.polyalg.parser.PolyAlgParser;
import org.polypheny.db.algebra.polyalg.parser.PolyAlgToAlgConverter;
import org.polypheny.db.algebra.polyalg.parser.nodes.PolyAlgNode;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.allocation.AllocationGraph;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.cypher.CypherTestTemplate;
import org.polypheny.db.information.InformationPolyAlg.PlanType;
import org.polypheny.db.languages.LanguageManager;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.prepare.Prepare.PreparedResultImpl;
import org.polypheny.db.processing.QueryContext;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.runtime.Hook;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.webui.PolyPlanBuilder;


@Tag("adapter")
class DirectGraphEdgeScanTest {

    private static final String GRAPH = "directedgegraph";
    private static final String STORE = "directedgestore";
    // HSQLDB stores TEXT values beyond the length of its default VARCHAR cast.
    private static final String LONG_TYPE = "t".repeat( 20001 );
    private static final String EDGES = GRAPH + ".\"a->b\"";


    @Test
    void propertyDemandDeterminesTheTablesReadByTheSameQuery() throws Exception {
        TestHelper.getInstance();
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            TestHelper.addHsqldb( STORE, sql );
            try {
                CypherTestTemplate.createGraph( GRAPH, STORE );
                try {
                    CypherTestTemplate.execute( """
                            CREATE (a:a:another), (b:b), (c:other), (d:`a `),
                                   (a)-[:KNOWS {rank:1}]->(b), (a)-[:KNOWS {rank:2}]->(b),
                                   (c)-[:KNOWS {rank:3}]->(b), (d)-[:KNOWS]->(b), (b)-[:BACK]->(a)
                            """, GRAPH );
                    CypherTestTemplate.execute( "MATCH (a:a), (b:b) CREATE (a)-[:" + LONG_TYPE + "]->(b)", GRAPH );
                    assertEdgeScans( sql );
                    assertPhysicalReplay();
                    assertQuotedLabelReplay();
                } finally {
                    CypherTestTemplate.deleteData( GRAPH );
                }
            } finally {
                TestHelper.dropAdapter( STORE, sql );
            }
        }
    }


    private static void assertEdgeScans( Statement sql ) throws Exception {
        long graph = Catalog.snapshot().getNamespace( GRAPH ).orElseThrow().id;
        var alloc = Catalog.snapshot().alloc().getFromLogical( graph ).get( 0 ).unwrapOrThrow( AllocationGraph.class );
        assertReplay( alloc );
        List<String> tables = AdapterManager.getInstance().getAdapter( alloc.adapterId ).orElseThrow()
                .getCatalog().getPhysicalsFromAllocs( alloc.id ).stream().map( PhysicalEntity::getName ).toList();
        String endpoints = "SELECT src, tgt, label, _id FROM " + EDGES + " WHERE label = 'KNOWS' ORDER BY _id";
        String needsProperties = "SELECT _id FROM " + EDGES + " WHERE JSON_VALUE(properties, 'lax $.rank') = '2'";
        String exists = "SELECT a._id FROM " + GRAPH + ".a a WHERE EXISTS (SELECT 1 FROM " + EDGES + " e WHERE e.src = a._id)";
        Queue<String> pushedSql = new ConcurrentLinkedQueue<>();
        var direct = RuntimeConfig.CROSS_MODEL_DIRECT_EDGE_SCAN;
        var pruneNodes = RuntimeConfig.CROSS_MODEL_PRUNE_GRAPH_EDGES;
        boolean oldDirect = direct.getBoolean();
        boolean oldPruning = pruneNodes.getBoolean();
        try ( Hook.Closeable ignored = Hook.QUERY_PLAN.add( (Object query) -> {
            if ( query instanceof String statement ) {
                pushedSql.add( statement );
            }
        } ) ) {
            direct.setBoolean( false );
            pruneNodes.setBoolean( true );
            var expected = read( sql, endpoints );
            assertEquals( 2, expected.size() );
            assertEquals( expected.get( 0 ).subList( 0, 3 ), expected.get( 1 ).subList( 0, 3 ) );
            assertNotEquals( expected.get( 0 ).get( 3 ), expected.get( 1 ).get( 3 ) );
            assertTables( tables, pushedSql, Set.copyOf( tables ) );

            direct.setBoolean( true );
            assertEquals( expected, read( sql, endpoints ) );
            assertTables( tables, pushedSql, Set.of( tables.get( 0 ), tables.get( 2 ) ) );
            assertEquals( List.of( List.of( expected.get( 0 ).get( 0 ) ) ), read( sql, exists ) );
            assertTables( tables, pushedSql, Set.of( tables.get( 0 ), tables.get( 1 ), tables.get( 2 ) ) );

            List<String> types = read( sql, "SELECT label FROM " + EDGES ).stream().map( row -> row.get( 0 ) ).sorted().toList();
            assertEquals( List.of( "KNOWS", "KNOWS", LONG_TYPE ), types );
            assertTables( tables, pushedSql, Set.of( tables.get( 0 ), tables.get( 2 ) ) );
            assertEquals( 1, read( sql, needsProperties ).size() );
            assertTables( tables, pushedSql, Set.copyOf( tables ) );
        } finally {
            direct.setBoolean( oldDirect );
            pruneNodes.setBoolean( oldPruning );
        }
    }


    private static void assertReplay( AllocationGraph alloc ) throws Exception {
        var cluster = AlgCluster.create( new VolcanoPlanner(), new RexBuilder( AlgDataTypeFactory.DEFAULT ), null, Catalog.snapshot() );
        var scan = new LogicalEdgeEndpointScan( cluster, alloc, "a", "b" );
        var reverse = new LogicalEdgeEndpointScan( cluster, alloc, "b", "a" );
        assertNotEquals( PlanKeys.forTree( scan ).orElseThrow(), PlanKeys.forTree( reverse ).orElseThrow() );
        var converter = new PolyAlgToAlgConverter( PlanType.ALLOCATION, Catalog.snapshot(), cluster );
        var text = scan.buildPolyAlgebra( "" );
        var replay = (LogicalEdgeEndpointScan) converter.convert( (PolyAlgNode) PolyAlgParser.create( text ).parseQuery() ).alg;
        assertEquals( text, replay.buildPolyAlgebra( "" ) );
        assertEquals( alloc.id, replay.entity.id );
        assertEquals( "a", replay.sourceLabel );
        assertEquals( "b", replay.targetLabel );
    }


    private static void assertPhysicalReplay() throws Exception {
        String query = "SELECT src, tgt, _id FROM " + EDGES + " ORDER BY _id";
        var direct = RuntimeConfig.CROSS_MODEL_DIRECT_EDGE_SCAN;
        boolean previous = direct.getBoolean();
        try {
            direct.setBoolean( false );
            var reference = capture( query );
            assertTrue( reference.plan.contains( "CYPHER_PATH_MATCH" ), reference.plan );
            assertEquals( 3, reference.rows.size() );
            direct.setBoolean( true );
            assertEquals( reference.rows, replay( reference.plan ), reference::plan );
            var optimized = capture( query );
            assertTrue( optimized.plan.contains( "E_EDGE_ENDPOINTS" ), optimized.plan );
            assertEquals( reference.rows, optimized.rows );
            direct.setBoolean( false );
            assertEquals( reference.rows, replay( optimized.plan ), optimized::plan );
        } finally {
            direct.setBoolean( previous );
        }
    }


    private static void assertQuotedLabelReplay() throws Exception {
        var direct = RuntimeConfig.CROSS_MODEL_DIRECT_EDGE_SCAN;
        boolean previous = direct.getBoolean();
        try {
            for ( String label : List.of( "cust:vip", "loyal customer", "AS", "quoted\"label" ) ) {
                CypherTestTemplate.execute( "CREATE (a:`" + label + "`)-[:VISITS]->(b:destination)", GRAPH );
                String table = GRAPH + ".\"" + label.replace( "\"", "\"\"" ) + "->destination\"";
                for ( boolean enabled : List.of( false, true ) ) {
                    direct.setBoolean( enabled );
                    Captured original = capture( "SELECT label FROM " + table );
                    assertEquals( List.of( List.of( PolyString.of( "VISITS" ) ) ), original.rows );
                    assertEquals( original.rows, replay( original.plan ), original::plan );
                }
            }
        } finally {
            direct.setBoolean( previous );
        }
    }


    private record Captured( String plan, List<List<PolyValue>> rows ) {}


    private static Captured capture( String query ) {
        var tx = TestHelper.getInstance().getTransaction();
        try {
            var context = QueryContext.builder().query( query ).language( QueryLanguage.from( "sql" ) )
                    .namespaceId( tx.getDefaultNamespace().id ).origin( "DirectGraphEdgeScanTest" )
                    .transactionManager( tx.getTransactionManager() ).transactions( List.of( tx ) ).batch( -1 ).build();
            var results = LanguageManager.getINSTANCE().anyQuery( context );
            assertEquals( 1, results.size() );
            var result = results.get( 0 );
            result.getException().ifPresent( error -> fail( query, error ) );
            var rows = result.getIterator().getAllRowsAndClose();
            var root = ((PreparedResultImpl<?>) result.getImplementation().getPreparedResult()).getRootAlg();
            var captured = new Captured( root.buildPolyAlgebra( "" ), rows );
            tx.commit();
            return captured;
        } finally {
            if ( tx.isActive() ) {
                tx.rollback( "SQL edge plan capture did not complete" );
            }
        }
    }


    private static List<List<PolyValue>> replay( String plan ) throws Exception {
        var tx = TestHelper.getInstance().getTransaction();
        try {
            var statement = tx.createStatement();
            var root = PolyPlanBuilder.buildFromPolyAlg( plan, PlanType.PHYSICAL, statement );
            assertEquals( plan, root.alg.buildPolyAlgebra( "" ) );
            var implementation = statement.getQueryProcessor().prepareQuery( root, true, true, false );
            var rows = implementation.execute( statement, -1 ).getAllRowsAndClose();
            tx.commit();
            return rows;
        } finally {
            if ( tx.isActive() ) {
                tx.rollback( "SQL edge plan replay did not complete" );
            }
        }
    }


    private static List<List<String>> read( Statement sql, String query ) throws Exception {
        List<List<String>> result = new ArrayList<>();
        try ( ResultSet rows = sql.executeQuery( query ) ) {
            while ( rows.next() ) {
                List<String> row = new ArrayList<>();
                for ( int i = 1; i <= rows.getMetaData().getColumnCount(); i++ ) {
                    row.add( rows.getString( i ) );
                }
                result.add( row );
            }
        }
        return result;
    }


    private static void assertTables( List<String> tables, Queue<String> queries, Set<String> expected ) {
        Set<String> read = tables.stream().filter( tbl -> queries.stream().anyMatch( q -> q.contains( "\"" + tbl + "\"" ) ) ).collect( Collectors.toSet() );
        assertEquals( expected, read, queries::toString );
        queries.clear();
    }

}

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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.polypheny.db.cypher.CypherTestTemplate.execute;

import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.algebra.PlanKeys;
import org.polypheny.db.algebra.logical.lpg.LogicalLpgScan;
import org.polypheny.db.algebra.polyalg.parser.PolyAlgParser;
import org.polypheny.db.algebra.polyalg.parser.PolyAlgToAlgConverter;
import org.polypheny.db.algebra.polyalg.parser.nodes.PolyAlgNode;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.cypher.CypherTestTemplate;
import org.polypheny.db.information.InformationPolyAlg.PlanType;
import org.polypheny.db.languages.NodeParseException;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.runtime.Hook;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.webui.models.results.GraphResult;


@Tag("adapter")
class GraphLabelScanPruningTest {

    private static final String GRAPH = "labelpruning";
    private static final String STORE = "labelpruningstore";


    @BeforeAll
    static void createGraph() throws SQLException {
        TestHelper.getInstance();
        try ( JdbcConnection connection = new JdbcConnection( true ); Statement statement = connection.getConnection().createStatement() ) {
            TestHelper.addHsqldb( STORE, statement );
        }
        CypherTestTemplate.createGraph( GRAPH, STORE );
        execute( "CREATE (:customer:vip {score:7, visits:2})-[:PURCHASE {amount:31}]->(:purchaseTarget)", GRAPH );
        execute( "CREATE (:customer)", GRAPH );
    }


    @AfterAll
    static void dropGraph() throws SQLException {
        try {
            CypherTestTemplate.deleteData( GRAPH );
        } finally {
            try ( JdbcConnection connection = new JdbcConnection( true ); Statement statement = connection.getConnection().createStatement() ) {
                TestHelper.dropAdapter( STORE, statement );
            }
        }
    }


    @Test
    void labelScanSkipsOnlyEdgeTablesAndTraversalStillReadsThem() throws SQLException {
        AllocationEntity alloc = graphAllocation();
        List<String> tableNames = AdapterManager.getInstance().getAdapter( alloc.adapterId ).orElseThrow()
                .getCatalog().getPhysicalsFromAllocs( alloc.id ).stream().map( PhysicalEntity::getName ).toList();
        assertEquals( 4, tableNames.size() );

        boolean original = RuntimeConfig.CROSS_MODEL_PRUNE_GRAPH_EDGES.getBoolean();
        Queue<String> pushedSql = new ConcurrentLinkedQueue<>();
        try ( JdbcConnection connection = new JdbcConnection( true );
                Statement statement = connection.getConnection().createStatement();
                Hook.Closeable hook = Hook.QUERY_PLAN.add( (Object query) -> {
                    if ( query instanceof String sql ) {
                        pushedSql.add( sql );
                    }
                } ) ) {
            RuntimeConfig.CROSS_MODEL_PRUNE_GRAPH_EDGES.setBoolean( false );
            Map<String, Customer> baseline = readCustomers( statement );
            assertEquals( Set.of(
                    new Customer( JsonParser.parseString( "{\"score\":7,\"visits\":2}" ), Set.of( "customer", "vip" ) ),
                    new Customer( JsonParser.parseString( "{}" ), Set.of( "customer" ) ) ), Set.copyOf( baseline.values() ) );
            assertTablesRead( tableNames, pushedSql, tableNames );

            RuntimeConfig.CROSS_MODEL_PRUNE_GRAPH_EDGES.setBoolean( true );
            pushedSql.clear();
            assertEquals( baseline, readCustomers( statement ) );
            assertTablesRead( tableNames, pushedSql, tableNames.subList( 0, 2 ) );

            pushedSql.clear();
            GraphResult traversal = execute( "MATCH (:customer)-[r:PURCHASE]->(:purchaseTarget) RETURN r.amount", GRAPH );
            assertEquals( 1, traversal.getData().length );
            assertEquals( 31, PolyValue.fromTypedJson( traversal.getData()[0][0], PolyValue.class ).asNumber().intValue() );
            assertTablesRead( tableNames, pushedSql, tableNames );
        } finally {
            RuntimeConfig.CROSS_MODEL_PRUNE_GRAPH_EDGES.setBoolean( original );
        }
    }


    @Test
    void allocatedScanPreservesEdgeDemandInPolyAlgebraAndCacheKeys() throws NodeParseException {
        AllocationEntity alloc = graphAllocation();
        AlgCluster cluster = AlgCluster.create( new VolcanoPlanner(), new RexBuilder( AlgDataTypeFactory.DEFAULT ), null, Catalog.snapshot() );
        PolyAlgToAlgConverter converter = new PolyAlgToAlgConverter( PlanType.ALLOCATION, Catalog.snapshot(), cluster );
        LogicalLpgScan fullScan = LogicalLpgScan.create( cluster, alloc );
        LogicalLpgScan nodesOnly = new LogicalLpgScan( cluster, fullScan.getTraitSet(), alloc, fullScan.getTupleType(), true );
        assertNotEquals( PlanKeys.forTree( fullScan ).orElseThrow(), PlanKeys.forTree( nodesOnly ).orElseThrow() );
        for ( LogicalLpgScan scan : List.of( fullScan, nodesOnly ) ) {
            String text = scan.buildPolyAlgebra( "" );
            assertEquals( scan.isNodesOnly(), text.contains( "nodesOnly=true" ) );
            LogicalLpgScan parsed = (LogicalLpgScan) converter.convert( (PolyAlgNode) PolyAlgParser.create( text ).parseQuery() ).alg;
            assertEquals( scan.isNodesOnly(), parsed.isNodesOnly() );
            assertEquals( alloc.id, parsed.entity.id );
        }
    }


    private static AllocationEntity graphAllocation() {
        long graphId = Catalog.snapshot().getNamespace( GRAPH ).orElseThrow().id;
        return Catalog.snapshot().alloc().getFromLogical( graphId ).get( 0 );
    }


    private static Map<String, Customer> readCustomers( Statement statement ) throws SQLException {
        Map<String, Customer> customers = new HashMap<>();
        try ( ResultSet rows = statement.executeQuery( "SELECT * FROM " + GRAPH + ".customer" ) ) {
            for ( Object[] row : TestHelper.convertResultSetToList( rows ) ) {
                assertNotNull( row[0] );
                Customer customer = new Customer( JsonParser.parseString( row[1].toString() ), Set.copyOf( (List<?>) row[2] ) );
                assertNull( customers.put( row[0].toString(), customer ), "Duplicate customer ID" );
            }
        }
        assertEquals( 2, customers.size() );
        return customers;
    }


    private static void assertTablesRead( List<String> tables, Queue<String> pushedSql, List<String> expected ) {
        Set<String> read = tables.stream().filter( name -> pushedSql.stream().anyMatch( sql -> sql.contains( "\"" + name + "\"" ) ) ).collect( Collectors.toSet() );
        assertEquals( Set.copyOf( expected ), read, pushedSql::toString );
    }


    private record Customer( JsonElement properties, Set<?> labels ) {
    }

}

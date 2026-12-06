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
import static org.junit.jupiter.api.Assertions.assertNull;

import com.google.common.collect.ImmutableMultiset;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.lpg.LpgAlg;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.cypher.CypherTestTemplate;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.processing.QueryContext.ParsedQueryContext;
import org.polypheny.db.routing.RoutingManager;
import org.polypheny.db.tools.RoutedAlgBuilder;
import org.polypheny.db.type.entity.PolyValue;


class TableGraphProjectionPruningTest extends CrossModelTestTemplate {

    private static final String TABLE = "pruning_orders";
    private static final String DETAILS = "projectiondetails";
    private static final String QUANTITIES = "projectionquantities";
    private static final String MATCH = "MATCH (n:" + TABLE + ") RETURN ";
    private static final String PROJECT = MATCH + "n.quantity AS qty, n.order_id AS oid, n.absent AS missing";


    @Test
    void routesKnownPropertiesToTheirFragmentsInEveryPartition() {
        TestHelper.getInstance();
        boolean previous = RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS.getBoolean();
        try {
            executeStatements( ( s, connection ) -> {
                TestHelper.addHsqldb( DETAILS, s );
                try {
                    TestHelper.addHsqldb( QUANTITIES, s );
                    try {
                        checkSplitTable( s, connection );
                    } finally {
                        TestHelper.dropAdapter( QUANTITIES, s );
                    }
                } finally {
                    TestHelper.dropAdapter( DETAILS, s );
                }
            } );
        } finally {
            RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS.setBoolean( previous );
        }
    }


    private static void checkSplitTable( Statement statement, Connection connection ) throws SQLException {
        statement.executeUpdate( "CREATE TABLE " + TABLE + " (order_id INTEGER PRIMARY KEY, code VARCHAR(8), quantity INTEGER) ON STORE " + DETAILS );
        try {
            statement.executeUpdate( "INSERT INTO " + TABLE + " VALUES (1, 'a', 7), (2, 'b', 7), (3, 'c', 8)" );
            statement.executeUpdate( "ALTER TABLE " + TABLE + " PARTITION BY HASH (order_id) PARTITIONS 2" );
            statement.executeUpdate( "ALTER TABLE " + TABLE + " ADD PLACEMENT (order_id, quantity) ON STORE " + QUANTITIES );
            statement.executeUpdate( "ALTER TABLE " + TABLE + " MODIFY PLACEMENT DROP COLUMN quantity ON STORE " + DETAILS );
            connection.commit();

            for ( boolean prune : List.of( false, true ) ) {
                RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS.setBoolean( prune );
                assertEquals( prune ? 2 : 4, allocationCount( PROJECT ) );
                assertEquals( 4, allocationCount( MATCH + "n" ) );
                assertEquals( 4, allocationCount( MATCH + "properties(n)" ) );
                assertEquals( 4, allocationCount( MATCH + "n.quantity, n.code" ) );
                assertProjectedRows();
            }
        } finally {
            statement.executeUpdate( "DROP TABLE " + TABLE );
        }
    }


    private static int allocationCount( String query ) {
        var tx = TestHelper.getInstance().getTransaction();
        try {
            var statement = tx.createStatement();
            var language = QueryLanguage.from( "cypher" );
            var processor = tx.getProcessor( language );
            var parsed = ParsedQueryContext.builder().query( query ).language( language ).origin( "TableGraphProjectionPruningTest" )
                    .namespaceId( tx.getDefaultNamespace().id ).queryNode( processor.parse( query ).get( 0 ) )
                    .transactions( List.of( tx ) ).transactionManager( tx.getTransactionManager() ).build();
            var logical = processor.translate( statement, parsed ).alg;
            var builder = RoutedAlgBuilder.create( statement, logical.getCluster() );
            AlgNode routed = RoutingManager.getInstance().getRouters().get( 0 ).routeGraph( builder, (AlgNode & LpgAlg) logical, statement );
            AlgNode root = builder.stackSize() == 0 ? routed : builder.build();
            return root.getEntities().size();
        } finally {
            tx.rollback( null );
        }
    }


    private static void assertProjectedRows() {
        var result = CypherTestTemplate.execute( PROJECT, "public" );
        assertEquals( List.of( "qty", "oid", "missing" ), Arrays.stream( result.getHeader() ).map( field -> field.name ).toList() );
        ImmutableMultiset.Builder<List<Integer>> rows = ImmutableMultiset.builder();
        for ( String[] row : result.getData() ) {
            rows.add( List.of( integer( row[0] ), integer( row[1] ) ) );
            assertNull( row[2] );
        }
        assertEquals( ImmutableMultiset.of( List.of( 7, 1 ), List.of( 7, 2 ), List.of( 8, 3 ) ), rows.build() );

        assertEquals( ImmutableMultiset.of( 7, 7, 8 ), integerResults( MATCH + "n.quantity" ) );
        assertEquals( ImmutableMultiset.of( 1, 2, 3 ), integerResults( MATCH + "n.order_id" ) );
        assertEquals( ImmutableMultiset.of( 7 ), integerResults( "MATCH (n:" + TABLE + " {code:'b'}) RETURN n.quantity" ) );
    }


    private static ImmutableMultiset<Integer> integerResults( String query ) {
        return Arrays.stream( CypherTestTemplate.execute( query, "public" ).getData() )
                .map( row -> integer( row[0] ) ).collect( ImmutableMultiset.toImmutableMultiset() );
    }


    private static int integer( String json ) {
        return PolyValue.fromTypedJson( json, PolyValue.class ).asInteger().value;
    }

}

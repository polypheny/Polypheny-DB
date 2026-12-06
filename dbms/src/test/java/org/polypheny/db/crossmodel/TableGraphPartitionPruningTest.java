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

import com.google.common.collect.ImmutableMultiset;
import java.sql.PreparedStatement;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.polypheny.db.TestHelper;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.Join;
import org.polypheny.db.algebra.core.relational.RelScan;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.languages.LanguageManager;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.prepare.Prepare.PreparedResultImpl;
import org.polypheny.db.processing.QueryContext;


class TableGraphPartitionPruningTest extends CrossModelTestTemplate {

    private static final String TABLE = "partition_orders";
    private static final String DETAILS = "partitiondetails";
    private static final String QUANTITIES = "partitionquantities";


    @BeforeAll
    static void createStores() {
        TestHelper.getInstance();
        executeStatements( ( sql, connection ) -> {
            TestHelper.addHsqldb( DETAILS, sql );
            TestHelper.addHsqldb( QUANTITIES, sql );
        } );
    }


    @AfterAll
    static void dropStores() {
        executeStatements( ( sql, connection ) -> {
            try {
                TestHelper.dropAdapter( QUANTITIES, sql );
            } finally {
                TestHelper.dropAdapter( DETAILS, sql );
            }
        } );
    }


    @ParameterizedTest
    @ValueSource(ints = { 2, 3, 8, 32 })
    void routesHashKeyMatchesAndPreservesCollidingRows( int partitions ) {
        var columnFlag = RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS;
        var partitionFlag = RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_PARTITIONS;
        boolean originalColumns = columnFlag.getBoolean();
        boolean originalPartitions = partitionFlag.getBoolean();
        try {
            executeStatements( ( sql, connection ) -> {
                sql.executeUpdate( "CREATE TABLE " + TABLE + " (order_id INTEGER PRIMARY KEY, product_name VARCHAR(32), quantity INTEGER) ON STORE " + DETAILS );
                try {
                    sql.executeUpdate( "INSERT INTO " + TABLE + " VALUES (1, 'Aa', 11), (2, 'BB', 22), (3, 'C', 33)" );
                    sql.executeUpdate( "ALTER TABLE " + TABLE + " PARTITION BY HASH (product_name) PARTITIONS " + partitions );
                    sql.executeUpdate( "ALTER TABLE " + TABLE + " ADD PLACEMENT (order_id, quantity) ON STORE " + QUANTITIES );
                    sql.executeUpdate( "ALTER TABLE " + TABLE + " MODIFY PLACEMENT DROP COLUMN quantity ON STORE " + DETAILS );
                    try ( PreparedStatement insert = connection.prepareStatement( "INSERT INTO " + TABLE + " VALUES (?, ?, ?)" ) ) {
                        insert.setInt( 1, 4 );
                        insert.setString( 2, "Aa" );
                        insert.setInt( 3, 44 );
                        insert.executeUpdate();
                        insert.setInt( 1, 5 );
                        insert.setString( 2, "polygenelubricants" );
                        insert.setInt( 3, 55 );
                        insert.executeUpdate();
                    }
                    connection.commit();
                    checkSplitTable( partitions );
                    if ( partitions == 2 ) {
                        // An unlabelled match scans the entire namespace. No table is singled out for pruning.
                        String anonymous = "MATCH (n {product_name:'Aa'}) RETURN n.order_id";
                        var expected = ImmutableMultiset.of( List.of( 1 ), List.of( 4 ) );
                        partitionFlag.setBoolean( false );
                        PlanCounts all = runQuery( anonymous, expected );
                        partitionFlag.setBoolean( true );
                        assertEquals( all, runQuery( anonymous, expected ), anonymous );

                        sql.executeUpdate( "UPDATE " + TABLE + " SET product_name='D' WHERE order_id=3" );
                        connection.commit();
                        for ( boolean prune : List.of( false, true ) ) {
                            partitionFlag.setBoolean( prune );
                            assertQuery( "MATCH (n:" + TABLE + " {product_name:'D'}) RETURN n.order_id", partitions, 0, ImmutableMultiset.of( List.of( 3 ) ) );
                        }
                    }
                } finally {
                    sql.executeUpdate( "DROP TABLE " + TABLE );
                }
            } );
        } finally {
            partitionFlag.setBoolean( originalPartitions );
            columnFlag.setBoolean( originalColumns );
        }
    }


    private static void checkSplitTable( int partitions ) {
        assertEquals( "Aa".hashCode(), "BB".hashCode() );
        // At two partitions also exercise all four combinations of horizontal and vertical pruning.
        for ( boolean columns : partitions == 2 ? List.of( false, true ) : List.of( true ) ) {
            RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS.setBoolean( columns );
            for ( boolean prune : List.of( false, true ) ) {
                RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_PARTITIONS.setBoolean( prune );
                int read = prune ? 1 : partitions;
                String match = "MATCH (n:" + TABLE + " {product_name:'Aa'}) RETURN ";
                assertQuery( match + "n.order_id", columns ? read : 2 * read, columns ? 0 : read,
                        ImmutableMultiset.of( List.of( 1 ), List.of( 4 ) ) );
                assertQuery( match + "n.order_id, n.quantity", 2 * read, read,
                        ImmutableMultiset.of( List.of( 1, 11 ), List.of( 4, 44 ) ) );
            }
        }

        // Same partition, different filter. A different partition also has to be chosen for 'C'.
        assertQuery( "MATCH (n:" + TABLE + " {product_name:'BB'}) RETURN n.order_id", 1, 0, ImmutableMultiset.of( List.of( 2 ) ) );
        assertQuery( "MATCH (n:" + TABLE + " {product_name:'C'}) RETURN n.order_id", 1, 0, ImmutableMultiset.of( List.of( 3 ) ) );
        // A non-power-of-two partition count also exercises the absolute value of the minimum signed hash.
        assertEquals( Integer.MIN_VALUE, "polygenelubricants".hashCode() );
        assertQuery( "MATCH (n:" + TABLE + " {product_name:'polygenelubricants'}) RETURN n.order_id", 1, 0, ImmutableMultiset.of( List.of( 5 ) ) );
        // A property equality on a different column cannot select a hash partition.
        assertQuery( "MATCH (n:" + TABLE + " {quantity:11}) RETURN n.order_id", partitions, 0, ImmutableMultiset.of( List.of( 1 ) ) );
    }


    private record PlanCounts( int scans, int joins ) {
    }


    private static void assertQuery( String query, int scans, int joins, ImmutableMultiset<List<Integer>> expected ) {
        assertEquals( new PlanCounts( scans, joins ), runQuery( query, expected ), query );
    }


    private static PlanCounts runQuery( String query, ImmutableMultiset<List<Integer>> expected ) {
        var tx = TestHelper.getInstance().getTransaction();
        try {
            var context = QueryContext.builder().query( query ).language( QueryLanguage.from( "cypher" ) )
                    .namespaceId( tx.getDefaultNamespace().id ).origin( "TableGraphPartitionPruningTest" )
                    .transactionManager( tx.getTransactionManager() ).transactions( List.of( tx ) ).batch( -1 ).build();
            var results = LanguageManager.getINSTANCE().anyQuery( context );
            assertEquals( 1, results.size(), query );
            var result = results.get( 0 );
            result.getException().ifPresent( error -> fail( query, error ) );
            var rows = result.getIterator().getAllRowsAndClose().stream()
                    .map( row -> row.stream().map( value -> value.asInteger().value ).toList() )
                    .collect( ImmutableMultiset.toImmutableMultiset() );
            assertEquals( expected, rows, query );
            var prepared = (PreparedResultImpl<?>) result.getImplementation().getPreparedResult();
            AlgNode plan = prepared.getRootAlg();
            var counts = new PlanCounts( count( plan, RelScan.class ), count( plan, Join.class ) );
            tx.commit();
            return counts;
        } finally {
            if ( tx.isActive() ) {
                tx.rollback( "Test did not complete" );
            }
        }
    }


    private static int count( AlgNode plan, Class<?> operator ) {
        return (operator.isInstance( plan ) ? 1 : 0) + plan.getInputs().stream().mapToInt( input -> count( input, operator ) ).sum();
    }

}

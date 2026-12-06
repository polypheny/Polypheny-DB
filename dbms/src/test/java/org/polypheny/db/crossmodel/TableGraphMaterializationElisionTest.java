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
import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.collect.ImmutableMultiset;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.Join;
import org.polypheny.db.algebra.core.lpg.LpgMatch;
import org.polypheny.db.algebra.core.relational.RelScan;
import org.polypheny.db.algebra.enumerable.EnumerableTransformer;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.languages.LanguageManager;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.prepare.Prepare.PreparedResultImpl;
import org.polypheny.db.processing.QueryContext;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;


class TableGraphMaterializationElisionTest extends CrossModelTestTemplate {

    private static final String TABLE = "elision_orders";
    private static final String DETAILS = "elisiondetails";
    private static final String QUANTITIES = "elisionquantities";
    private static final String MATCH = "MATCH (n:" + TABLE;
    private static final String PRODUCT = MATCH + " {product_name:'Aa'}) RETURN ";


    @BeforeAll
    static void createTable() {
        TestHelper.getInstance();
        executeStatements( ( sql, connection ) -> {
            TestHelper.addHsqldb( DETAILS, sql );
            TestHelper.addHsqldb( QUANTITIES, sql );
            sql.executeUpdate( "CREATE TABLE " + TABLE + " (order_id INTEGER PRIMARY KEY, product_name VARCHAR(32), quantity INTEGER) ON STORE " + DETAILS );
            sql.executeUpdate( "INSERT INTO " + TABLE + " VALUES (1,'Aa',7),(2,'Aa',7),(3,'Aa',NULL),(4,'BB',8),(5,'C',7)" );
            sql.executeUpdate( "ALTER TABLE " + TABLE + " PARTITION BY HASH (product_name) PARTITIONS 2" );
            sql.executeUpdate( "ALTER TABLE " + TABLE + " ADD PLACEMENT (order_id, quantity) ON STORE " + QUANTITIES );
            sql.executeUpdate( "ALTER TABLE " + TABLE + " MODIFY PLACEMENT DROP COLUMN quantity ON STORE " + DETAILS );
        } );
    }


    @AfterAll
    static void dropTable() {
        executeStatements( ( sql, connection ) -> {
            sql.executeUpdate( "DROP TABLE " + TABLE );
            TestHelper.dropAdapter( QUANTITIES, sql );
            TestHelper.dropAdapter( DETAILS, sql );
        } );
    }


    @Test
    void elisionPreservesTheTypedRowsIndependentlyOfBothPruningRules() {
        var flag = RuntimeConfig.CROSS_MODEL_ELIDE_GRAPH_MATERIALIZATION;
        var columns = RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS;
        var partitions = RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_PARTITIONS;
        boolean oldElision = flag.getBoolean();
        boolean oldColumns = columns.getBoolean();
        boolean oldPartitions = partitions.getBoolean();
        String query = PRODUCT + "n.order_id AS oid, n.quantity AS qty";
        var expected = ImmutableMultiset.of( List.of( 1, 7 ), List.of( 2, 7 ), Arrays.asList( 3, null ) );
        assertEquals( "Aa".hashCode(), "BB".hashCode() );
        try {
            for ( boolean pruneColumns : List.of( false, true ) ) {
                columns.setBoolean( pruneColumns );
                for ( boolean prunePartitions : List.of( false, true ) ) {
                    partitions.setBoolean( prunePartitions );
                    // Reuse the query text and caches across flag changes in both directions.
                    for ( boolean elide : List.of( false, true, false ) ) {
                        flag.setBoolean( elide );
                        Observation observed = execute( query );
                        assertEquals( List.of( "oid", "qty" ), observed.fields );
                        assertEquals( List.of( "ANY", "ANY" ), observed.types );
                        assertEquals( expected, observed.scalarRows() );
                        observed.assertMaterialized( !elide );
                        assertEquals( prunePartitions ? 2 : 4, count( observed.plan, RelScan.class ) );
                        assertEquals( prunePartitions ? 1 : 2, count( observed.plan, Join.class ) );
                    }
                }
            }
        } finally {
            flag.setBoolean( oldElision );
            columns.setBoolean( oldColumns );
            partitions.setBoolean( oldPartitions );
        }
    }


    @Test
    void unfilteredProjectionPreservesTheBagAcrossBothPartitionsAndStores() {
        var flag = RuntimeConfig.CROSS_MODEL_ELIDE_GRAPH_MATERIALIZATION;
        boolean previous = flag.getBoolean();
        String query = MATCH + ") RETURN n.product_name AS product, n.quantity AS qty";
        var expected = ImmutableMultiset.of( List.of( "Aa", 7 ), List.of( "Aa", 7 ), Arrays.asList( "Aa", null ),
                List.of( "BB", 8 ), List.of( "C", 7 ) );
        try {
            for ( boolean elide : List.of( false, true ) ) {
                flag.setBoolean( elide );
                var observed = execute( query );
                assertEquals( expected, observed.scalarRows() );
                assertEquals( List.of( "product", "qty" ), observed.fields );
                assertEquals( List.of( "ANY", "ANY" ), observed.types );
                observed.assertMaterialized( !elide );
                assertEquals( 4, count( observed.plan, RelScan.class ) );
                assertEquals( 2, count( observed.plan, Join.class ) );
            }
        } finally {
            flag.setBoolean( previous );
        }
    }


    @Test
    void preservesDuplicatesNullsMissingPropertiesAndCypherEquality() {
        var flag = RuntimeConfig.CROSS_MODEL_ELIDE_GRAPH_MATERIALIZATION;
        boolean previous = flag.getBoolean();
        try {
            for ( boolean elide : List.of( false, true ) ) {
                flag.setBoolean( elide );
                var duplicates = execute( PRODUCT + "n.quantity AS qty, n.unknown AS absent" );
                var expected = ImmutableMultiset.of( Arrays.asList( 7, null ), Arrays.asList( 7, null ), Arrays.asList( null, null ) );
                assertEquals( expected, duplicates.scalarRows() );
                assertEquals( List.of( "qty", "absent" ), duplicates.fields );
                assertEquals( List.of( "ANY", "ANY" ), duplicates.types );

                var sorted = execute( PRODUCT + "n.order_id AS oid ORDER BY oid DESC" );
                sorted.assertMaterialized( !elide );
                assertEquals( List.of( 3, 2, 1 ), sorted.rows.stream().map( row -> row.get( 0 ).asInteger().value ).toList() );
                assertTrue( execute( MATCH + " {product_name:'aa'}) RETURN n.order_id" ).rows.isEmpty() );
                assertEquals( ImmutableMultiset.of( List.of( 1 ), List.of( 2 ), List.of( 5 ) ),
                        execute( MATCH + " {quantity:7.0}) RETURN n.order_id" ).scalarRows() );
                assertEquals( ImmutableMultiset.of( List.of( 1 ), List.of( 2 ) ),
                        execute( MATCH + " {product_name:'Aa',quantity:7}) RETURN n.order_id" ).scalarRows() );
                assertTrue( execute( MATCH + " {quantity:'7'}) RETURN n.order_id" ).rows.isEmpty() );
                assertTrue( execute( MATCH + " {unknown:7}) RETURN n.order_id" ).rows.isEmpty() );
                assertTrue( execute( MATCH + " {quantity:null}) RETURN n.order_id" ).rows.isEmpty() );
            }
        } finally {
            flag.setBoolean( previous );
        }
    }


    @Test
    void retainsMaterializationForNodeResultsAndSingleColumnTables() {
        var flag = RuntimeConfig.CROSS_MODEL_ELIDE_GRAPH_MATERIALIZATION;
        boolean previous = flag.getBoolean();
        try {
            flag.setBoolean( true );
            var nodes = execute( PRODUCT + "n" );
            nodes.assertMaterialized( true );
            assertEquals( ImmutableMultiset.of( 1, 2, 3 ), nodes.rows.stream().map( row -> {
                var node = row.get( 0 ).asNode();
                assertEquals( List.of( PolyString.of( TABLE ) ), List.copyOf( node.labels ) );
                assertEquals( "Aa", node.properties.get( PolyString.of( "product_name" ) ).asString().value );
                return node.properties.get( PolyString.of( "order_id" ) ).asInteger().value;
            } ).collect( ImmutableMultiset.toImmutableMultiset() ) );

            executeStatements( ( sql, connection ) -> {
                sql.executeUpdate( "CREATE TABLE elision_single (order_id INTEGER PRIMARY KEY) ON STORE " + DETAILS );
                try {
                    sql.executeUpdate( "INSERT INTO elision_single VALUES (1)" );
                    connection.commit();
                    var single = execute( "MATCH (n:elision_single) RETURN n.order_id AS oid" );
                    single.assertMaterialized( true );
                    assertEquals( 1, single.rows.size() );
                    assertTrue( single.rows.get( 0 ).get( 0 ).isString() );
                } finally {
                    sql.executeUpdate( "DROP TABLE elision_single" );
                }
            } );
        } finally {
            flag.setBoolean( previous );
        }
    }


    private record Observation( List<String> fields, List<String> types, List<List<PolyValue>> rows, AlgNode plan ) {

        private ImmutableMultiset<List<Object>> scalarRows() {
            return rows.stream().map( row -> row.stream().map( value -> value == null || value.isNull() ? null : value.toJava() ).toList() )
                    .collect( ImmutableMultiset.toImmutableMultiset() );
        }


        private void assertMaterialized( boolean expected ) {
            assertEquals( expected ? 1 : 0, count( plan, EnumerableTransformer.class ) );
            assertEquals( expected ? 1 : 0, count( plan, LpgMatch.class ) );
        }

    }


    private static Observation execute( String query ) {
        var tx = TestHelper.getInstance().getTransaction();
        try {
            var context = QueryContext.builder().query( query ).language( QueryLanguage.from( "cypher" ) )
                    .namespaceId( tx.getDefaultNamespace().id ).origin( "TableGraphMaterializationElisionTest" )
                    .transactionManager( tx.getTransactionManager() ).transactions( List.of( tx ) ).batch( -1 ).build();
            var results = LanguageManager.getINSTANCE().anyQuery( context );
            assertEquals( 1, results.size(), query );
            var result = results.get( 0 );
            result.getException().ifPresent( error -> fail( query, error ) );
            var fields = result.getImplementation().tupleType.getFields();
            var rows = result.getIterator().getAllRowsAndClose();
            var prepared = (PreparedResultImpl<?>) result.getImplementation().getPreparedResult();
            var observed = new Observation( fields.stream().map( field -> field.getName() ).toList(),
                    fields.stream().map( field -> field.getType().getFullTypeString() ).toList(), rows, prepared.getRootAlg() );
            tx.commit();
            return observed;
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

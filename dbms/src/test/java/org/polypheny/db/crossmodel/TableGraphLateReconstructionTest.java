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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.collect.ImmutableMultiset;
import java.sql.Types;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.polypheny.db.StatisticsManager;
import org.polypheny.db.TestHelper;
import org.polypheny.db.adapter.BatchedKeyLookup;
import org.polypheny.db.adapter.BatchedKeyLookup.Access;
import org.polypheny.db.adapter.BatchedKeyLookup.Batch;
import org.polypheny.db.adapter.BatchedKeyLookup.Decision;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.config.RuntimeConfig.LateReconstruction;
import org.polypheny.db.information.Information;
import org.polypheny.db.information.InformationPolyAlg.PlanType;
import org.polypheny.db.information.InformationTable;
import org.polypheny.db.languages.LanguageManager;
import org.polypheny.db.languages.NodeParseException;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.monitoring.events.MonitoringType;
import org.polypheny.db.prepare.Prepare.PreparedResultImpl;
import org.polypheny.db.processing.ImplementationContext.ExecutedContext;
import org.polypheny.db.processing.QueryContext;
import org.polypheny.db.runtime.Hook;
import org.polypheny.db.runtime.Hook.JdbcRead;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.webui.PolyPlanBuilder;


class TableGraphLateReconstructionTest extends CrossModelTestTemplate {

    private static final String TABLE = "late_orders";
    private static final String DETAILS = "latedetails";
    private static final String QUANTITIES = "latequantities";
    private static final int MATCHES = BatchedKeyLookup.BATCH_SIZE + 3;
    private static final String MATCH = "MATCH (n:" + TABLE + " {product_name:'%s'}) RETURN ";
    private static final String QUANTITIES_QUERY = MATCH + "n.quantity AS qty, n.unknown AS absent";

    private Enum<?> previousMode;
    private boolean previousElision;
    private boolean previousColumns;
    private boolean previousPartitions;


    @BeforeAll
    static void createTable() {
        TestHelper.getInstance();
        executeStatements( ( sql, connection ) -> {
            TestHelper.addHsqldb( DETAILS, sql );
            TestHelper.addHsqldb( QUANTITIES, sql );
            sql.executeUpdate( "CREATE TABLE " + TABLE + " (order_id INTEGER PRIMARY KEY, product_name VARCHAR(32), quantity INTEGER) ON STORE " + DETAILS );
            String hits = IntStream.rangeClosed( 1, MATCHES ).mapToObj( i -> "(" + i + ",'Aa'," + (i == MATCHES ? "NULL" : "7") + ")" )
                    .collect( Collectors.joining( "," ) );
            sql.executeUpdate( "INSERT INTO " + TABLE + " VALUES " + hits + ",(-1,'BB',8),(-2,'C',7)" );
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


    @BeforeEach
    void enableTableView() {
        previousMode = RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.getEnum();
        previousElision = RuntimeConfig.CROSS_MODEL_ELIDE_GRAPH_MATERIALIZATION.getBoolean();
        previousColumns = RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS.getBoolean();
        previousPartitions = RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_PARTITIONS.getBoolean();
        RuntimeConfig.CROSS_MODEL_ELIDE_GRAPH_MATERIALIZATION.setBoolean( true );
        RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS.setBoolean( true );
        RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_PARTITIONS.setBoolean( true );
    }


    @AfterEach
    void restoreSettings() {
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( previousMode );
        RuntimeConfig.CROSS_MODEL_ELIDE_GRAPH_MATERIALIZATION.setBoolean( previousElision );
        RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS.setBoolean( previousColumns );
        RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_PARTITIONS.setBoolean( previousPartitions );
    }


    @Test
    void choosesThreePhysicalPlansAndPreservesBagsWithCachesEnabled() {
        var expected = ImmutableMultiset.<List<Object>>builder().addCopies( Arrays.asList( 7, null ), MATCHES - 1 )
                .add( Arrays.asList( null, null ) ).build();
        var catalog = Catalog.snapshot();
        long receivingStore = catalog.getAdapter( QUANTITIES ).orElseThrow().id;
        long tableId = catalog.rel().getTable( Catalog.DEFAULT_NAMESPACE_NAME, TABLE ).orElseThrow().id;
        var quantityTables = catalog.alloc().getFromLogical( tableId ).stream().filter( allocation -> allocation.adapterId == receivingStore )
                .map( allocation -> Catalog.getInstance().getAdapterCatalog( receivingStore ).orElseThrow().getPhysicalsFromAllocs( allocation.id ).get( 0 ) )
                .map( physical -> "\"" + physical.name + "\"" ).toList();
        for ( var mode : List.of( LateReconstruction.OFF, LateReconstruction.FILTER_ONLY, LateReconstruction.BATCHED, LateReconstruction.OFF ) ) {
            RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( mode );
            var read = execute( QUANTITIES_QUERY.formatted( "Aa" ) );
            assertEquals( expected, read.rows );
            assertEquals( List.of( List.of( "qty", "ANY" ), List.of( "absent", "ANY" ) ), read.fields );
            assertFalse( read.plan.contains( "E_TRANSFORMER[" ), read.plan );
            assertFalse( read.plan.contains( "E_FOREIGN_KEY_GRAPH[" ), read.plan );
            int equals = read.plan.indexOf( "CYPHER_EQUALS(" );
            assertTrue( equals >= 0, read.plan );
            int ordinaryJoin = read.plan.indexOf( "E_JOIN[" );
            // The chosen bucket contains the matching orders and the distinct, colliding product BB.
            long rightScanRows = read.scans.stream().filter( scan -> !scan.sql().contains( "?" ) )
                    .filter( scan -> quantityTables.stream().anyMatch( table -> scan.sql().contains( table ) ) )
                    .mapToLong( JdbcRead::rows ).sum();
            assertEquals( mode == LateReconstruction.BATCHED ? 0 : MATCHES + 1, rightScanRows, read.scans::toString );
            if ( mode == LateReconstruction.BATCHED ) {
                assertEquals( -1, ordinaryJoin, read.plan );
                assertTrue( read.plan.contains( "E_BATCH_LOOKUP_JOIN[" ), read.plan );
            } else {
                assertTrue( ordinaryJoin >= 0, read.plan );
                assertTrue( read.batches.isEmpty() );
                assertEquals( mode == LateReconstruction.OFF, equals < ordinaryJoin, read.plan );
            }
        }
    }


    @Test
    void sendsOnlyMatchingKeysInBoundedPreparedJdbcLookups() {
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.BATCHED );
        long receivingStore = Catalog.snapshot().getAdapter( QUANTITIES ).orElseThrow().id;
        assertEquals( "Aa".hashCode(), "BB".hashCode() );
        var hits = execute( QUANTITIES_QUERY.formatted( "Aa" ) );
        var keys = ImmutableMultiset.<Integer>builder();
        assertEquals( 2, hits.batches.size() );
        for ( Batch batch : hits.batches ) {
            assertEquals( receivingStore, batch.adapterId() );
            assertTrue( !batch.keys().isEmpty() && batch.keys().size() <= BatchedKeyLookup.BATCH_SIZE );
            assertEquals( batch.keys().size(), batch.returnedRows() );
            assertTrue( batch.sql().matches( "(?is).*\\bIN\\s*\\(.*" ), batch.sql() );
            assertEquals( batch.keys().size(), batch.sql().chars().filter( c -> c == '?' ).count(), batch.sql() );
            batch.keys().forEach( key -> keys.add( key.asInteger().value ) );
        }
        assertEquals( ImmutableMultiset.copyOf( IntStream.rangeClosed( 1, MATCHES ).boxed().toList() ), keys.build() );

        var collider = execute( QUANTITIES_QUERY.formatted( "BB" ) );
        assertEquals( ImmutableMultiset.of( Arrays.asList( 8, null ) ), collider.rows );
        assertEquals( 1, collider.batches.size() );
        assertEquals( List.of( -1 ), collider.batches.get( 0 ).keys().stream().map( key -> key.asInteger().value ).toList() );
        var missing = execute( QUANTITIES_QUERY.formatted( "aa" ) );
        assertTrue( missing.plan.contains( "E_BATCH_LOOKUP_JOIN[" ), missing.plan );
        assertTrue( missing.rows.isEmpty() );
        assertTrue( missing.batches.isEmpty(), "No candidate keys should open a lookup on the other store" );
    }


    @Test
    void declinesLookupsForMixedPredicatesOrWhenMaterializationIsRequired() {
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.BATCHED );
        String match = MATCH.formatted( "BB" );
        var oneStore = execute( match + "n.order_id AS oid" );
        assertEquals( ImmutableMultiset.of( List.of( -1 ) ), oneStore.rows );
        assertFalse( oneStore.plan.contains( QUANTITIES + "." ), oneStore.plan );
        assertTrue( oneStore.batches.isEmpty() );
        var mixed = execute( "MATCH (n:" + TABLE + " {product_name:'BB',quantity:8}) RETURN n.order_id" );
        assertEquals( ImmutableMultiset.of( List.of( -1 ) ), mixed.rows );
        assertFalse( mixed.plan.contains( "E_BATCH_LOOKUP_JOIN[" ), mixed.plan );
        assertTrue( mixed.batches.isEmpty() );
        RuntimeConfig.CROSS_MODEL_ELIDE_GRAPH_MATERIALIZATION.setBoolean( false );
        var materialized = execute( match + "n.quantity AS qty" );
        assertTrue( materialized.plan.contains( "E_FOREIGN_KEY_GRAPH[" ), materialized.plan );
        assertEquals( ImmutableMultiset.of( List.of( 8 ) ), materialized.rows );
        assertTrue( materialized.batches.isEmpty() );
    }


    @Test
    void filtersOnTheOtherStoreAndFetchesDetailsAcrossBothPartitions() {
        String query = "MATCH (n:" + TABLE + " {quantity:7}) RETURN n.product_name AS product, n.quantity AS qty";
        var expected = ImmutableMultiset.<List<Object>>builder().addCopies( List.of( "Aa", 7 ), MATCHES - 1 ).add( List.of( "C", 7 ) ).build();
        long receivingStore = Catalog.snapshot().getAdapter( DETAILS ).orElseThrow().id;
        for ( var mode : List.of( LateReconstruction.OFF, LateReconstruction.FILTER_ONLY, LateReconstruction.BATCHED ) ) {
            RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( mode );
            var read = execute( query );
            assertEquals( expected, read.rows );
            assertEquals( List.of( List.of( "product", "ANY" ), List.of( "qty", "ANY" ) ), read.fields );
            if ( mode == LateReconstruction.BATCHED ) {
                assertEquals( 2, read.plan.lines().filter( line -> line.contains( "E_BATCH_LOOKUP_JOIN[" ) ).count(), read.plan );
                assertEquals( 2, read.batches.stream().map( Batch::allocationId ).distinct().count() );
                assertTrue( read.batches.stream().allMatch( batch -> batch.adapterId() == receivingStore ) );
                var received = read.batches.stream().flatMap( batch -> batch.keys().stream() ).map( key -> key.asInteger().value )
                        .collect( ImmutableMultiset.toImmutableMultiset() );
                assertEquals( ImmutableMultiset.<Integer>builder().addAll( IntStream.range( 1, MATCHES ).boxed().toList() ).add( -2 ).build(), received );
            } else {
                assertTrue( read.batches.isEmpty() );
            }
        }
    }


    @Test
    void adaptsIndependentlyToDenseAndSparsePartitionsOfOneMatch() {
        var catalog = Catalog.snapshot();
        long tableId = catalog.rel().getTable( Catalog.DEFAULT_NAMESPACE_NAME, TABLE ).orElseThrow().id;
        StatisticsManager.getInstance().updateRowCountPerEntity( tableId, MATCHES + 2, MonitoringType.SET_ROW_COUNT );
        String query = "MATCH (n:" + TABLE + " {quantity:7}) RETURN n.product_name AS product, n.quantity AS qty";
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.FILTER_ONLY );
        var forcedScan = execute( query );
        var expected = ImmutableMultiset.<List<Object>>builder().addCopies( List.of( "Aa", 7 ), MATCHES - 1 ).add( List.of( "C", 7 ) ).build();
        assertEquals( expected, forcedScan.rows );
        assertTrue( forcedScan.decisions.isEmpty() );
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.AUTO );
        var adaptive = execute( query );
        assertEquals( expected, adaptive.rows );
        assertEquals( forcedScan.fields, adaptive.fields );
        assertEquals( 2, adaptive.plan.lines().filter( line -> line.contains( "scanThreshold=" ) ).count(), adaptive.plan );
        assertEquals( ImmutableMultiset.of( Access.SCAN, Access.BATCHED ),
                adaptive.decisions.stream().map( Decision::access ).collect( ImmutableMultiset.toImmutableMultiset() ) );
        var dense = adaptive.decisions.stream().filter( d -> d.access() == Access.SCAN ).findFirst().orElseThrow();
        var sparse = adaptive.decisions.stream().filter( d -> d.access() == Access.BATCHED ).findFirst().orElseThrow();
        assertNotEquals( dense.partitionId(), sparse.partitionId() );
        assertEquals( catalog.getAdapter( DETAILS ).orElseThrow().id, dense.adapterId() );
        assertEquals( dense.adapterId(), sparse.adapterId() );
        assertEquals( dense.threshold() + 1, dense.bufferedRows() );
        assertEquals( 1, sparse.bufferedRows() );
        assertEquals( 1, adaptive.batches.size() );
        assertEquals( sparse.allocationId(), adaptive.batches.get( 0 ).allocationId() );
        assertEquals( List.of( -2 ), adaptive.batches.get( 0 ).keys().stream().map( key -> key.asInteger().value ).toList() );

        String missing = QUANTITIES_QUERY.formatted( "aa" );
        var empty = execute( missing );
        assertTrue( empty.rows.isEmpty() );
        assertEquals( List.of( Access.EMPTY ), empty.decisions.stream().map( Decision::access ).toList() );
        assertTrue( empty.batches.isEmpty() );
        assertEquals( 1, empty.scans.size(), "An empty candidate stream must read only the driver" );

        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.BATCHED );
        var forcedLookup = execute( query );
        assertEquals( adaptive.rows, forcedLookup.rows );
        assertTrue( forcedLookup.decisions.isEmpty() );
        assertFalse( forcedLookup.plan.contains( "scanThreshold=" ), forcedLookup.plan );
    }


    @Test
    void replansTheSameMatchWithNewStatisticsAndReplaysTheCapturedThreshold() throws NodeParseException {
        var table = Catalog.snapshot().rel().getTable( Catalog.DEFAULT_NAMESPACE_NAME, TABLE ).orElseThrow();
        var statistics = StatisticsManager.getInstance();
        String query = MATCH.formatted( "BB" ) + "n.order_id AS oid, n.quantity AS qty";
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.AUTO );
        Observation original;
        // A pessimistic estimate makes even one lookup more expensive than the scan.
        statistics.updateRowCountPerEntity( table.id, 2, MonitoringType.SET_ROW_COUNT );
        try {
            original = execute( query );
            assertEquals( List.of( Access.SCAN ), original.decisions.stream().map( Decision::access ).toList() );
            assertTrue( original.plan.contains( "scanThreshold=0" ), original.plan );
        } finally {
            statistics.updateRowCountPerEntity( table.id, MATCHES + 2, MonitoringType.SET_ROW_COUNT );
        }
        var refreshed = execute( query );
        assertEquals( List.of( Access.BATCHED ), refreshed.decisions.stream().map( Decision::access ).toList() );
        assertTrue( refreshed.decisions.get( 0 ).threshold() > 0 );
        assertEquals( original.rows, refreshed.rows );

        // A saved physical plan retains its captured decision boundary even with AUTO disabled.
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.OFF );
        var tx = TestHelper.getInstance().getTransaction();
        try {
            var statement = tx.createStatement();
            var root = PolyPlanBuilder.buildFromPolyAlg( original.plan, PlanType.PHYSICAL, statement );
            assertEquals( original.plan, root.alg.buildPolyAlgebra( "" ) );
            var decisions = new ConcurrentLinkedQueue<Decision>();
            try ( var hook = Hook.FRAGMENT_RECONSTRUCTION.add( (Decision d) -> decisions.add( d ) ) ) {
                var physical = statement.getQueryProcessor().prepareQuery( root, true, true, false );
                var rows = physical.execute( statement, -1 ).getAllRowsAndClose();
                assertEquals( original.rows, values( rows ) );
                assertEquals( original.cellTypes, cellTypes( rows ) );
                assertEquals( original.decisions, List.copyOf( decisions ) );
            }
            tx.getQueryAnalyzer().visitInformationTarget( manager -> {
                var labels = Information.mapper.valueToTree( List.of( "Partition", "Adapter", "Allocation", "Scan threshold", "Buffered candidates", "Access" ) );
                var decisionTables = Arrays.stream( manager.getInformationArray() ).filter( InformationTable.class::isInstance )
                        .filter( info -> labels.equals( Information.mapper.valueToTree( info ).get( "labels" ) ) ).toList();
                assertEquals( 1, decisionTables.size() );
                var info = decisionTables.get( 0 );
                assertEquals( "Physical Query Plan", manager.getPage( manager.getGroup( info.getGroup() ).getPageId() ).getName() );
                Decision d = original.decisions.get( 0 );
                var expected = List.of( Long.toString( d.partitionId() ), Long.toString( d.adapterId() ), Long.toString( d.allocationId() ),
                        Integer.toString( d.threshold() ), Integer.toString( d.bufferedRows() ), d.access().name() );
                assertEquals( Information.mapper.valueToTree( List.of( expected ) ), Information.mapper.valueToTree( info ).get( "rows" ) );
            } );
            tx.commit();
        } finally {
            if ( tx.isActive() ) {
                tx.rollback( "Adaptive replay failed" );
            }
        }
    }


    @Test
    void retainsTheCompleteJoinOnCompositePrimaryKeys() {
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.BATCHED );
        String table = "late_composite";
        executeStatements( ( sql, connection ) -> {
            sql.executeUpdate( "CREATE TABLE " + table + " (tenant INTEGER NOT NULL, order_id INTEGER NOT NULL, product_name VARCHAR(32), "
                    + "quantity INTEGER, PRIMARY KEY (tenant,order_id)) ON STORE " + DETAILS );
            try {
                sql.executeUpdate( "INSERT INTO " + table + " VALUES (1,1,'Aa',2),(2,1,'BB',8),(1,2,'Aa',3)" );
                sql.executeUpdate( "ALTER TABLE " + table + " ADD PLACEMENT (tenant,order_id,quantity) ON STORE " + QUANTITIES );
                sql.executeUpdate( "ALTER TABLE " + table + " MODIFY PLACEMENT DROP COLUMN quantity ON STORE " + DETAILS );
                connection.commit();
                var read = execute( "MATCH (n:" + table + " {product_name:'Aa'}) RETURN n.tenant, n.order_id, n.quantity" );
                assertEquals( ImmutableMultiset.of( List.of( 1, 1, 2 ), List.of( 1, 2, 3 ) ), read.rows );
                assertTrue( read.plan.contains( "E_JOIN[" ), read.plan );
                assertFalse( read.plan.contains( "E_BATCH_LOOKUP_JOIN[" ), read.plan );
                assertTrue( read.batches.isEmpty() );
            } finally {
                sql.executeUpdate( "DROP TABLE " + table );
            }
        } );
    }


    @Test
    void preservesAdjacentBigintKeysAndNullableBooleanPayloads() {
        String table = "late_bigint";
        long first = 9_007_199_254_740_992L;
        long second = first + 1;
        executeStatements( ( sql, connection ) -> {
            sql.executeUpdate( "CREATE TABLE " + table + " (order_id BIGINT PRIMARY KEY, product_name VARCHAR(32), paid BOOLEAN) ON STORE " + DETAILS );
            try {
                try ( var insert = connection.prepareStatement( "INSERT INTO " + table + " VALUES (?, 'target', ?)" ) ) {
                    insert.setLong( 1, first );
                    insert.setBoolean( 2, true );
                    insert.executeUpdate();
                    insert.setLong( 1, second );
                    insert.setNull( 2, Types.BOOLEAN );
                    insert.executeUpdate();
                }
                sql.executeUpdate( "ALTER TABLE " + table + " ADD PLACEMENT (order_id, paid) ON STORE " + QUANTITIES );
                sql.executeUpdate( "ALTER TABLE " + table + " MODIFY PLACEMENT DROP COLUMN paid ON STORE " + DETAILS );
                connection.commit();
                for ( var mode : List.of( LateReconstruction.OFF, LateReconstruction.BATCHED ) ) {
                    RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( mode );
                    var read = execute( "MATCH (n:" + table + " {product_name:'target'}) RETURN n.order_id AS oid, n.paid AS paid" );
                    assertEquals( ImmutableMultiset.of( List.of( first, true ), Arrays.asList( second, null ) ), read.rows );
                    assertEquals( List.of( List.of( "oid", "ANY" ), List.of( "paid", "ANY" ) ), read.fields );
                    if ( mode == LateReconstruction.BATCHED ) {
                        assertEquals( 1, read.batches.size() );
                        var keys = read.batches.get( 0 ).keys().stream().map( key -> key.asLong().value ).collect( ImmutableMultiset.toImmutableMultiset() );
                        assertEquals( ImmutableMultiset.of( first, second ), keys );
                        assertEquals( 2, read.batches.get( 0 ).returnedRows() );
                    }
                }
            } finally {
                sql.executeUpdate( "DROP TABLE " + table );
            }
        } );
    }


    @Test
    void replaysTheCapturedPhysicalLookupOnItsOriginalAllocation() throws NodeParseException {
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.BATCHED );
        String query = MATCH.formatted( "BB" ) + "n.quantity AS units";
        var original = execute( query );
        assertTrue( original.plan.lines().findFirst().orElseThrow().contains( "outModel=GRAPH" ), original.plan );
        assertEquals( 1, original.batches.size() );
        long target = original.batches.get( 0 ).allocationId();
        // Both literals map to the captured partition. Replay the stored tree without invoking the router.
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.OFF );
        var tx = TestHelper.getInstance().getTransaction();
        try {
            for ( String literal : List.of( "BB", "Aa" ) ) {
                String text = original.plan.replace( "'BB'", "'" + literal + "'" );
                var statement = tx.createStatement();
                var root = PolyPlanBuilder.buildFromPolyAlg( text, PlanType.PHYSICAL, statement );
                assertEquals( text, root.alg.buildPolyAlgebra( "" ), "Physical lookup target and output model must survive serialization" );
                var batches = new ConcurrentLinkedQueue<Batch>();
                try ( var hook = Hook.BATCH_KEY_LOOKUP.add( (Batch batch) -> batches.add( batch ) ) ) {
                    var physical = statement.getQueryProcessor().prepareQuery( root, true, true, false );
                    var replayed = physical.execute( statement, -1 ).getAllRowsAndClose();
                    var rows = values( replayed );
                    var types = physical.tupleType.getFields().stream().map( f -> List.of( f.getName(), f.getType().getFullTypeString() ) ).toList();
                    assertEquals( original.fields, types, () -> "Declared result fields after physical replay; original cells "
                            + original.cellTypes + ", replayed cells " + cellTypes( replayed ) );
                    if ( literal.equals( "BB" ) ) {
                        assertEquals( original.cellTypes, cellTypes( replayed ), "Runtime PolyValue and Java types after physical replay" );
                        assertEquals( original.rows, rows );
                        assertEquals( original.batches, List.copyOf( batches ) );
                    } else {
                        assertEquals( ImmutableMultiset.<List<Object>>builder().addCopies( List.of( 7 ), MATCHES - 1 )
                                .add( Arrays.asList( (Object) null ) ).build(), rows );
                        assertEquals( 2, batches.size() );
                        assertTrue( batches.stream().allMatch( batch -> batch.allocationId() == target ) );
                    }
                }
            }
            tx.commit();
        } finally {
            if ( tx.isActive() ) {
                tx.rollback( "Physical replay failed" );
            }
        }
    }


    @Test
    void readsUncommittedQuantitiesFromTheRequestingTransaction() {
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.BATCHED );
        String query = QUANTITIES_QUERY.formatted( "BB" );
        var tx = TestHelper.getInstance().getTransaction();
        try {
            executeStatement( tx, "sql", "UPDATE " + TABLE + " SET quantity=99 WHERE order_id=-1" ).getIterator().getAllRowsAndClose();
            var read = readCypher( tx, query );
            assertEquals( ImmutableMultiset.of( Arrays.asList( 99, null ) ), read.rows );
            assertEquals( 1, read.batches.size() );
        } finally {
            if ( tx.isActive() ) {
                tx.rollback( "Discard test update" );
            }
        }
        assertEquals( ImmutableMultiset.of( Arrays.asList( 8, null ) ), execute( query ).rows );
    }


    @Test
    void adaptiveScanReadsTheRequestingTransactionsUncommittedPayload() {
        var table = Catalog.snapshot().rel().getTable( Catalog.DEFAULT_NAMESPACE_NAME, TABLE ).orElseThrow();
        StatisticsManager.getInstance().updateRowCountPerEntity( table.id, MATCHES + 2, MonitoringType.SET_ROW_COUNT );
        RuntimeConfig.CROSS_MODEL_LATE_RECONSTRUCTION.setEnum( LateReconstruction.AUTO );
        String query = QUANTITIES_QUERY.formatted( "Aa" );
        var tx = TestHelper.getInstance().getTransaction();
        try {
            executeStatement( tx, "sql", "UPDATE " + TABLE + " SET quantity=99 WHERE order_id=1" ).getIterator().getAllRowsAndClose();
            var read = readCypher( tx, query );
            assertEquals( List.of( Access.SCAN ), read.decisions.stream().map( Decision::access ).toList() );
            assertEquals( ImmutableMultiset.<List<Object>>builder().addCopies( Arrays.asList( 7, null ), MATCHES - 2 )
                    .add( Arrays.asList( 99, null ) ).add( Arrays.asList( null, null ) ).build(), read.rows );
        } finally {
            if ( tx.isActive() ) {
                tx.rollback( "Discard adaptive scan test update" );
            }
        }
        assertEquals( ImmutableMultiset.<List<Object>>builder().addCopies( Arrays.asList( 7, null ), MATCHES - 1 )
                .add( Arrays.asList( null, null ) ).build(), execute( query ).rows );
    }


    private record Observation( List<List<String>> fields, ImmutableMultiset<List<Object>> rows, ImmutableMultiset<List<String>> cellTypes, String plan, List<Batch> batches, List<JdbcRead> scans, List<Decision> decisions ) {
    }


    private static Observation execute( String query ) {
        var tx = TestHelper.getInstance().getTransaction();
        try {
            var read = readCypher( tx, query );
            tx.commit();
            return read;
        } finally {
            if ( tx.isActive() ) {
                tx.rollback( "Test did not complete" );
            }
        }
    }


    private static Observation readCypher( Transaction tx, String query ) {
        var batches = new ConcurrentLinkedQueue<Batch>();
        var scans = new ConcurrentLinkedQueue<JdbcRead>();
        var decisions = new ConcurrentLinkedQueue<Decision>();
        try ( var decisionHook = Hook.FRAGMENT_RECONSTRUCTION.add( (Decision d) -> decisions.add( d ) );
                var lookupHook = Hook.BATCH_KEY_LOOKUP.add( (Batch batch) -> batches.add( batch ) );
                var scanHook = Hook.JDBC_RESULT_SET.add( (JdbcRead scan) -> scans.add( scan ) ) ) {
            var result = executeStatement( tx, "cypher", query );
            var impl = result.getImplementation();
            var fields = impl.tupleType.getFields().stream().map( f -> List.of( f.getName(), f.getType().getFullTypeString() ) ).toList();
            var rows = result.getIterator().getAllRowsAndClose();
            String plan = ((PreparedResultImpl<?>) impl.getPreparedResult()).getRootAlg().buildPolyAlgebra( "" );
            return new Observation( fields, values( rows ), cellTypes( rows ), plan, List.copyOf( batches ), List.copyOf( scans ), List.copyOf( decisions ) );
        }
    }


    private static ImmutableMultiset<List<Object>> values( List<List<PolyValue>> rows ) {
        return rows.stream().map( row -> row.stream().map( value -> value == null || value.isNull() ? null : value.toJava() ).toList() )
                .collect( ImmutableMultiset.toImmutableMultiset() );
    }


    private static ImmutableMultiset<List<String>> cellTypes( List<List<PolyValue>> rows ) {
        return rows.stream().map( row -> row.stream().map( value -> value == null || value.isNull() ? "NULL" :
                        value.getClass().getSimpleName() + "(" + value.getType() + ", " + value.toJava().getClass().getSimpleName() + "): " + value.toTypedJson() ).toList() )
                .collect( ImmutableMultiset.toImmutableMultiset() );
    }


    private static ExecutedContext executeStatement( Transaction tx, String language, String query ) {
        tx.setUseCache( true );
        var context = QueryContext.builder().query( query ).language( QueryLanguage.from( language ) ).namespaceId( tx.getDefaultNamespace().id )
                .usesCache( true ).origin( "TableGraphLateReconstructionTest" ).batch( -1 ).transactionManager( tx.getTransactionManager() )
                .transactions( List.of( tx ) ).build();
        var results = LanguageManager.getINSTANCE().anyQuery( context );
        assertEquals( 1, results.size(), query );
        var result = results.get( 0 );
        result.getException().ifPresent( error -> fail( query, error ) );
        return result;
    }

}

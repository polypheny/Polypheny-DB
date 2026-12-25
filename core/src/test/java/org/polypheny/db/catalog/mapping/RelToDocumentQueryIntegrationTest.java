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

package org.polypheny.db.catalog.mapping;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.algebra.logical.document.LogicalDocumentScan;
import org.polypheny.db.algebra.mapping.DocProjectionTestSupport;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.catalogs.RelAdapterCatalog;
import org.polypheny.db.catalog.entity.LogicalAdapter.AdapterType;
import org.polypheny.db.catalog.entity.allocation.AllocationCollection;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.logical.LogicalCollection;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.catalog.impl.PolyCatalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.PartitionType;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.catalog.logistic.PlacementType;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.hep.HepPlanner;
import org.polypheny.db.plan.hep.HepProgramBuilder;
import org.polypheny.db.processing.LogicalAlgAnalyzeShuttle;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class RelToDocumentQueryIntegrationTest {

    private PolyCatalog catalog;
    private RelAdapterCatalog adapter;
    private LogicalTable table;
    private LogicalColumn column;
    private AllocationTable source;
    private LogicalCollection collection;
    private AllocationCollection target;
    private SchemaMapping mapping;


    @BeforeEach
    void setUp() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        Catalog.mode = RunMode.TEST;
        Catalog.memoryCatalog = true;
        DocProjectionTestSupport.ensureCodegenLanguages();
        catalog = new PolyCatalog();
        Catalog.setAndGetInstance( catalog );
        catalog.init();
        long namespace = catalog.createNamespace( "source", DataModel.RELATIONAL, false, false );
        table = catalog.getLogicalRel( namespace ).addTable( "customers", EntityType.SOURCE, false );
        column = catalog.getLogicalRel( namespace ).addColumn( "name", table.id, 1, PolyType.VARCHAR, null, 40, null, null, null, true, false, null );
        long adapterId = catalog.createAdapter( "csv_source", "CSV", AdapterType.SOURCE, Map.of(), DeployMode.EMBEDDED );
        adapter = new RelAdapterCatalog( adapterId );
        catalog.addStoreSnapshot( adapter );
        var allocRel = catalog.getAllocRel( namespace );
        var placement = allocRel.addPlacement( table.id, namespace, adapterId );
        source = allocRel.addAllocation( adapterId, placement.id, 1, table.id );
        allocRel.addColumn( placement.id, table.id, column.id, adapterId, PlacementType.AUTOMATIC, 1 );
        var physicalColumn = new PhysicalColumn( "name_csv", table.id, source.id, adapterId, 0, column );
        adapter.addPhysical( source, new PhysicalTable( catalog.idBuilder.getNewPhysicalId(), source.id, table.id,
                "raw_customers", List.of( physicalColumn ), namespace, "csv", List.of(), adapterId ) );

        long documents = catalog.createNamespace( "documents", DataModel.DOCUMENT, true, false );
        collection = catalog.getLogicalDoc( documents ).addCollection( "people", EntityType.SOURCE, false );
        var allocDoc = catalog.getAllocDoc( documents );
        var partition = allocDoc.addPartition( collection, PartitionType.NONE, null );
        var documentPlacement = allocDoc.addPlacement( collection, adapterId );
        target = allocDoc.addAllocation( collection, documentPlacement.id, partition.id, adapterId );
        mapping = new SchemaMapping( catalog.idBuilder.getNewMappingId(), "people_from_customers", MappingKind.PHYSICAL_TO_LOGICAL,
                null, collection.id, DataModel.RELATIONAL, DataModel.DOCUMENT,
                List.of( new RelToDocumentCopyColumnMappingRule( column.id, List.of( "person", "name" ), null ) ), source.id, Map.of(), true );
        catalog.updateSnapshot();
    }


    @Test
    void acceptsRoutingOnlyTargetAndResolvesTheIndependentSource() {
        catalog.addSchemaMapping( mapping );
        assertEquals( List.of( source ), SchemaMappingManager.sourceAllocations( catalog, mapping ) );
        assertEquals( List.of( target ), catalog.getSnapshot().alloc().getFromLogical( collection.id ) );
        assertFalse( adapter.allocations.containsKey( target.id ) );
        assertFalse( adapter.allocToPhysicals.containsKey( target.id ) );
        assertEquals( Set.of( new SchemaMappingManager.PhysicalSource( adapter.adapterId, "csv", "raw_customers" ) ),
                SchemaMappingManager.physicalSources( catalog, mapping ) );
    }


    @Test
    void rejectsMissingSourcesAndTargetAllocationsAsSourcesWithoutPublishing() {
        var before = catalog.getSnapshot();
        assertThrows( MappingException.class, () -> catalog.addSchemaMapping( mapping.withSourceAllocation( -1 ) ) );
        assertSame( before, catalog.getSnapshot() );
        assertThrows( MappingException.class, () -> catalog.addSchemaMapping( mapping.withSourceAllocation( target.id ) ) );
        assertSame( before, catalog.getSnapshot() );
    }


    @Test
    void rejectsWritableTargetsAndSharedTargets() {
        catalog.getLogicalDoc( collection.namespaceId ).setCollectionModifiable( collection.id, true );
        assertThrows( MappingException.class, () -> catalog.addSchemaMapping( mapping ) );
        catalog.getLogicalDoc( collection.namespaceId ).setCollectionModifiable( collection.id, false );
        catalog.addSchemaMapping( mapping );
        var second = new SchemaMapping( catalog.idBuilder.getNewMappingId(), "another", mapping.kind(), null, collection.id,
                mapping.sourceModel(), mapping.targetModel(), mapping.rules(), source.id, Map.of(), true );
        assertThrows( MappingException.class, () -> catalog.addSchemaMapping( second ) );
        assertEquals( List.of( mapping ), catalog.getSnapshot().mappings().getMappingsForLogicalEntity( collection.id ) );
    }


    @Test
    void rejectsPhysicalRegistrationForTheRoutingOnlyTarget() {
        adapter.allocations.put( target.id, target );
        assertThrows( MappingException.class, () -> catalog.addSchemaMapping( mapping ) );
    }


    @Test
    void rejectsWritableSourceTables() {
        catalog.getLogicalRel( table.namespaceId ).setTableModifiable( table.id, true );
        assertThrows( MappingException.class, () -> catalog.addSchemaMapping( mapping ) );
    }


    @Test
    void bindingAndAnalysisUseRegisteredColumnsEvenWhenTheSourceMappingHidesThem() {
        var visible = catalog.getLogicalRel( table.namespaceId ).addColumn( "visible", table.id, 2,
                PolyType.INTEGER, null, null, null, null, null, false, false, null );
        catalog.getAllocRel( table.namespaceId ).addColumn( source.placementId, table.id, visible.id, source.adapterId, PlacementType.AUTOMATIC, 2 );
        var physical = adapter.fromAllocation( source.id );
        adapter.addPhysical( source, physical.toBuilder().columns( ImmutableList.of( physical.columns.get( 0 ),
                new PhysicalColumn( "visible_csv", table.id, source.id, source.adapterId, 1, visible ) ) ).build() );
        var sourceMapping = new SchemaMapping( catalog.idBuilder.getNewMappingId(), "hidden_source_fields", MappingKind.PHYSICAL_TO_LOGICAL,
                null, table.id, DataModel.RELATIONAL, DataModel.RELATIONAL, List.of( new RelCopyColumnMappingRule( visible.id, null, false ) ), source.id, Map.of(), true );
        catalog.addSchemaMapping( sourceMapping );
        assertEquals( List.of( visible.id ), catalog.getSnapshot().rel().getColumns( table.id ).stream().map( column -> column.id ).toList() );
        catalog.addSchemaMapping( mapping );
        assertEquals( Map.of( column.id, "source.customers.name" ), analyze().getUsedColumns() );
    }


    @Test
    void recordsBothEntitiesTheSourcePartitionAndRequiredColumns() {
        catalog.addSchemaMapping( mapping );
        var analyzer = analyze();
        assertEquals( Set.of( collection.id ), analyzer.scannedEntities.get( DataModel.DOCUMENT ) );
        assertEquals( Set.of( table.id ), analyzer.scannedEntities.get( DataModel.RELATIONAL ) );
        assertEquals( Map.of( table.id, Set.of( source.partitionId ) ), analyzer.mappedSourcePartitions );
        assertEquals( Map.of( column.id, "source.customers.name" ), analyzer.getUsedColumns() );
        assertEquals( Map.of( column.id, table.id ), analyzer.availableColumnsWithTable );
        // MQL references document fields, not positional relational input columns.
        analyzer.rexShuttle.getUsedIds().add( 50 );
        assertEquals( Set.of( column.id ), analyzer.getUsedColumns().keySet() );
    }


    @Test
    void constantOnlyMappingsStillDependOnSourceRowsAndChangeQueryIdentity() {
        catalog.addSchemaMapping( mapping );
        String before = analyze().getQueryName();
        var constantOnly = new SchemaMapping( mapping.id(), mapping.name(), mapping.kind(), null, collection.id,
                mapping.sourceModel(), mapping.targetModel(), List.of( new DocumentConstantMappingRule( List.of( "origin" ), PolyString.of( "CRM" ) ) ),
                source.id, Map.of(), true );
        catalog.updateSchemaMapping( constantOnly );
        var analyzer = analyze();
        assertNotEquals( before, analyzer.getQueryName() );
        assertEquals( Set.of( table.id ), analyzer.scannedEntities.get( DataModel.RELATIONAL ) );
        assertEquals( Map.of( table.id, Set.of( source.partitionId ) ), analyzer.mappedSourcePartitions );
        assertTrue( analyzer.getUsedColumns().isEmpty() );
    }


    private LogicalAlgAnalyzeShuttle analyze() {
        var planner = new HepPlanner( new HepProgramBuilder().build() );
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        var cluster = AlgCluster.create( planner, new RexBuilder( AlgDataTypeFactory.DEFAULT ), null, catalog.getSnapshot() );
        var analyzer = new LogicalAlgAnalyzeShuttle( null );
        LogicalDocumentScan.create( cluster, collection ).accept( analyzer );
        return analyzer;
    }

}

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

package org.polypheny.db.ddl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.google.common.collect.ImmutableList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.adapter.RelationalDataSource.ExportedColumn;
import org.polypheny.db.algebra.mapping.DocProjectionTestSupport;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.catalogs.RelAdapterCatalog;
import org.polypheny.db.catalog.entity.LogicalAdapter.AdapterType;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.logical.LogicalTableWrapper;
import org.polypheny.db.catalog.entity.allocation.AllocationTableWrapper;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.catalog.exceptions.MappingConflictException;
import org.polypheny.db.catalog.exceptions.MappingRevisionException;
import org.polypheny.db.catalog.impl.PolyCatalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.PlacementType;
import org.polypheny.db.catalog.mapping.RelToDocumentMappingState;
import org.polypheny.db.processing.QueryProcessor;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class RelToDocumentMappingTest {

    private PolyCatalog catalog;
    private RelAdapterCatalog physicalCatalog;
    private LogicalTable table;
    private LogicalColumn id;
    private LogicalColumn name;
    private AllocationTable allocation;
    private PhysicalTable physical;
    private long documents;
    private long alternative;
    private long adapterId;
    private SchemaMapping sourceMapping;
    private MappingSourceRefreshTest.RefreshSource adapter;
    private AdapterManager manager;
    private MockedStatic<AdapterManager> adapters;
    private Statement statement;
    private Transaction transaction;
    private DdlManagerImpl ddl;


    @BeforeEach
    void setUp() throws Exception {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        Catalog.mode = RunMode.TEST;
        Catalog.memoryCatalog = true;
        DocProjectionTestSupport.ensureCodegenLanguages();
        catalog = new PolyCatalog();
        Catalog.setAndGetInstance( catalog );
        catalog.init();
        long relational = catalog.createNamespace( "source", DataModel.RELATIONAL, false, false );
        documents = catalog.createNamespace( "documents", DataModel.DOCUMENT, false, false );
        alternative = catalog.createNamespace( "alternative", DataModel.DOCUMENT, true, false );
        table = catalog.getLogicalRel( relational ).addTable( "customers", EntityType.SOURCE, false );
        id = catalog.getLogicalRel( relational ).addColumn( "id", table.id, 1, PolyType.INTEGER, null, null, null, null, null, true, false, null );
        name = catalog.getLogicalRel( relational ).addColumn( "name", table.id, 2, PolyType.VARCHAR, null, 40, null, null, null, true, false, null );
        adapterId = catalog.createAdapter( "rel_source", "RefreshSource", AdapterType.SOURCE, Map.of(), DeployMode.EMBEDDED );
        physicalCatalog = new RelAdapterCatalog( adapterId );
        catalog.addStoreSnapshot( physicalCatalog );
        var allocations = catalog.getAllocRel( relational );
        var placement = allocations.addPlacement( table.id, relational, adapterId );
        allocation = allocations.addAllocation( adapterId, placement.id, 1, table.id );
        for ( var column : List.of( id, name ) ) {
            allocations.addColumn( placement.id, table.id, column.id, adapterId, PlacementType.AUTOMATIC, column.position );
        }
        physical = new PhysicalTable( catalog.idBuilder.getNewPhysicalId(), allocation.id, table.id, "customers",
                List.of( new PhysicalColumn( "id", table.id, allocation.id, adapterId, 0, id ),
                        new PhysicalColumn( "name", table.id, allocation.id, adapterId, 1, name ) ), relational, "public", List.of(), adapterId );
        physicalCatalog.addPhysical( allocation, physical );
        catalog.updateSnapshot();
        sourceMapping = SchemaMappingManager.createDefaultMapping( "rel_source", "customers", table, List.of( id.id, name.id ) );
        catalog.addSchemaMapping( sourceMapping );
        catalog.commit();
        adapter = mock( MappingSourceRefreshTest.RefreshSource.class,
                withSettings().useConstructor( adapterId, physicalCatalog ).defaultAnswer( CALLS_REAL_METHODS ) );
        doAnswer( invocation -> {
            AllocationTable restored = invocation.getArgument( 0 );
            List<PhysicalEntity> physicals = invocation.getArgument( 1 );
            physicalCatalog.addPhysical( restored, physicals.toArray( PhysicalEntity[]::new ) );
            return null;
        } ).when( adapter ).restoreTable( any(), anyList(), any() );
        doAnswer( invocation -> {
            LogicalTableWrapper logical = invocation.getArgument( 1 );
            AllocationTableWrapper restored = invocation.getArgument( 2 );
            return List.of( physicalCatalog.createTable( restored.physicalSchema, restored.physicalTableName, restored.physicalColumnNames,
                    logical.table, logical.columns.stream().collect( java.util.stream.Collectors.toMap( column -> column.id, column -> column ) ), logical.pkIds, restored ) );
        } ).when( adapter ).createTable( any(), any(), any( AllocationTableWrapper.class ) );
        manager = mock( AdapterManager.class );
        when( manager.getAdapter( adapterId ) ).thenReturn( Optional.of( adapter ) );
        when( manager.getSource( adapterId ) ).thenReturn( Optional.of( adapter ) );
        doAnswer( invocation -> { catalog.dropAdapter( adapterId ); return null; } ).when( manager ).removeAdapter( catalog, adapterId );
        adapters = mockStatic( AdapterManager.class );
        adapters.when( AdapterManager::getInstance ).thenReturn( manager );
        statement = mock( Statement.class );
        transaction = mock( Transaction.class );
        when( statement.getTransaction() ).thenReturn( transaction );
        when( transaction.createStatement() ).thenReturn( statement );
        when( statement.getQueryProcessor() ).thenReturn( mock( QueryProcessor.class ) );
        doAnswer( invocation -> { catalog.commit(); return null; } ).when( transaction ).commit();
        doAnswer( invocation -> { catalog.rollback(); return null; } ).when( transaction ).rollback( anyString() );
        ddl = new DdlManagerImpl( catalog );
    }


    @AfterEach
    void closeAdapters() {
        adapters.close();
    }


    @Test
    void draftsReproduciblyWithoutMutatingTheCatalog() {
        var before = catalog.getSnapshot();
        var first = draft();
        var second = draft();
        assertEquals( first.revision(), second.revision() );
        assertEquals( -1, first.mapping().id() );
        assertEquals( 2, first.mapping().rules().size() );
        assertSame( before, catalog.getSnapshot() );
        assertEquals( 1, catalog.getSchemaMappings().size() );
        assertEquals( List.of( id.id, name.id ), first.sourceColumns().stream().map( column -> column.id ).toList() );
    }


    @Test
    void draftsValidDistinctPathsForNonDocumentSourceColumnNames() {
        catalog.runCatalogUpdate( () -> {
            var columns = physical.columns.stream().map( column -> column.toBuilder()
                    .name( column.id == id.id ? "a.b" : "a_b" ).build() ).toList();
            physicalCatalog.addPhysical( allocation, physical.toBuilder().columns( ImmutableList.copyOf( columns ) ).build() );
            catalog.commit();
        } );
        var state = draft();
        assertEquals( List.of( new RelToDocumentCopyColumnMappingRule( id.id, List.of( "a_b" ), null ),
                new RelToDocumentCopyColumnMappingRule( name.id, List.of( "a_b_2" ), null ) ), state.mapping().rules() );
        assertEquals( state.mapping().rules(), ddl.createRelToDocumentMapping( state.update(), statement ).mapping().rules() );
    }


    @Test
    void createsRoutingOnlyTargetsAndKeepsTheOriginalSource() {
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        assertEquals( allocation.id, state.mapping().sourceAllocationId() );
        assertNotEquals( table.id, state.collection().id );
        assertFalse( state.collection().modifiable );
        assertTrue( state.removable() );
        assertEquals( 1, physicalCatalog.physicals.size() );
        assertEquals( List.of( allocation ), List.copyOf( physicalCatalog.allocations.values() ) );
        var routing = catalog.getSnapshot().alloc().getFromLogical( state.collection().id ).get( 0 );
        assertEquals( DataModel.DOCUMENT, routing.dataModel );
        assertEquals( adapterId, routing.adapterId );
        assertSame( physical, physicalCatalog.fromAllocation( allocation.id ) );
        verify( adapter, never() ).restoreCollection( any(), anyList(), any() );
        verify( statement.getQueryProcessor() ).resetCaches();
    }


    @Test
    void renamesMovesAndChangesRulesWithoutChangingSourceOrRoutingIdentity() {
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        var routing = catalog.getSnapshot().alloc().getFromLogical( state.collection().id ).get( 0 );
        var column = new RelToDocumentMappingUpdate.ColumnField( name.id, List.of( "person", "name" ) );
        var command = new RelToDocumentMappingUpdate( adapterId, state.mapping().id(), state.revision(), "People", "People",
                alternative, allocation.id, List.of( column ), List.of( new DocumentConstantMappingRule( List.of( "origin" ), PolyString.of( "CRM" ) ) ) );
        var moved = ddl.updateRelToDocumentMapping( command, statement );
        assertEquals( "People", moved.collection().name );
        assertEquals( alternative, moved.namespace().id );
        assertEquals( state.collection().id, moved.collection().id );
        assertEquals( allocation.id, moved.sourceAllocation().id );
        var after = catalog.getSnapshot().alloc().getFromLogical( moved.collection().id ).get( 0 );
        assertEquals( routing.id, after.id );
        assertEquals( routing.placementId, after.placementId );
        assertEquals( routing.partitionId, after.partitionId );
        assertEquals( alternative, after.namespaceId );
        assertTrue( catalog.getSnapshot().doc().getCollection( documents, state.collection().name ).isEmpty() );
        assertSame( physical, physicalCatalog.fromAllocation( allocation.id ) );
        assertThrows( MappingRevisionException.class, () -> ddl.updateRelToDocumentMapping( command, statement ) );
        verify( adapter, never() ).restoreCollection( any(), anyList(), any() );
    }


    @Test
    void supportsEmptyAndConstantOnlyMappingsAndOmitsExcludedColumns() {
        var draft = draft();
        var excluded = new RelToDocumentMappingUpdate.ColumnField( name.id, List.of(), true, null, null, null, null, false );
        var empty = new RelToDocumentMappingUpdate( adapterId, -1, draft.revision(), "Empty", "EMPTY", documents, allocation.id, List.of( excluded ), List.of() );
        var state = ddl.createRelToDocumentMapping( empty, statement );
        assertEquals( "empty", state.collection().name );
        assertTrue( state.mapping().rules().isEmpty() );
        var constant = new DocumentConstantMappingRule( List.of( "kind" ), PolyString.of( "customer" ) );
        var command = new RelToDocumentMappingUpdate( adapterId, state.mapping().id(), state.revision(), state.mapping().name(), state.collection().name,
                documents, allocation.id, List.of(), List.of( constant ) );
        assertEquals( List.of( constant ), ddl.updateRelToDocumentMapping( command, statement ).mapping().rules() );
    }


    @Test
    void rejectsInvalidCommandsAndSourceChangesWithoutMutatingAnything() {
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        var before = catalog.getSnapshot();
        var command = state.update();
        var changed = new RelToDocumentMappingUpdate( adapterId, command.mappingId(), command.expectedRevision(), command.mappingName(),
                command.logicalCollectionName(), documents, allocation.id + 1000, command.columns(), command.constants() );
        assertThrows( MappingException.class, () -> ddl.updateRelToDocumentMapping( changed, statement ) );
        var invalid = new RelToDocumentMappingUpdate( adapterId, command.mappingId(), command.expectedRevision(), "bad", "bad",
                documents, allocation.id, List.of( new RelToDocumentMappingUpdate.ColumnField( id.id, List.of( "same" ) ),
                new RelToDocumentMappingUpdate.ColumnField( name.id, List.of( "same", "nested" ) ) ), List.of() );
        assertThrows( MappingException.class, () -> ddl.updateRelToDocumentMapping( invalid, statement ) );
        assertSame( before, catalog.getSnapshot() );
    }


    @Test
    void rejectsDuplicateNamesAndNonDocumentNamespaces() {
        var first = ddl.createRelToDocumentMapping( draft().update(), statement );
        var draft = draft();
        var before = catalog.getSnapshot();
        var duplicateLabel = new RelToDocumentMappingUpdate( adapterId, -1, draft.revision(), first.mapping().name(), "another",
                documents, allocation.id, draft.update().columns(), List.of() );
        assertThrows( MappingException.class, () -> ddl.createRelToDocumentMapping( duplicateLabel, statement ) );
        var duplicateCollection = new RelToDocumentMappingUpdate( adapterId, -1, draft.revision(), draft.mapping().name(), first.collection().name,
                documents, allocation.id, draft.update().columns(), List.of() );
        assertThrows( MappingException.class, () -> ddl.createRelToDocumentMapping( duplicateCollection, statement ) );
        var relationalNamespace = new RelToDocumentMappingUpdate( adapterId, first.mapping().id(), first.revision(), first.mapping().name(), first.collection().name,
                table.namespaceId, allocation.id, first.update().columns(), List.of() );
        assertThrows( MappingException.class, () -> ddl.updateRelToDocumentMapping( relationalNamespace, statement ) );
        assertSame( before, catalog.getSnapshot() );
    }


    @Test
    void rollsBackCreationAndMovesWhenCommitFails() throws Exception {
        var draft = draft();
        var before = catalog.getSnapshot();
        doThrow( new RuntimeException( "failed commit" ) ).when( transaction ).commit();
        assertThrows( MappingException.class, () -> ddl.createRelToDocumentMapping( draft.update(), statement ) );
        assertSame( before, catalog.getSnapshot() );
        assertTrue( catalog.getSnapshot().doc().getCollections( documents, null ).isEmpty() );
        assertSame( physical, physicalCatalog.fromAllocation( allocation.id ) );
        doAnswer( invocation -> { catalog.commit(); return null; } ).when( transaction ).commit();
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        before = catalog.getSnapshot();
        var command = new RelToDocumentMappingUpdate( adapterId, state.mapping().id(), state.revision(), "Moved", "Moved", alternative,
                allocation.id, state.update().columns(), List.of() );
        doThrow( new RuntimeException( "failed commit" ) ).when( transaction ).commit();
        assertThrows( MappingException.class, () -> ddl.updateRelToDocumentMapping( command, statement ) );
        assertSame( before, catalog.getSnapshot() );
        assertEquals( documents, RelToDocumentMappingState.load( catalog, state.mapping().id() ).namespace().id );
        assertSame( physical, physicalCatalog.fromAllocation( allocation.id ) );
    }


    @Test
    void removesOnlyTheDerivedTargetThroughMappingAndCollectionRemoval() {
        var first = ddl.createRelToDocumentMapping( draft().update(), statement );
        ddl.removeMapping( first.mapping().id(), first.revision(), statement );
        assertTrue( catalog.getSnapshot().doc().getCollection( first.collection().id ).isEmpty() );
        assertTrue( catalog.getSnapshot().alloc().getFromLogical( first.collection().id ).isEmpty() );
        var second = ddl.createRelToDocumentMapping( draft().update(), statement );
        ddl.dropCollection( second.collection(), statement );
        catalog.commit();
        assertTrue( catalog.getSnapshot().doc().getCollection( second.collection().id ).isEmpty() );
        assertEquals( List.of( sourceMapping ), catalog.getSnapshot().mappings().getMappings() );
        assertSame( physical, physicalCatalog.fromAllocation( allocation.id ) );
        verify( adapter, never() ).dropCollection( any(), any() );
        verify( adapter, never() ).restoreCollection( any(), anyList(), any() );
    }


    @Test
    void blocksSourceTableAllocationColumnNamespaceAndOwningMappingRemoval() {
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        var before = catalog.getSnapshot();
        assertThrows( MappingConflictException.class, () -> ddl.dropTable( table, statement ) );
        assertThrows( MappingConflictException.class, () -> catalog.removeSchemaMappingsForAllocation( allocation.id ) );
        assertThrows( MappingConflictException.class, () -> catalog.getAllocRel( table.namespaceId ).deleteAllocation( allocation.id ) );
        assertThrows( MappingConflictException.class, () -> catalog.getAllocRel( table.namespaceId ).deleteColumn( allocation.placementId, name.id ) );
        assertThrows( MappingConflictException.class, () -> catalog.getLogicalRel( table.namespaceId ).deleteColumn( name.id ) );
        assertThrows( MappingConflictException.class, () -> catalog.dropNamespace( table.namespaceId ) );
        assertThrows( MappingConflictException.class, () -> catalog.dropAdapter( adapterId ) );
        assertThrows( MappingConflictException.class, () -> catalog.removeSchemaMapping( sourceMapping.id() ) );
        assertSame( before, catalog.getSnapshot() );
        assertEquals( List.of( state.mapping() ), SchemaMappingManager.sourceAllocationDependents( before, allocation.id ) );
    }


    @Test
    void adapterRemovalDropsDerivedTargetsBeforeTheirBorrowedSource() {
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        ddl.dropAdapter( "rel_source", statement );
        assertTrue( catalog.getSnapshot().doc().getCollection( state.collection().id ).isEmpty() );
        assertTrue( catalog.getSnapshot().rel().getTable( table.id ).isEmpty() );
        assertTrue( catalog.getSnapshot().getAdapter( adapterId ).isEmpty() );
        assertTrue( catalog.getSnapshot().mappings().getMappings().isEmpty() );
        verify( adapter, never() ).dropCollection( any(), any() );
    }


    @Test
    void failedAdapterRemovalRestoresTargetsAndTheirSource() {
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        var before = catalog.getSnapshot();
        doThrow( new RuntimeException( "cannot remove adapter" ) ).when( manager ).removeAdapter( catalog, adapterId );
        assertThrows( MappingException.class, () -> ddl.dropAdapter( "rel_source", statement ) );
        assertSame( before, catalog.getSnapshot() );
        assertEquals( state.mapping(), RelToDocumentMappingState.load( catalog, state.mapping().id() ).mapping() );
        assertSame( physical, physicalCatalog.fromAllocation( allocation.id ) );
    }


    @Test
    void blocksAdapterRemovalBeforeMutationWhenATargetHasDependents() {
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        var dependent = catalog.getLogicalDoc( documents ).addCollection( "materialized", EntityType.ENTITY, true );
        catalog.getLogicalDoc( documents ).setSynchronizedSourceEntity( dependent.id, state.collection().id );
        catalog.commit();
        var before = catalog.getSnapshot();
        assertThrows( MappingConflictException.class, () -> ddl.dropAdapter( "rel_source", statement ) );
        assertThrows( MappingConflictException.class, () -> ddl.removeMapping( state.mapping().id(), state.revision(), statement ) );
        assertSame( before, catalog.getSnapshot() );
        verify( manager, never() ).removeAdapter( any(), anyLong() );
    }


    @Test
    void refreshesBorrowedSourceAndKeepsExplicitPathsAndColumnIds() {
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        export( List.of( exported( "name", PolyType.VARCHAR, 40, 1 ), exported( "id", PolyType.INTEGER, null, 2 ),
                exported( "age", PolyType.INTEGER, null, 3 ) ) );
        assertFalse( ddl.refreshSourceCollectionIfNeeded( state.collection().id, statement ).isEmpty() );
        catalog.commit();
        var refreshed = RelToDocumentMappingState.load( catalog, state.mapping().id() );
        assertEquals( state.mapping(), refreshed.mapping() );
        assertEquals( List.of( "name", "id", "age" ), refreshed.sourceColumns().stream().map( column -> column.name ).toList() );
        assertEquals( name.id, refreshed.sourceColumns().get( 0 ).id );
        assertEquals( id.id, refreshed.sourceColumns().get( 1 ).id );
        assertEquals( 2, refreshed.mapping().rules().size() );
        assertNotEquals( state.revision(), refreshed.revision() );
        verify( adapter, never() ).asDocumentDataSource();
        verify( adapter, never() ).restoreCollection( any(), anyList(), any() );
    }


    @Test
    void rejectsReferencedColumnRemovalAndUnsupportedTypesBeforePublishingRefresh() {
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        var before = catalog.getSnapshot();
        export( List.of( exported( "id", PolyType.INTEGER, null, 1 ) ) );
        assertThrows( MappingException.class, () -> ddl.refreshSourceSchemaIfNeeded( table.id, statement ) );
        assertSame( before, catalog.getSnapshot() );
        assertSame( physical, physicalCatalog.fromAllocation( allocation.id ) );
        export( List.of( exported( "id", PolyType.INTEGER, null, 1 ), exported( "name", PolyType.BINARY, 40, 2 ) ) );
        assertThrows( MappingException.class, () -> ddl.refreshSourceCollectionIfNeeded( state.collection().id, statement ) );
        assertSame( before, catalog.getSnapshot() );
        assertSame( physical, physicalCatalog.fromAllocation( allocation.id ) );
    }


    @Test
    void doesNotRebindAMissingColumnByPositionOrRemoveTargetsWhenSourceDisappears() {
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        var before = catalog.getSnapshot();
        export( List.of( exported( "id", PolyType.INTEGER, null, 1 ), exported( "different", PolyType.VARCHAR, 40, 2 ) ) );
        assertThrows( MappingException.class, () -> ddl.refreshSourceSchemaIfNeeded( table.id, statement ) );
        assertSame( before, catalog.getSnapshot() );
        when( adapter.getExportedColumns() ).thenReturn( Map.of() );
        assertThrows( MappingException.class, () -> ddl.refreshSourceCollectionIfNeeded( state.collection().id, statement ) );
        assertSame( before, catalog.getSnapshot() );
        assertTrue( catalog.getSnapshot().doc().getCollection( state.collection().id ).isPresent() );
    }


    @Test
    void sourceRenamePreservingIdentityKeepsTargetPathsAndInvalidatesRevision() {
        var state = ddl.createRelToDocumentMapping( draft().update(), statement );
        catalog.runCatalogUpdate( () -> {
            catalog.getLogicalRel( table.namespaceId ).renameColumn( name.id, "customer_name" );
            physicalCatalog.renameLogicalColumn( name.id, "customer_name" );
            catalog.commit();
        } );
        var refreshed = RelToDocumentMappingState.load( catalog, state.mapping().id() );
        assertEquals( state.mapping().rules(), draft().mapping().rules() );
        assertEquals( state.mapping(), refreshed.mapping() );
        assertEquals( List.of( "name" ), ((RelToDocumentCopyColumnMappingRule) refreshed.mapping().rules().get( 1 )).targetPath() );
        assertThrows( MappingRevisionException.class, () -> refreshed.validateRevision( state.revision() ) );
        export( List.of( exported( "id", PolyType.INTEGER, null, 1 ), exported( "name", PolyType.VARCHAR, 40, 2 ) ) );
        assertTrue( ddl.refreshSourceCollectionIfNeeded( state.collection().id, statement ).isEmpty() );
        assertEquals( state.mapping(), RelToDocumentMappingState.load( catalog, state.mapping().id() ).mapping() );
    }


    private void export( List<ExportedColumn> columns ) {
        when( adapter.supportsDynamicTableDiscovery() ).thenReturn( true );
        when( adapter.getExportedColumns() ).thenReturn( Map.of( "customers", columns ) );
    }


    private static ExportedColumn exported( String name, PolyType type, Integer length, int position ) {
        return new ExportedColumn( name, type, null, length, null, null, null, true, false, "public", "customers", name, position, false );
    }


    private RelToDocumentMappingState draft() {
        return RelToDocumentMappingState.draft( catalog, adapterId, allocation.id, documents );
    }
}

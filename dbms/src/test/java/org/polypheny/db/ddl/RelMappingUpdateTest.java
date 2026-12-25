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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.polypheny.db.adapter.Adapter;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.adapter.DataSource;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.adapter.RelationalDataSource.ExportedColumn;
import org.polypheny.db.adapter.RelationalDataSource;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.catalogs.RelAdapterCatalog;
import org.polypheny.db.catalog.entity.LogicalAdapter.AdapterType;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.logical.LogicalView;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelConstantColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.exceptions.MappingConflictException;
import org.polypheny.db.catalog.exceptions.MappingDuplicateException;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.catalog.exceptions.MappingOperationException;
import org.polypheny.db.catalog.exceptions.MappingRevisionException;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.catalog.impl.PolyCatalog;
import org.polypheny.db.catalog.logistic.ConstraintType;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.ForeignKeyOption;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.catalog.logistic.PlacementType;
import org.polypheny.db.catalog.mapping.RelMappingState;
import org.polypheny.db.catalog.snapshot.LogicalRelSnapshot;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.processing.QueryProcessor;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.PolySerializable;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.webui.models.mapping.MappingModel;


class RelMappingUpdateTest {

    private PolyCatalog catalog;
    private RelAdapterCatalog physicalCatalog;
    private LogicalTable table;
    private List<LogicalColumn> columns;
    private long adapterId;
    private long allocationId;
    private RelMappingState original;
    private Adapter<?> adapter;
    private Statement statement;
    private Transaction transaction;
    private MockedStatic<AdapterManager> adapterManager;


    @BeforeEach
    void setUp() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        Catalog.mode = RunMode.TEST;
        Catalog.memoryCatalog = true;
        catalog = new PolyCatalog();
        Catalog.setAndGetInstance( catalog );
        catalog.init();
        long namespaceId = catalog.createNamespace( "mapping_command_test", DataModel.RELATIONAL, false, false );
        var relational = catalog.getLogicalRel( namespaceId );
        table = relational.addTable( "source_file", EntityType.SOURCE, false );
        columns = List.of(
                relational.addColumn( "id", table.id, 1, PolyType.BIGINT, null, null, null, null, null, false, false, null ),
                relational.addColumn( "name", table.id, 2, PolyType.VARCHAR, null, 40, null, null, null, true, true, null ) );
        adapterId = catalog.createAdapter( "csv_source", "CSV", AdapterType.SOURCE, Map.of(), DeployMode.EMBEDDED );
        physicalCatalog = new RelAdapterCatalog( adapterId );
        catalog.addStoreSnapshot( physicalCatalog );
        var allocations = catalog.getAllocRel( namespaceId );
        var placement = allocations.addPlacement( table.id, namespaceId, adapterId );
        var allocation = allocations.addAllocation( adapterId, placement.id, 1, table.id );
        allocationId = allocation.id;
        columns.forEach( column -> allocations.addColumn( placement.id, table.id, column.id, adapterId, PlacementType.AUTOMATIC, column.position ) );
        var physicalColumns = columns.stream().map( c -> new PhysicalColumn( c.name, table.id, allocationId, adapterId, c.position - 1, c ) ).toList();
        physicalCatalog.addPhysical( allocation, new PhysicalTable( catalog.idBuilder.getNewPhysicalId(), allocationId, table.id,
                "source_file", physicalColumns, namespaceId, "files", List.of(), adapterId ) );
        catalog.updateSnapshot();
        var mapping = new SchemaMapping( catalog.idBuilder.getNewMappingId(), "Source import", MappingKind.PHYSICAL_TO_LOGICAL, null, table.id,
                DataModel.RELATIONAL, DataModel.RELATIONAL, columns.stream().<MappingRule>map( c -> new RelCopyColumnMappingRule( c.id, null, false ) ).toList(), null, Map.of(), true );
        catalog.addSchemaMapping( mapping );
        catalog.commit();
        original = RelMappingState.load( catalog, adapterId, mapping.id() );

        adapter = mock( Adapter.class );
        doAnswer( invocation -> {
            AllocationTable restoredAllocation = invocation.getArgument( 0 );
            List<PhysicalEntity> physicals = invocation.getArgument( 1 );
            physicalCatalog.addPhysical( restoredAllocation, physicals.toArray( PhysicalEntity[]::new ) );
            return null;
        } ).when( adapter ).restoreTable( any(), anyList(), any() );
        var manager = mock( AdapterManager.class );
        when( manager.getAdapter( adapterId ) ).thenReturn( Optional.of( adapter ) );
        adapterManager = mockStatic( AdapterManager.class );
        adapterManager.when( AdapterManager::getInstance ).thenReturn( manager );
        doAnswer( invocation -> {
            physicalCatalog.renameLogicalColumn( invocation.getArgument( 0 ), invocation.getArgument( 1 ) );
            return null;
        } ).when( adapter ).renameLogicalColumn( anyLong(), anyString() );

        statement = mock( Statement.class );
        transaction = mock( Transaction.class );
        when( statement.getTransaction() ).thenReturn( transaction );
        when( statement.getQueryProcessor() ).thenReturn( mock( QueryProcessor.class ) );
        doAnswer( invocation -> {
            catalog.commit();
            return null;
        } ).when( transaction ).commit();
        doAnswer( invocation -> {
            catalog.rollback();
            return null;
        } ).when( transaction ).rollback( anyString() );
    }


    @AfterEach
    void tearDown() {
        if ( adapterManager != null ) {
            adapterManager.close();
        }
    }


    @Test
    void createsAndEditsConstantsWithoutChangingPhysicalMetadata() throws Exception {
        var ddl = new DdlManagerImpl( catalog );
        var physical = physicalCatalog.fromAllocation( allocationId );
        var constants = List.of(
                new RelMappingUpdate.ConstantColumn( null, "origin", PolyString.of( "CRM" ) ),
                new RelMappingUpdate.ConstantColumn( null, "amount", PolyBigDecimal.of( "42.50" ) ),
                new RelMappingUpdate.ConstantColumn( null, "active", PolyBoolean.of( false ) ),
                new RelMappingUpdate.ConstantColumn( null, "unknown", PolyNull.NULL ) );
        var saved = ddl.updateRelMapping( withConstants( original, constants ), statement );
        assertEquals( constants.stream().map( RelMappingUpdate.ConstantColumn::value ).toList(), saved.constants().stream().map( RelMappingUpdate.ConstantColumn::value ).toList() );
        assertEquals( 2, MappingModel.RelDetail.from( saved, catalog ).columns().size() );
        assertEquals( 4, MappingModel.RelDetail.from( saved, catalog ).constants().size() );
        assertEquals( physical, physicalCatalog.fromAllocation( allocationId ) );
        assertTrue( SchemaMappingManager.usesColumnTransformations( catalog.getSnapshot(), saved.mapping() ) );
        var labelOnly = new RelMappingUpdate( adapterId, saved.mapping().id(), saved.revision(), "Constant import", saved.table().name,
                saved.sourceColumns().stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList() );
        saved = ddl.updateRelMapping( labelOnly, statement );
        assertEquals( 4, saved.constants().size() );
        var origin = saved.constants().get( 0 );
        var updated = ddl.updateRelMapping( withConstants( saved, List.of( new RelMappingUpdate.ConstantColumn( origin.logicalColumnId(), "origin", PolyInteger.of( 7 ) ) ) ), statement );
        assertEquals( origin.logicalColumnId(), updated.constants().get( 0 ).logicalColumnId() );
        assertEquals( PolyType.INTEGER, catalog.getSnapshot().rel().getColumn( origin.logicalColumnId() ).orElseThrow().type );
        assertEquals( 3, catalog.getSnapshot().rel().getColumns( table.id ).size() );
        assertEquals( physical, physicalCatalog.fromAllocation( allocationId ) );
        var restored = PolySerializable.deserialize( catalog.serialize(), PolyCatalog.class );
        assertEquals( updated.mapping(), restored.getSchemaMappings().get( updated.mapping().id() ) );
        var removed = ddl.updateRelMapping( withConstants( updated, List.of() ), statement );
        assertTrue( removed.constants().isEmpty() );
        assertTrue( catalog.getSnapshot().rel().getColumn( origin.logicalColumnId() ).isEmpty() );
    }


    @Test
    void createsConstantsOnlyTargetsAndProjectsTypedLiterals() throws Exception {
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        var selected = draft.sourceColumns().stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, false ) ).toList();
        var constants = List.of( new RelMappingUpdate.ConstantColumn( null, "origin", PolyString.of( "CRM" ) ) );
        var created = new DdlManagerImpl( catalog ).createRelMapping( table.id, new RelMappingUpdate( adapterId, -1, draft.revision(), "Constants only", "constants_only",
                selected, draft.namespace().id, null, draft.mapping().sourceAllocationId(), constants ), statement );
        assertEquals( List.of( "origin" ), catalog.getSnapshot().rel().getColumns( created.table().id ).stream().map( column -> column.name ).toList() );
        assertEquals( 2, created.physicalTables().get( 0 ).columns.size() );
        var allocation = catalog.getSnapshot().alloc().getFromLogical( created.table().id ).get( 0 );
        var planner = new org.polypheny.db.plan.volcano.VolcanoPlanner();
        planner.addAlgTraitDef( org.polypheny.db.plan.ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( org.polypheny.db.schema.trait.ModelTraitDef.INSTANCE );
        var cluster = org.polypheny.db.plan.AlgCluster.create( planner, new org.polypheny.db.rex.RexBuilder( org.polypheny.db.algebra.type.AlgDataTypeFactory.DEFAULT ), null, catalog.getSnapshot() );
        var input = org.polypheny.db.algebra.logical.relational.LogicalRelScan.create( cluster, created.physicalTables().get( 0 ) );
        var transform = org.polypheny.db.algebra.logical.relational.LogicalRelMappingTransform.create( input, created.mapping(),
                org.polypheny.db.catalog.mapping.binding.RelMappingBinding.create( created.mapping(), allocation, physicalCatalog ), allocation.getTupleType() );
        var project = org.junit.jupiter.api.Assertions.assertInstanceOf( org.polypheny.db.algebra.logical.relational.LogicalRelProject.class,
                org.polypheny.db.algebra.rules.MappingTransformRule.REL_INSTANCE.apply( transform ) );
        assertSame( input, project.getInput() );
        assertEquals( "CRM", org.junit.jupiter.api.Assertions.assertInstanceOf( org.polypheny.db.rex.RexLiteral.class, project.getProjects().get( 0 ) ).getValue().asString().value );
    }


    @Test
    void rejectsInvalidConstantValuesNamesAndForeignIdsBeforeMutation() throws Exception {
        var ddl = new DdlManagerImpl( catalog );
        for ( var constant : List.of( new RelMappingUpdate.ConstantColumn( null, "origin", PolyDocument.ofDocument( Map.of() ) ),
                new RelMappingUpdate.ConstantColumn( null, "origin", null ),
                new RelMappingUpdate.ConstantColumn( null, "id", PolyInteger.of( 1 ) ),
                new RelMappingUpdate.ConstantColumn( columns.get( 0 ).id, "origin", PolyInteger.of( 1 ) ) ) ) {
            assertThrows( MappingValidationException.class, () -> ddl.updateRelMapping( withConstants( original, List.of( constant ) ), statement ) );
        }
        assertEquals( original.mapping(), RelMappingState.load( catalog, original.mapping().id() ).mapping() );
        verify( transaction, never() ).commit();
    }


    @Test
    void rollsBackConstantColumnsWhenCommitFails() throws Exception {
        var physical = physicalCatalog.fromAllocation( allocationId );
        doThrow( new IllegalStateException( "Injected failure" ) ).when( transaction ).commit();
        var constant = new RelMappingUpdate.ConstantColumn( null, "origin", PolyBoolean.of( true ) );
        assertThrows( MappingOperationException.class, () -> new DdlManagerImpl( catalog ).updateRelMapping( withConstants( original, List.of( constant ) ), statement ) );
        assertRestored( physical );
    }


    @Test
    void savesAndClearsTheErrorOptionForCopyAndConvert() throws Exception {
        var ddl = new DdlManagerImpl( catalog );
        var state = original;
        for ( String ruleType : List.of( "REL_COPY_COLUMN", "REL_CONVERT_COLUMN" ) ) {
            for ( boolean errorAsDefault : List.of( true, false ) ) {
                var requested = List.of( new RelMappingUpdate.ColumnUpdate( columns.get( 0 ).id, "id", true ),
                        new RelMappingUpdate.ColumnUpdate( columns.get( 1 ).id, "name", true, null, false, null, null, ruleType, null, errorAsDefault ) );
                state = ddl.updateRelMapping( new RelMappingUpdate( adapterId, state.mapping().id(), state.revision(), state.mapping().name(), state.table().name, requested ), statement );
                var rule = state.mapping().rules().stream().filter( candidate -> candidate instanceof org.polypheny.db.catalog.entity.mapping.rules.RelColumnMappingRule column
                        && column.targetLogicalColumnId() == columns.get( 1 ).id ).findFirst().orElseThrow();
                assertEquals( errorAsDefault, rule instanceof RelCopyColumnMappingRule copy ? copy.errorAsDefault() : ((RelConvertColumnMappingRule) rule).errorAsDefault() );
            }
        }
    }


    @Test
    void savesChangesAndRemovesConversionDefaultsWithoutChangingTheTargetSchema() throws Exception {
        var ddl = new DdlManagerImpl( catalog );
        var state = original;
        for ( var value : java.util.Arrays.asList( PolyInteger.of( 0 ), PolyInteger.of( 7 ), null ) ) {
            var command = new RelMappingUpdate( adapterId, state.mapping().id(), state.revision(), state.mapping().name(), state.table().name,
                    List.of( new RelMappingUpdate.ColumnUpdate( columns.get( 0 ).id, "id", true ),
                            new RelMappingUpdate.ColumnUpdate( columns.get( 1 ).id, "name", true, PolyType.INTEGER, false, null, null, "REL_CONVERT_COLUMN", value, false ) ) );
            state = ddl.updateRelMapping( command, statement );
            var rule = (RelConvertColumnMappingRule) state.mapping().rules().stream().filter( RelConvertColumnMappingRule.class::isInstance ).findFirst().orElseThrow();
            assertEquals( value, rule.defaultValue() );
            assertEquals( PolyType.INTEGER, state.columns().get( 1 ).type );
            assertFalse( state.columns().get( 1 ).nullable );
            assertEquals( value, ((RelConvertColumnMappingRule) RelMappingState.load( catalog, adapterId, state.mapping().id() ).mapping().rules().stream()
                    .filter( RelConvertColumnMappingRule.class::isInstance ).findFirst().orElseThrow()).defaultValue() );
        }
    }


    @Test
    void savesCopyDefaultsForNullableSourcesWithNonNullableTargets() throws Exception {
        var command = new RelMappingUpdate( adapterId, original.mapping().id(), original.revision(), original.mapping().name(), original.table().name,
                List.of( new RelMappingUpdate.ColumnUpdate( columns.get( 0 ).id, "id", true ),
                        new RelMappingUpdate.ColumnUpdate( columns.get( 1 ).id, "name", true, null, false, null, null, "REL_COPY_COLUMN", PolyString.of( "unknown" ), false ) ) );
        var saved = new DdlManagerImpl( catalog ).updateRelMapping( command, statement );
        var rule = saved.mapping().rules().stream().filter( candidate -> candidate instanceof RelCopyColumnMappingRule copy && copy.targetLogicalColumnId() == columns.get( 1 ).id )
                .map( RelCopyColumnMappingRule.class::cast ).findFirst().orElseThrow();
        assertEquals( PolyString.of( "unknown" ), rule.defaultValue() );
        assertFalse( saved.columns().get( 1 ).nullable );
    }


    @Test
    void preservesConstantsAcrossNamespaceMovesAndBlocksChangesWithViews() throws Exception {
        var ddl = new DdlManagerImpl( catalog );
        var saved = ddl.updateRelMapping( withConstants( original, List.of(
                new RelMappingUpdate.ConstantColumn( null, "origin", PolyString.of( "CRM" ) ) ) ), statement );
        long namespaceId = catalog.createNamespace( "constant_target", DataModel.RELATIONAL, true, false );
        catalog.commit();
        var update = withConstants( saved, saved.constants() );
        var moved = ddl.updateRelMapping( new RelMappingUpdate( adapterId, saved.mapping().id(), saved.revision(), saved.mapping().name(), saved.table().name,
                update.columns(), namespaceId, null, saved.mapping().sourceAllocationId(), saved.constants() ), statement );
        assertEquals( saved.constants(), moved.constants() );
        assertEquals( namespaceId, catalog.getSnapshot().rel().getColumn( moved.constants().get( 0 ).logicalColumnId() ).orElseThrow().namespaceId );
        Snapshot snapshot = mock( Snapshot.class );
        when( snapshot.mappings() ).thenReturn( catalog.getSnapshot().mappings() );
        when( snapshot.getNamespace( namespaceId ) ).thenReturn( Optional.of( moved.namespace() ) );
        LogicalRelSnapshot relational = mock( LogicalRelSnapshot.class );
        when( snapshot.rel() ).thenReturn( relational );
        when( relational.getTables( namespaceId, null ) ).thenReturn( List.of( moved.table() ) );
        var view = LogicalView.builder().id( 99 ).name( "constant_view" ).namespaceId( namespaceId ).entityType( EntityType.VIEW ).build();
        when( relational.getConnectedViews( moved.table().id ) ).thenReturn( List.of( view ) );
        assertThrows( MappingConflictException.class, () -> moved.validate( withConstants( moved, List.of() ), snapshot ) );
    }


    private RelMappingUpdate withConstants( RelMappingState state, List<RelMappingUpdate.ConstantColumn> constants ) {
        return new RelMappingUpdate( adapterId, state.mapping().id(), state.revision(), state.mapping().name(), state.table().name,
                state.sourceColumns().stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, state.isIncluded( column.id ) ) ).toList(),
                state.namespace().id, null, state.mapping().sourceAllocationId(), constants );
    }


    @Test
    void schemaColumnRenamePreservesMappingRulesAndPhysicalSourceBindings() {
        var physical = physicalCatalog.fromAllocation( allocationId );
        var column = columns.get( 1 );
        new DdlManagerImpl( catalog ).renameColumn( table, column.name, "display_name", statement );
        catalog.commit();
        var renamed = RelMappingState.load( catalog, adapterId, original.mapping().id() );
        assertEquals( original.mapping(), renamed.mapping() );
        assertEquals( table.id, renamed.table().id );
        assertEquals( column.id, catalog.getSnapshot().rel().getColumn( table.id, "display_name" ).orElseThrow().id );
        assertTrue( catalog.getSnapshot().rel().getColumn( table.id, column.name ).isEmpty() );
        assertEquals( physical.id, renamed.physicalTables().get( 0 ).id );
        assertEquals( physical.name, renamed.physicalTables().get( 0 ).name );
        assertEquals( column.name, physicalCatalog.getColumn( column.id, allocationId ).name );
        assertEquals( "display_name", physicalCatalog.getColumn( column.id, allocationId ).logicalName );
        assertNotEquals( original.revision(), renamed.revision() );
    }


    @Test
    void rejectsDroppingTheLastSourceMappingBeforeChangingOrCommittingAnything() {
        var before = catalog.getSnapshot();
        PhysicalTable physical = physicalCatalog.fromAllocation( allocationId );
        assertFalse( original.removable() );
        var error = assertThrows( MappingConflictException.class,
                () -> new DdlManagerImpl( catalog ).removeMapping( original.mapping().id(), original.revision(), statement ) );
        assertEquals( "CONFLICT", error.getCode() );
        assertEquals( "Cannot remove mapping '" + original.mapping().name() + "': " + SchemaMappingManager.LAST_SOURCE_MAPPING_REASON, error.getMessage() );
        assertSame( before, catalog.getSnapshot() );
        assertEquals( original.mapping(), catalog.getSchemaMappings().get( original.mapping().id() ) );
        assertSame( physical, physicalCatalog.fromAllocation( allocationId ) );
        verify( transaction, never() ).commit();
    }


    @Test
    void rejectsDroppingNamespaceWithSourceTableBeforeChangingCatalog() {
        var namespace = original.namespace();
        catalog.getLogicalRel( namespace.id ).addTable( "managed_table", EntityType.ENTITY, true );
        catalog.commit();
        String before = catalog.serialize();

        var error = assertThrows( GenericRuntimeException.class,
                () -> new DdlManagerImpl( catalog ).dropNamespace( namespace.name, false, statement ) );

        assertTrue( error.getMessage().startsWith( "Cannot drop namespace '" + namespace.name + "' because it would drop source-backed table '" + table.name + "'." ) );
        assertEquals( before, catalog.serialize() );
        verify( transaction, never() ).attachCommitAction( any() );
    }


    @Test
    void rejectsStaleRemovalAndAllowsDraftForAnAlreadyMappedSource() {
        var ddl = new DdlManagerImpl( catalog );
        assertThrows( MappingRevisionException.class, () -> ddl.removeMapping( original.mapping().id(), "stale", statement ) );
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        assertEquals( -1, draft.mapping().id() );
        assertNotEquals( table.name, draft.table().name );
        assertEquals( original.mapping(), catalog.getSnapshot().mappings().getMapping( original.mapping().id() ).orElseThrow() );
    }


    @Test
    void failedCreationRestoresTheOriginalSourceWithoutLeavingAnotherTarget() throws Exception {
        var ddl = new DdlManagerImpl( catalog );
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        doThrow( new RuntimeException( "Injected commit failure" ) ).when( transaction ).commit();
        var command = new RelMappingUpdate( adapterId, -1, draft.revision(), "Failed", "renamed_source",
                List.of( new RelMappingUpdate.ColumnUpdate( columns.get( 0 ).id, "customer_id", true ),
                        new RelMappingUpdate.ColumnUpdate( columns.get( 1 ).id, "name", true ) ) );
        assertThrows( RuntimeException.class, () -> ddl.createRelMapping( table.id, command, statement ) );
        assertEquals( original.mapping(), catalog.getSnapshot().mappings().getMappingsForLogicalEntity( table.id ).get( 0 ) );
        assertTrue( catalog.getSnapshot().rel().getTable( table.namespaceId, "renamed_source" ).isEmpty() );
        assertEquals( 1, physicalCatalog.physicals.size() );
        assertEquals( "source_file", catalog.getSnapshot().rel().getTable( table.id ).orElseThrow().name );
        assertEquals( "id", physicalCatalog.fromAllocation( allocationId ).columns.get( 0 ).logicalName );
    }


    @Test
    void savesCanonicalNamesInOneCommitWhileKeepingAllIdentitiesAndPhysicalNames() {
        PhysicalTable physical = physicalCatalog.fromAllocation( allocationId );
        var saved = new DdlManagerImpl( catalog ).updateRelMapping( request(), statement );

        verify( statement.getQueryProcessor() ).lock( statement );
        verify( transaction ).commit();
        assertEquals( table.id, saved.table().id );
        assertEquals( "customers", saved.table().name );
        assertEquals( "Customer import", saved.mapping().name() );
        assertEquals( original.mapping().kind(), saved.mapping().kind() );
        assertEquals( original.mapping().sourceEntityId(), saved.mapping().sourceEntityId() );
        assertEquals( original.mapping().targetEntityId(), saved.mapping().targetEntityId() );
        assertEquals( original.mapping().sourceModel(), saved.mapping().sourceModel() );
        assertEquals( original.mapping().targetModel(), saved.mapping().targetModel() );
        assertEquals( original.mapping().rules(), saved.mapping().rules() );
        assertEquals( List.of( "customer_id", "full_name" ), saved.columns().stream().map( c -> c.name ).toList() );
        assertNotEquals( original.revision(), saved.revision() );
        assertEquals( physical.id, physicalCatalog.fromAllocation( allocationId ).id );
        assertEquals( "source_file", physicalCatalog.fromAllocation( allocationId ).name );
        assertEquals( List.of( "id", "name" ), physicalCatalog.fromAllocation( allocationId ).columns.stream().map( c -> c.name ).toList() );
        assertEquals( "customer_id", physicalCatalog.getColumn( columns.get( 0 ).id, allocationId ).logicalName );
    }


    @Test
    void rejectsDuplicateMappingNamesOnRenameBeforeChangingAnything() {
        addOtherMapping( "Customer import" );
        var snapshot = catalog.getSnapshot();
        for ( String name : List.of( "Customer import", " customer IMPORT " ) ) {
            var request = request();
            var duplicate = new RelMappingUpdate( adapterId, original.mapping().id(), original.revision(), name,
                    request.logicalTableName(), request.columns() );
            var error = assertThrows( MappingValidationException.class,
                    () -> new DdlManagerImpl( catalog ).updateRelMapping( duplicate, statement ) );
            assertEquals( "VALIDATION", error.getCode() );
            assertEquals( "A mapping with this name already exists.", error.fieldErrors.get( "mappingName" ) );
            assertSame( snapshot, catalog.getSnapshot() );
        }
        verify( adapter, never() ).renameLogicalColumn( anyLong(), anyString() );
        verify( transaction, never() ).commit();
    }


    @Test
    void rejectsDuplicateMappingNamesOnCreationAndAllowsAUniqueName() {
        addOtherMapping( "New mapping" );
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        var columnNames = columns.stream().map( c -> new RelMappingUpdate.ColumnUpdate( c.id, c.name, true ) ).toList();
        var ddl = new DdlManagerImpl( catalog );
        for ( String name : List.of( "New mapping", " new MAPPING " ) ) {
            var duplicate = new RelMappingUpdate( adapterId, -1, draft.revision(), name, draft.table().name, columnNames );
            var error = assertThrows( MappingValidationException.class, () -> ddl.createRelMapping( table.id, duplicate, statement ) );
            assertEquals( "VALIDATION", error.getCode() );
            assertEquals( "A mapping with this name already exists.", error.fieldErrors.get( "mappingName" ) );
            assertEquals( original.mapping(), catalog.getSnapshot().mappings().getMappingsForLogicalEntity( table.id ).get( 0 ) );
        }
        verify( transaction, never() ).commit();
        var unique = new RelMappingUpdate( adapterId, -1, draft.revision(), " New mapping 2 ", draft.table().name, columnNames );
        assertEquals( "New mapping 2", ddl.createRelMapping( table.id, unique, statement ).mapping().name() );
    }


    @Test
    void normalizesColumnOptionsAndEditsTheSavedTarget() {
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        var id = draft.columns().get( 0 );
        var name = draft.columns().get( 1 );
        var conversion = new RelMappingUpdate.ColumnUpdate( name.id, name.name, true, PolyType.INTEGER, false );
        var requested = List.of( new RelMappingUpdate.ColumnUpdate( id.id, id.name, true, id.type, id.nullable ), conversion );
        var create = new RelMappingUpdate( adapterId, -1, draft.revision(), draft.mapping().name(), draft.table().name, requested );
        assertEquals( List.of( new RelMappingUpdate.ColumnUpdate( id.id, id.name, true ), conversion ),
                draft.validate( create, catalog.getSnapshot() ).columns() );

        var edit = new RelMappingUpdate( adapterId, original.mapping().id(), original.revision(), original.mapping().name(), table.name, requested );
        var ddl = new DdlManagerImpl( catalog );
        var saved = ddl.updateRelMapping( edit, statement );
        assertEquals( PolyType.INTEGER, saved.columns().get( 1 ).type );
        assertFalse( saved.columns().get( 1 ).nullable );
        assertEquals( PolyType.VARCHAR, saved.physicalTables().get( 0 ).columns.stream()
                .filter( column -> column.id == name.id ).findFirst().orElseThrow().type );
        assertTrue( saved.mapping().rules().stream().anyMatch( RelConvertColumnMappingRule.class::isInstance ) );

        var reverted = new RelMappingUpdate( adapterId, saved.mapping().id(), saved.revision(), saved.mapping().name(), table.name,
                List.of( requested.get( 0 ), new RelMappingUpdate.ColumnUpdate( name.id, name.name, true, PolyType.VARCHAR, true ) ) );
        var restored = ddl.updateRelMapping( reverted, statement );
        assertEquals( PolyType.VARCHAR, restored.columns().get( 1 ).type );
        assertEquals( 40, restored.columns().get( 1 ).length );
        assertTrue( restored.columns().get( 1 ).nullable );
        assertTrue( restored.mapping().rules().stream().allMatch( RelCopyColumnMappingRule.class::isInstance ) );
    }


    @Test
    void restoresAnExplicitSameTypeConversionAfterExcludingTheColumn() {
        var ddl = new DdlManagerImpl( catalog );
        var target = original.columns().get( 1 );
        var keepId = new RelMappingUpdate.ColumnUpdate( columns.get( 0 ).id, columns.get( 0 ).name, true );
        var convert = new RelMappingUpdate.ColumnUpdate( target.id, target.name, true, null, null, null, null, RelConvertColumnMappingRule.DEFINITION.id(), null, false );
        var saved = ddl.updateRelMapping( new RelMappingUpdate( adapterId, original.mapping().id(), original.revision(),
                original.mapping().name(), table.name, List.of( keepId, convert ) ), statement );
        assertTrue( saved.mapping().rules().contains( new RelConvertColumnMappingRule( target.id, null, false ) ) );
        assertEquals( target.type, saved.columns().get( 1 ).type );

        var excluded = ddl.updateRelMapping( selection( saved, true, false ), statement );
        assertFalse( excluded.isIncluded( target.id ) );
        assertEquals( convert.ruleType(), excluded.mapping().excludedColumnRules().get( target.id ) );
        var restored = ddl.updateRelMapping( selection( excluded, true, true ), statement );
        assertTrue( restored.mapping().rules().contains( new RelConvertColumnMappingRule( target.id, null, false ) ) );
        assertTrue( restored.mapping().excludedColumnRules().isEmpty() );

        var copy = new RelMappingUpdate.ColumnUpdate( target.id, target.name, true, null, false, null, null, RelCopyColumnMappingRule.DEFINITION.id(), null, false );
        var copied = ddl.updateRelMapping( new RelMappingUpdate( adapterId, restored.mapping().id(), restored.revision(),
                restored.mapping().name(), table.name, List.of( keepId, copy ) ), statement );
        assertTrue( copied.mapping().rules().contains( new RelCopyColumnMappingRule( target.id, null, false ) ) );
        assertFalse( copied.columns().get( 1 ).nullable );
        assertTrue( SchemaMappingManager.usesColumnTransformations( catalog.getSnapshot(), copied.mapping() ) );
    }


    @Test
    void clearsSavedScaleWhenRestoringAnUnspecifiedScale() {
        var ddl = new DdlManagerImpl( catalog );
        var id = original.columns().get( 0 );
        var name = original.columns().get( 1 );
        var keepId = new RelMappingUpdate.ColumnUpdate( id.id, id.name, true );
        var convert = new RelMappingUpdate( adapterId, original.mapping().id(), original.revision(), original.mapping().name(), table.name,
                List.of( keepId, new RelMappingUpdate.ColumnUpdate( name.id, name.name, true, PolyType.DECIMAL, false, 10, 2 ) ) );
        var saved = ddl.updateRelMapping( convert, statement );
        assertEquals( 2, saved.columns().get( 1 ).scale );

        var restore = new RelMappingUpdate( adapterId, saved.mapping().id(), saved.revision(), saved.mapping().name(), table.name,
                List.of( keepId, new RelMappingUpdate.ColumnUpdate( name.id, name.name, true, PolyType.DECIMAL, null, 8, AlgDataType.SCALE_NOT_SPECIFIED ) ) );
        var restored = ddl.updateRelMapping( restore, statement ).columns().get( 1 );
        assertEquals( 8, restored.length );
        assertNull( restored.scale );
        assertFalse( restored.nullable );
    }


    @Test
    void describesTheSourceKeyEvenWhenTheMappingTargetHasDifferentColumnIds() {
        var physical = physicalCatalog.fromAllocation( allocationId );
        physicalCatalog.replacePhysical( physical.toBuilder().uniqueFieldIds( List.of( columns.get( 0 ).id ) ).build() );
        catalog.commit();

        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        var requested = draft.columns().stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, "target_" + column.name, true ) ).toList();
        var created = new DdlManagerImpl( catalog ).createRelMapping( table.id,
                new RelMappingUpdate( adapterId, -1, draft.revision(), "Renamed columns", "renamed_columns", requested ), statement );
        assertNotEquals( draft.columns().get( 0 ).id, created.columns().get( 0 ).id );
        assertNull( created.table().primaryKey );

        var saved = RelMappingState.load( catalog, adapterId, created.mapping().id() );
        for ( RelMappingState state : List.of( draft, saved ) ) {
            var fields = MappingModel.RelDetail.from( state, catalog ).columns();
            assertTrue( fields.get( 0 ).physicalReferences().get( 0 ).primary() );
            assertFalse( fields.get( 1 ).physicalReferences().get( 0 ).primary() );
        }
    }


    @Test
    void allowsConvertingTheExportedPrimaryColumnAfterRefreshingEitherMappingTarget() {
        var sourceAdapter = mock( DataSource.class );
        var exported = mock( RelationalDataSource.class, CALLS_REAL_METHODS );
        when( sourceAdapter.supportsRelational() ).thenReturn( true );
        when( sourceAdapter.asRelationalDataSource() ).thenReturn( exported );
        when( AdapterManager.getInstance().getSource( adapterId ) ).thenReturn( Optional.of( sourceAdapter ) );
        when( exported.supportsDynamicTableDiscovery() ).thenReturn( true );
        when( exported.getExportedColumns() ).thenReturn( Map.of( "source_file", List.of(
                new ExportedColumn( "id", PolyType.BIGINT, null, null, null, null, null, false, false, "files", "source_file", "id", 1, true ),
                new ExportedColumn( "name", PolyType.VARCHAR, null, 40, null, null, null, true, true, "files", "source_file", "name", 2, false ) ) ) );

        var ddl = new DdlManagerImpl( catalog );
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        var names = draft.columns().stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList();
        var created = ddl.createRelMapping( table.id,
                new RelMappingUpdate( adapterId, -1, draft.revision(), "Direct copy", "direct_copy", names ), statement );
        assertNull( created.table().primaryKey );

        ddl.refreshSourceSchemaIfNeeded( table.id, statement );
        ddl.refreshSourceSchemaIfNeeded( created.table().id, statement );
        catalog.commit();
        for ( long mappingId : List.of( original.mapping().id(), created.mapping().id() ) ) {
            var refreshed = RelMappingState.load( catalog, mappingId );
            assertNull( refreshed.table().primaryKey );
            var sourceId = MappingModel.RelDetail.from( refreshed, catalog ).columns().stream()
                    .filter( column -> column.logicalName().equals( "id" ) ).findFirst().orElseThrow();
            assertTrue( sourceId.physicalReferences().get( 0 ).primary() );

            var conversions = refreshed.columns().stream().map( column -> column.name.equals( "id" )
                    ? new RelMappingUpdate.ColumnUpdate( column.id, column.name, true, PolyType.DOUBLE, false )
                    : new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList();
            var updated = ddl.updateRelMapping( new RelMappingUpdate( adapterId, mappingId, refreshed.revision(),
                    refreshed.mapping().name(), refreshed.table().name, conversions ), statement );
            assertEquals( PolyType.DOUBLE, catalog.getSnapshot().rel().getColumn( updated.table().id, "id" ).orElseThrow().type );
            assertNull( updated.table().primaryKey );
        }
    }


    @Test
    void prefersCsvKeyMetadataWhenTheExportUsesTheFileNameAsItsSchema() {
        catalog.getLogicalRel( table.namespaceId ).addPrimaryKey( table.id, List.of( columns.get( 0 ).id ), statement );
        catalog.commit();

        var adapterSource = mock( DataSource.class );
        var relational = mock( RelationalDataSource.class, CALLS_REAL_METHODS );
        var id = new ExportedColumn( "id", PolyType.BIGINT, null, null, null, null, null, false, false, "source_file.csv", "source_file", "id", 1, false );
        var name = new ExportedColumn( "name", PolyType.VARCHAR, null, 40, null, null, null, false, false, "source_file.csv", "source_file", "name", 2, true );
        when( relational.getExportedColumns() ).thenReturn( Map.of( "source_file", List.of( id, name ) ) );
        when( adapterSource.supportsRelational() ).thenReturn( true );
        when( adapterSource.asRelationalDataSource() ).thenReturn( relational );
        when( AdapterManager.getInstance().getSource( adapterId ) ).thenReturn( Optional.of( adapterSource ) );

        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        assertEquals( "files", draft.physicalTables().get( 0 ).namespaceName );
        var fields = MappingModel.RelDetail.from( draft, catalog ).columns();
        assertFalse( fields.get( 0 ).physicalReferences().get( 0 ).primary() );
        assertTrue( fields.get( 1 ).physicalReferences().get( 0 ).primary() );

        when( relational.getExportedColumns() ).thenReturn( Map.of( "source_file", List.of( id ) ) );
        assertFalse( MappingModel.RelDetail.from( draft, catalog ).columns().get( 0 ).physicalReferences().get( 0 ).primary() );

        when( relational.getExportedColumns() ).thenReturn( Map.of() );
        assertFalse( MappingModel.RelDetail.from( draft, catalog ).columns().get( 0 ).physicalReferences().get( 0 ).primary() );
    }


    @Test
    void suggestsTheFirstUnusedMappingNameWithoutReservingCancelledDrafts() {
        String base = "csv_source_source_file_mapping";
        catalog.updateSchemaMapping( SchemaMappingManager.renameMapping( original.mapping(), base ) );
        catalog.commit();
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        assertEquals( base + "_1", draft.mapping().name() );
        assertEquals( base + "_1", RelMappingState.draft( catalog, adapterId, table.id ).mapping().name() );
        assertEquals( 1, catalog.getSchemaMappings().size() );
        var request = new RelMappingUpdate( adapterId, -1, draft.revision(), draft.mapping().name(), draft.table().name,
                columns.stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList() );
        new DdlManagerImpl( catalog ).createRelMapping( table.id, request, statement );
        assertEquals( base + "_2", RelMappingState.draft( catalog, adapterId, table.id ).mapping().name() );
    }


    @Test
    void createsIndependentTargetsAndOnlyProtectsTheLastMappingOfThePhysicalSource() {
        var ddl = new DdlManagerImpl( catalog );
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        var requested = columns.stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, "target_" + column.name, column.name.equals( "name" ) ) ).toList();
        var created = ddl.createRelMapping( table.id, new RelMappingUpdate( adapterId, -1, draft.revision(), "Names only", "names_only", requested ), statement );
        assertNotEquals( table.id, created.table().id );
        assertTrue( created.removable() );
        assertEquals( "source_file", created.physicalTables().get( 0 ).name );
        assertEquals( List.of( "id", "name" ), catalog.getSnapshot().rel().getColumns( table.id ).stream().map( column -> column.name ).toList() );
        assertEquals( List.of( "target_name" ), catalog.getSnapshot().rel().getColumns( created.table().id ).stream().map( column -> column.name ).toList() );
        assertEquals( original.mapping(), catalog.getSnapshot().mappings().getMappingsForLogicalEntity( table.id ).get( 0 ) );
        assertTrue( created.columns().stream().noneMatch( column -> columns.stream().anyMatch( source -> source.id == column.id ) ) );
        var changedNames = created.columns().stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id,
                created.isIncluded( column.id ) ? "display_name" : column.name, created.isIncluded( column.id ) ) ).toList();
        var changed = ddl.updateRelMapping( new RelMappingUpdate( adapterId, created.mapping().id(), created.revision(), "Display names", "display_names", changedNames ), statement );
        assertEquals( List.of( "display_name" ), catalog.getSnapshot().rel().getColumns( changed.table().id ).stream().map( column -> column.name ).toList() );
        assertEquals( List.of( "id", "name" ), physicalCatalog.fromAllocation( allocationId ).columns.stream().map( column -> column.logicalName ).toList() );

        var fromExcluded = RelMappingState.draft( catalog, adapterId, created.table().id );
        assertEquals( 2, fromExcluded.mapping().rules().size() );
        assertEquals( List.of( "id", "name" ), fromExcluded.columns().stream().map( column -> column.name ).toList() );

        var originalNow = RelMappingState.load( catalog, original.mapping().id() );
        assertTrue( originalNow.removable() );
        ddl.removeMapping( originalNow.mapping().id(), originalNow.revision(), statement );
        assertTrue( catalog.getSnapshot().rel().getTable( table.id ).isEmpty() );
        assertEquals( 1, physicalCatalog.physicals.size() );
        var remaining = RelMappingState.load( catalog, created.mapping().id() );
        assertFalse( remaining.removable() );
        assertThrows( MappingConflictException.class, () -> ddl.removeMapping( remaining.mapping().id(), remaining.revision(), statement ) );
        assertEquals( created.table().id, catalog.getSnapshot().mappings().getMappings().get( 0 ).targetEntityId() );
    }


    @Test
    void rejectsCreationWithAnExistingTargetTableName() {
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        var request = new RelMappingUpdate( adapterId, -1, draft.revision(), "Another mapping", table.name,
                columns.stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList() );
        var error = assertThrows( MappingValidationException.class, () -> new DdlManagerImpl( catalog ).createRelMapping( table.id, request, statement ) );
        assertTrue( error.fieldErrors.containsKey( "logicalTableName" ) );
        verify( transaction, never() ).commit();
    }


    @Test
    void failedRemovalRestoresTheTargetAndItsPhysicalBinding() throws Exception {
        var ddl = new DdlManagerImpl( catalog );
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        var created = ddl.createRelMapping( table.id, new RelMappingUpdate( adapterId, -1, draft.revision(), "Another mapping", draft.table().name,
                columns.stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList() ), statement );
        var before = catalog.getSnapshot();
        doThrow( new RuntimeException( "Injected commit failure" ) ).when( transaction ).commit();
        assertThrows( RuntimeException.class, () -> ddl.removeMapping( created.mapping().id(), created.revision(), statement ) );
        assertSame( before, catalog.getSnapshot() );
        assertEquals( created.mapping(), catalog.getSnapshot().mappings().getMapping( created.mapping().id() ).orElseThrow() );
        assertEquals( 2, physicalCatalog.physicals.size() );
        assertEquals( created.physicalTables().get( 0 ).id, RelMappingState.load( catalog, created.mapping().id() ).physicalTables().get( 0 ).id );
    }


    @Test
    void allowsKeepingTheMappingsOwnUniqueName() {
        var saved = new DdlManagerImpl( catalog ).updateRelMapping( selection( original, false, true ), statement );
        assertEquals( original.mapping().id(), saved.mapping().id() );
        assertEquals( original.mapping().name(), saved.mapping().name() );
        assertFalse( saved.isIncluded( columns.get( 0 ).id ) );
    }


    @Test
    void rejectsKeepingANameSharedWithAnotherMapping() {
        addOtherMapping( "Other import" );
        catalog.schemaMappings.replaceAll( (id, mapping) -> SchemaMappingManager.renameMapping( mapping, original.mapping().name() ) );
        catalog.change();
        catalog.commit();
        var error = assertThrows( MappingValidationException.class,
                () -> new DdlManagerImpl( catalog ).updateRelMapping( selection( original, false, true ), statement ) );
        assertEquals( "A mapping with this name already exists.", error.fieldErrors.get( "mappingName" ) );
        verify( transaction, never() ).commit();
    }


    @Test
    void allowsChangingTheCaseOfTheMappingsOwnName() {
        var current = selection( original, true, true );
        var request = new RelMappingUpdate( adapterId, current.mappingId(), current.expectedRevision(), " SOURCE IMPORT ",
                current.logicalTableName(), current.columns() );
        var saved = new DdlManagerImpl( catalog ).updateRelMapping( request, statement );
        assertEquals( "SOURCE IMPORT", saved.mapping().name() );
    }


    @Test
    void rejectsStaleRevisionBeforeAdapterMutationOrCommit() {
        var request = request();
        var mapping = original.mapping();
        catalog.updateSchemaMapping( new SchemaMapping( mapping.id(), "Another editor", MappingKind.PHYSICAL_TO_LOGICAL, null, table.id,
                DataModel.RELATIONAL, DataModel.RELATIONAL, mapping.rules(), null, mapping.excludedColumnRules(), mapping.includeEmptyDocuments() ) );
        catalog.commit();
        assertEquals( "REVISION", assertThrows( MappingRevisionException.class,
                () -> new DdlManagerImpl( catalog ).updateRelMapping( request, statement ) ).getCode() );
        verify( adapter, never() ).renameLogicalColumn( anyLong(), anyString() );
        verify( transaction, never() ).commit();
        assertEquals( table.name, catalog.getSnapshot().rel().getTable( table.id ).orElseThrow().name );
    }


    @Test
    void adapterFailureAfterFirstRenameRestoresTheEntireDraft() {
        PhysicalTable physical = physicalCatalog.fromAllocation( allocationId );
        doThrow( new IllegalStateException( "Injected second-column failure" ) )
                .when( adapter ).renameLogicalColumn( columns.get( 1 ).id, "full_name" );
        var error = assertThrows( MappingOperationException.class, () -> new DdlManagerImpl( catalog ).updateRelMapping( request(), statement ) );
        assertEquals( "Injected second-column failure", error.getCause().getMessage() );
        verify( transaction, never() ).commit();
        assertRestored( physical );
    }


    @Test
    void rejectsIncompleteForeignDuplicateAndSwappedColumnsBeforeChangingAnything() {
        var first = columns.get( 0 );
        var second = columns.get( 1 );
        List<List<RelMappingUpdate.ColumnUpdate>> invalidColumns = List.of(
                List.of( new RelMappingUpdate.ColumnUpdate( first.id, "new_id" ) ),
                List.of( new RelMappingUpdate.ColumnUpdate( -1, "new_id" ), new RelMappingUpdate.ColumnUpdate( second.id, "name" ) ),
                List.of( new RelMappingUpdate.ColumnUpdate( first.id, "new_id" ), new RelMappingUpdate.ColumnUpdate( first.id, "name" ) ),
                List.of( new RelMappingUpdate.ColumnUpdate( first.id, "duplicate" ), new RelMappingUpdate.ColumnUpdate( second.id, "DUPLICATE" ) ),
                List.of( new RelMappingUpdate.ColumnUpdate( first.id, "name" ), new RelMappingUpdate.ColumnUpdate( second.id, "id" ) ) );
        for ( var invalid : invalidColumns ) {
            var request = new RelMappingUpdate( adapterId, original.mapping().id(), original.revision(), "Changed", "customers", invalid );
            assertEquals( "VALIDATION", assertThrows( MappingValidationException.class,
                    () -> new DdlManagerImpl( catalog ).updateRelMapping( request, statement ) ).getCode() );
        }
        verify( adapter, never() ).renameLogicalColumn( anyLong(), anyString() );
        verify( transaction, never() ).commit();
        assertEquals( original.revision(), RelMappingState.load( catalog, adapterId, original.mapping().id() ).revision() );
    }


    @Test
    void viewDependenciesBlockLogicalRenamesButAllowLabelOnlyEdits() {
        Snapshot snapshot = mock( Snapshot.class );
        when( snapshot.mappings() ).thenReturn( catalog.getSnapshot().mappings() );
        LogicalRelSnapshot relational = mock( LogicalRelSnapshot.class );
        when( snapshot.rel() ).thenReturn( relational );
        when( relational.getTables( original.namespace().id, null ) ).thenReturn( List.of( table ) );
        var view = LogicalView.builder().id( 99 ).name( "customer_view" ).namespaceId( table.namespaceId ).entityType( EntityType.VIEW ).build();
        when( relational.getConnectedViews( table.id ) ).thenReturn( List.of( view ) );
        var error = assertThrows( MappingConflictException.class, () -> original.validate( request(), snapshot ) );
        assertEquals( "CONFLICT", error.getCode() );
        assertEquals( List.of( "customer_view" ), error.blockingEntities );
        var labelOnly = new RelMappingUpdate( adapterId, original.mapping().id(), original.revision(), "Label only", table.name,
                columns.stream().map( c -> new RelMappingUpdate.ColumnUpdate( c.id, c.name ) ).toList() );
        assertEquals( "Label only", original.validate( labelOnly, snapshot ).mappingName() );
    }


    @Test
    void commitFailureRollsBackBeforeLeavingTheProtectedBatch() {
        PhysicalTable physical = physicalCatalog.fromAllocation( allocationId );
        var commitFailure = new IllegalStateException( "Injected commit failure" );
        var rollbackFailure = new IllegalStateException( "Injected rollback failure" );
        doThrow( commitFailure ).when( transaction ).commit();
        doThrow( rollbackFailure ).when( transaction ).rollback( "Mapping change failed" );
        var error = assertThrows( MappingOperationException.class, () -> new DdlManagerImpl( catalog ).updateRelMapping( request(), statement ) );
        assertSame( commitFailure, error.getCause() );
        assertEquals( 1, commitFailure.getSuppressed().length );
        assertSame( rollbackFailure, commitFailure.getSuppressed()[0] );
        verify( transaction ).rollback( "Mapping change failed" );
        assertRestored( physical );
    }


    private RelMappingUpdate request() {
        return new RelMappingUpdate( adapterId, original.mapping().id(), original.revision(), " Customer import ", "Customers",
                List.of( new RelMappingUpdate.ColumnUpdate( columns.get( 0 ).id, "Customer_ID" ),
                        new RelMappingUpdate.ColumnUpdate( columns.get( 1 ).id, "Full_Name" ) ) );
    }


    @Test
    void preservesMappingFailuresDuringCommit() {
        PhysicalTable physical = physicalCatalog.fromAllocation( allocationId );
        var failure = MappingError.Validation.fields( Map.of( "mappingName", "A mapping with this name already exists." ) );
        doThrow( failure ).when( transaction ).commit();
        assertSame( failure, assertThrows( MappingValidationException.class,
                () -> new DdlManagerImpl( catalog ).updateRelMapping( request(), statement ) ) );
        assertRestored( physical );
    }


    @Test
    void inclusionChangesPublishedSchemaButRetainsAcceptedMetadataAndIdentity() {
        var relational = catalog.getLogicalRel( table.namespaceId );
        relational.addPrimaryKey( table.id, List.of( columns.get( 0 ).id ), statement );
        catalog.commit();
        var initial = RelMappingState.load( catalog, adapterId, original.mapping().id() );
        Long primaryKey = initial.table().primaryKey;
        PhysicalTable physical = physicalCatalog.fromAllocation( allocationId );
        var saved = new DdlManagerImpl( catalog ).updateRelMapping( selection( initial, false, true ), statement );

        assertEquals( columns, saved.columns() );
        assertFalse( saved.isIncluded( columns.get( 0 ).id ) );
        assertEquals( List.of( columns.get( 1 ) ), catalog.getSnapshot().rel().getColumns( table.id ) );
        assertTrue( catalog.getSnapshot().rel().getColumn( columns.get( 0 ).id ).isEmpty() );
        assertTrue( catalog.getSnapshot().rel().getColumn( table.id, "id" ).isEmpty() );
        assertNull( catalog.getSnapshot().rel().getTable( table.id ).orElseThrow().primaryKey );
        assertTrue( catalog.getSnapshot().rel().getKeys().stream().noneMatch( key -> key.entityId == table.id ) );
        long placementId = catalog.getSnapshot().alloc().getFromLogical( table.id ).get( 0 ).placementId;
        assertEquals( List.of( columns.get( 1 ).id ), catalog.getSnapshot().alloc().getColumns( placementId ).stream().map( c -> c.columnId ).toList() );
        assertEquals( List.of( columns.get( 1 ).id ), catalog.getSnapshot().alloc().getFromLogical( table.id ).get( 0 ).getTupleType().getFieldIds() );
        assertEquals( 2, relational.getColumns().size() );
        assertSame( physical, physicalCatalog.fromAllocation( allocationId ) );

        // An older names-only client must preserve the saved selection.
        var legacy = new RelMappingUpdate( adapterId, saved.mapping().id(), saved.revision(), "Legacy label", table.name,
                saved.columns().stream().map( c -> new RelMappingUpdate.ColumnUpdate( c.id, c.name ) ).toList() );
        saved = new DdlManagerImpl( catalog ).updateRelMapping( legacy, statement );
        assertFalse( saved.isIncluded( columns.get( 0 ).id ) );
        catalog.updateSnapshot();
        saved = RelMappingState.load( catalog, adapterId, saved.mapping().id() );
        var restored = new DdlManagerImpl( catalog ).updateRelMapping( selection( saved, true, true ), statement );
        assertEquals( columns, restored.columns() );
        assertEquals( columns, catalog.getSnapshot().rel().getColumns( table.id ) );
        assertEquals( primaryKey, restored.table().primaryKey );
        assertEquals( 2, catalog.getSnapshot().alloc().getColumns( placementId ).size() );
        assertSame( physical, physicalCatalog.fromAllocation( allocationId ) );
    }


    @Test
    void rejectsEmptySelectionAndBlocksInclusionChangesWithDependentViews() {
        var error = assertThrows( MappingValidationException.class,
                () -> new DdlManagerImpl( catalog ).updateRelMapping( selection( original, false, false ), statement ) );
        assertEquals( "Include at least one field in the target entity.", error.fieldErrors.get( "columns" ) );
        assertEquals( original.revision(), RelMappingState.load( catalog, adapterId, original.mapping().id() ).revision() );

        Snapshot snapshot = mock( Snapshot.class );
        when( snapshot.mappings() ).thenReturn( catalog.getSnapshot().mappings() );
        LogicalRelSnapshot relational = mock( LogicalRelSnapshot.class );
        when( snapshot.rel() ).thenReturn( relational );
        var view = LogicalView.builder().id( 99 ).name( "customer_view" ).namespaceId( table.namespaceId ).entityType( EntityType.VIEW ).build();
        when( relational.getConnectedViews( table.id ) ).thenReturn( List.of( view ) );
        assertEquals( "CONFLICT", assertThrows( MappingConflictException.class,
                () -> original.validate( selection( original, false, true ), snapshot ) ).getCode() );
    }


    @Test
    void failedInclusionCommitRestoresRulesAndPublishedSchema() {
        PhysicalTable physical = physicalCatalog.fromAllocation( allocationId );
        doThrow( new IllegalStateException( "Injected commit failure" ) ).when( transaction ).commit();
        assertThrows( GenericRuntimeException.class,
                () -> new DdlManagerImpl( catalog ).updateRelMapping( selection( original, false, true ), statement ) );
        assertRestored( physical );
        assertEquals( columns, catalog.getSnapshot().rel().getColumns( table.id ) );
    }


    @Test
    void restoresSelectedAndExcludedFieldsFromThePersistedCatalogImage() {
        var saved = new DdlManagerImpl( catalog ).updateRelMapping( selection( original, false, true ), statement );
        var restored = PolySerializable.deserialize( catalog.serialize(), PolyCatalog.class );
        var savedAdapter = restored.adapterRestore.get( adapterId );
        var restoredAdapter = new RelAdapterCatalog( adapterId );
        savedAdapter.physicals().forEach( ( id, physicals ) -> restoredAdapter.addPhysical( savedAdapter.allocations().get( id ),
                physicals.toArray( org.polypheny.db.catalog.entity.physical.PhysicalEntity[]::new ) ) );
        restored.addStoreSnapshot( restoredAdapter );
        Catalog.setAndGetInstance( restored );
        restored.updateSnapshot();

        var state = RelMappingState.load( restored, adapterId, saved.mapping().id() );
        assertEquals( saved.revision(), state.revision() );
        assertEquals( columns, state.columns() );
        assertFalse( state.isIncluded( columns.get( 0 ).id ) );
        assertEquals( List.of( columns.get( 1 ) ), restored.getSnapshot().rel().getColumns( table.id ) );
        assertEquals( 2, restoredAdapter.fromAllocation( allocationId ).columns.size() );
        restored.updateSchemaMapping( original.mapping() );
        assertEquals( columns, restored.getSnapshot().rel().getColumns( table.id ) );
    }


    @Test
    void createsInTheSelectedNamespaceWithoutChangingTheImportedSource() {
        long targetNamespace = catalog.createNamespace( "reporting", DataModel.RELATIONAL, true, false );
        catalog.commit();
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        var names = columns.stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList();
        var created = new DdlManagerImpl( catalog ).createRelMapping( table.id, new RelMappingUpdate( adapterId, -1, draft.revision(),
                "Reporting", table.name, names, targetNamespace ), statement );
        assertEquals( targetNamespace, created.namespace().id );
        assertEquals( targetNamespace, created.table().namespaceId );
        assertTrue( created.columns().stream().allMatch( column -> column.namespaceId == targetNamespace ) );
        assertEquals( table, catalog.getSnapshot().rel().getTable( table.id ).orElseThrow() );
        assertEquals( "files", created.physicalTables().get( 0 ).namespaceName );
        assertEquals( "source_file", created.physicalTables().get( 0 ).name );
        assertTrue( created.removable() );
        var moved = new DdlManagerImpl( catalog ).updateRelMapping( new RelMappingUpdate( adapterId, created.mapping().id(), created.revision(),
                created.mapping().name(), "moved_source", created.columns().stream()
                        .map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList(), table.namespaceId ), statement );
        assertEquals( created.table().id, moved.table().id );
        assertEquals( table.namespaceId, moved.namespace().id );
        assertTrue( catalog.getAllocRel( targetNamespace ).getProperties().isEmpty() );
        assertTrue( catalog.getAllocRel( table.namespaceId ).getProperties().containsKey( moved.table().id ) );
        assertTrue( catalog.getSnapshot().alloc().getPartitionsFromLogical( moved.table().id ).stream()
                .allMatch( partition -> partition.namespaceId == table.namespaceId ) );
        assertTrue( catalog.getSnapshot().alloc().getPartitionGroupsFromLogical( moved.table().id ).stream()
                .allMatch( group -> group.namespaceId == table.namespaceId ) );
    }


    @Test
    void movesTheLogicalTargetPreservingIdsKeysAndPhysicalBindings() {
        long targetNamespace = catalog.createNamespace( "reporting", DataModel.RELATIONAL, false, false );
        catalog.getLogicalRel( table.namespaceId ).addPrimaryKey( table.id, List.of( columns.get( 0 ).id ), statement );
        catalog.getLogicalRel( table.namespaceId ).addUniqueConstraint( table.id, "unique_name", List.of( columns.get( 1 ).id ), statement );
        catalog.commit();
        var state = RelMappingState.load( catalog, original.mapping().id() );
        var previousTable = state.table();
        var physical = state.physicalTables().get( 0 );
        var names = columns.stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList();
        var moved = new DdlManagerImpl( catalog ).updateRelMapping( new RelMappingUpdate( adapterId, state.mapping().id(), state.revision(),
                state.mapping().name(), "reporting_source", names, targetNamespace ), statement );
        assertEquals( state.mapping(), moved.mapping() );
        assertEquals( previousTable.id, moved.table().id );
        assertEquals( previousTable.primaryKey, moved.table().primaryKey );
        assertEquals( targetNamespace, moved.namespace().id );
        assertEquals( "reporting_source", moved.table().name );
        assertEquals( columns.stream().map( column -> column.id ).toList(), moved.columns().stream().map( column -> column.id ).toList() );
        assertTrue( moved.columns().stream().allMatch( column -> column.namespaceId == targetNamespace ) );
        assertTrue( catalog.getSnapshot().rel().getTableKeys( table.id ).stream().allMatch( key -> key.namespaceId == targetNamespace ) );
        assertEquals( "unique_name", catalog.getSnapshot().rel().getConstraints( table.id ).get( 0 ).name );
        assertEquals( targetNamespace, catalog.getSnapshot().rel().getConstraints( table.id ).get( 0 ).key.namespaceId );
        assertTrue( catalog.getLogicalRel( table.namespaceId ).getTables().isEmpty() );
        assertTrue( catalog.getAllocRel( table.namespaceId ).getTables().isEmpty() );
        assertEquals( targetNamespace, catalog.getSnapshot().alloc().getFromLogical( table.id ).get( 0 ).namespaceId );
        assertEquals( targetNamespace, physicalCatalog.getAlloc( allocationId ).namespaceId );
        assertEquals( physical.id, moved.physicalTables().get( 0 ).id );
        assertEquals( physical.name, moved.physicalTables().get( 0 ).name );
        assertEquals( physical.namespaceName, moved.physicalTables().get( 0 ).namespaceName );
        assertFalse( moved.removable() );
        var restored = PolySerializable.deserialize( catalog.serialize(), PolyCatalog.class );
        assertEquals( targetNamespace, restored.getLogicalRel( targetNamespace ).getTables().get( table.id ).namespaceId );
        assertEquals( targetNamespace, restored.getAllocRel( targetNamespace ).getTables().get( allocationId ).namespaceId );
    }


    @Test
    void rollsBackNamespaceMovesWhenCommitFails() {
        long targetNamespace = catalog.createNamespace( "reporting", DataModel.RELATIONAL, false, false );
        catalog.commit();
        var physical = physicalCatalog.fromAllocation( allocationId );
        var names = columns.stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList();
        doThrow( new IllegalStateException( "Injected commit failure" ) ).when( transaction ).commit();
        assertThrows( GenericRuntimeException.class, () -> new DdlManagerImpl( catalog ).updateRelMapping( new RelMappingUpdate( adapterId,
                original.mapping().id(), original.revision(), original.mapping().name(), table.name, names, targetNamespace ), statement ) );
        assertRestored( physical );
        assertTrue( catalog.getLogicalRel( targetNamespace ).getTables().isEmpty() );
        assertTrue( catalog.getAllocRel( targetNamespace ).getTables().isEmpty() );
    }


    @Test
    void rejectsUnavailableNamespacesUnsupportedModelsAndTargetNameCollisions() {
        long targetNamespace = catalog.createNamespace( "reporting", DataModel.RELATIONAL, false, false );
        long documentNamespace = catalog.createNamespace( "documents", DataModel.DOCUMENT, false, false );
        catalog.getLogicalRel( targetNamespace ).addTable( "SOURCE_FILE", EntityType.ENTITY, true );
        catalog.commit();
        var names = columns.stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList();
        for ( long namespaceId : List.of( -1L, documentNamespace, targetNamespace ) ) {
            var error = assertThrows( MappingException.class, () -> original.validate( new RelMappingUpdate( adapterId,
                    original.mapping().id(), original.revision(), original.mapping().name(), table.name, names, namespaceId ), catalog.getSnapshot() ) );
            assertEquals( namespaceId == -1 ? "MISSING" : namespaceId == documentNamespace ? "UNSUPPORTED" : "VALIDATION", error.getCode() );
            assertTrue( error.fieldErrors.containsKey( namespaceId == targetNamespace ? "logicalTableName" : "targetNamespaceId" ) );
        }
    }


    @Test
    void attachesToAnExistingTargetAndRemovesOnlyTheSelectedContribution() {
        var incoming = addIncomingSource();
        long incomingAllocationId = incoming.physicalTables().get( 0 ).allocationId;
        var draft = RelMappingState.draft( catalog, adapterId, incoming.table().id, table.id, incomingAllocationId );
        var names = draft.columns().stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList();
        var created = new DdlManagerImpl( catalog ).createRelMapping( incoming.table().id, new RelMappingUpdate( adapterId, -1, draft.revision(),
                draft.mapping().name(), table.name, names, table.namespaceId, table.id, incomingAllocationId ), statement );
        assertEquals( table.id, created.table().id );
        assertNotEquals( allocationId, created.mapping().sourceAllocationId() );
        assertEquals( 2, catalog.getSnapshot().mappings().getMappingsForLogicalEntity( table.id ).size() );
        assertEquals( 2, catalog.getSnapshot().alloc().getFromLogical( table.id ).size() );
        assertUnionAllPlan( allocationId );
        assertUnionAllPlan( created.mapping().sourceAllocationId() );
        assertEquals( 1, created.physicalTables().size() );
        assertTrue( created.removable() );
        var originalNow = RelMappingState.load( catalog, original.mapping().id() );
        assertEquals( allocationId, originalNow.mapping().sourceAllocationId() );
        assertFalse( originalNow.removable() );
        assertThrows( MappingDuplicateException.class, () -> RelMappingState.draft( catalog, adapterId, table.id, table.id, created.mapping().sourceAllocationId() ) );
        var restored = PolySerializable.deserialize( catalog.serialize(), PolyCatalog.class );
        assertEquals( created.mapping(), restored.getSchemaMappings().get( created.mapping().id() ) );
        new DdlManagerImpl( catalog ).removeMapping( created.mapping().id(), created.revision(), statement );
        assertEquals( table, catalog.getSnapshot().rel().getTable( table.id ).orElseThrow() );
        assertEquals( 1, catalog.getSnapshot().alloc().getFromLogical( table.id ).size() );
        assertEquals( allocationId, catalog.getSnapshot().alloc().getFromLogical( table.id ).get( 0 ).id );
        assertFalse( RelMappingState.load( catalog, original.mapping().id() ).removable() );
    }

    @Test
    void droppingSourceAdapterPreservesForeignKeysBetweenSurvivingTables() {
        long remainingAdapterId = catalog.createAdapter( "remaining_csv", "CSV", AdapterType.SOURCE, Map.of(), DeployMode.EMBEDDED );
        catalog.addStoreSnapshot( new RelAdapterCatalog( remainingAdapterId ) );
        var remaining = addIncomingSource( remainingAdapterId );
        long targetId = remaining.table().id;
        var ddl = new DdlManagerImpl( catalog );
        var draft = RelMappingState.draft( catalog, adapterId, table.id, targetId, allocationId );
        var names = draft.columns().stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList();
        ddl.createRelMapping( table.id, new RelMappingUpdate( adapterId, -1, draft.revision(), draft.mapping().name(),
                remaining.table().name, names, table.namespaceId, targetId, allocationId ), statement );

        var relational = catalog.getLogicalRel( table.namespaceId );
        var parent = relational.addTable( "parent", EntityType.ENTITY, true );
        var parentId = relational.addColumn( "id", parent.id, 1, PolyType.BIGINT, null, null, null, null, null, false, false, null );
        long keptKey = relational.addForeignKeyRefresh( targetId, List.of( remaining.columns().get( 0 ).id ), parent.id,
                List.of( parentId.id ), "kept_fk", ForeignKeyOption.NONE, ForeignKeyOption.NONE );
        long keptConstraint = relational.addConstraint( targetId, "kept_fk", keptKey, ConstraintType.FOREIGN, statement );
        long droppedKey = relational.addForeignKeyRefresh( targetId, List.of( remaining.columns().get( 1 ).id ), table.id,
                List.of( columns.get( 1 ).id ), "dropped_fk", ForeignKeyOption.NONE, ForeignKeyOption.NONE );
        relational.addConstraint( targetId, "dropped_fk", droppedKey, ConstraintType.FOREIGN, statement );
        catalog.commit();

        var manager = AdapterManager.getInstance();
        doAnswer( invocation -> {
            catalog.dropAdapter( adapterId );
            return null;
        } ).when( manager ).removeAdapter( catalog, adapterId );
        ddl.dropAdapter( original.adapter().uniqueName, statement );
        catalog.commit();

        var snapshot = catalog.getSnapshot();
        assertTrue( snapshot.rel().getTable( table.id ).isEmpty() );
        assertTrue( snapshot.rel().getTable( targetId ).isPresent() );
        assertEquals( List.of( remaining.mapping().id() ), snapshot.mappings().getMappingsForLogicalEntity( targetId ).stream().map( SchemaMapping::id ).toList() );
        assertEquals( List.of( keptKey ), snapshot.rel().getForeignKeys( targetId ).stream().map( key -> key.id ).toList() );
        assertEquals( List.of( keptConstraint ), snapshot.rel().getConstraints( targetId ).stream().map( constraint -> constraint.id ).toList() );
    }


    @Test
    void rejectsIncompatibleIncomingSchemaWithoutChangingTheTarget() {
        var incoming = addIncomingSource();
        long incomingAllocationId = incoming.physicalTables().get( 0 ).allocationId;
        var draft = RelMappingState.draft( catalog, adapterId, incoming.table().id, table.id, incomingAllocationId );
        var request = new RelMappingUpdate( adapterId, -1, draft.revision(), draft.mapping().name(), table.name,
                List.of( new RelMappingUpdate.ColumnUpdate( draft.columns().get( 0 ).id, draft.columns().get( 0 ).name, true ),
                        new RelMappingUpdate.ColumnUpdate( draft.columns().get( 1 ).id, draft.columns().get( 1 ).name, false ) ), table.namespaceId, table.id, incomingAllocationId );
        var error = assertThrows( MappingValidationException.class, () -> new DdlManagerImpl( catalog ).createRelMapping( incoming.table().id, request, statement ) );
        assertTrue( error.fieldErrors.containsKey( "columns" ) );
        assertEquals( 2, catalog.getSnapshot().mappings().getMappings().size() );
        assertEquals( original.mapping(), catalog.getSnapshot().mappings().getMapping( original.mapping().id() ).orElseThrow() );
    }

    @Test
    void rejectsDuplicateSourceTargetPairsEvenThroughAnotherLogicalTable() {
        var draft = RelMappingState.draft( catalog, adapterId, table.id );
        var names = draft.columns().stream().map( column -> new RelMappingUpdate.ColumnUpdate( column.id, column.name, true ) ).toList();
        var alias = new DdlManagerImpl( catalog ).createRelMapping( table.id, new RelMappingUpdate( adapterId, -1, draft.revision(),
                draft.mapping().name(), draft.table().name, names ), statement );
        String before = catalog.serialize();
        for ( var source : List.of( original, alias ) ) {
            long sourceAllocationId = source.physicalTables().get( 0 ).allocationId;
            var error = assertThrows( MappingDuplicateException.class,
                    () -> RelMappingState.draft( catalog, adapterId, source.table().id, table.id, sourceAllocationId ) );
            assertEquals( "DUPLICATE", error.getCode() );
            assertTrue( error.fieldErrors.containsKey( "sourceAllocationId" ) );
            var request = new RelMappingUpdate( adapterId, -1, source.revision(), "Duplicate", table.name,
                    names, table.namespaceId, table.id, sourceAllocationId );
            assertThrows( MappingDuplicateException.class,
                    () -> new DdlManagerImpl( catalog ).createRelMapping( source.table().id, request, statement ) );
        }
        assertEquals( before, catalog.serialize() );
    }

    private RelMappingState addIncomingSource() {
        return addIncomingSource( adapterId );
    }


    private RelMappingState addIncomingSource( long sourceAdapterId ) {
        var relational = catalog.getLogicalRel( table.namespaceId );
        var incoming = relational.addTable( "incoming_file", EntityType.SOURCE, false );
        var incomingColumns = columns.stream().map( column -> relational.addColumn( column.name, incoming.id, column.position,
                column.type, column.collectionsType, column.length, column.scale, column.dimension, column.cardinality,
                column.nullable, column.elementsNullable, column.collation ) ).toList();
        var allocations = catalog.getAllocRel( table.namespaceId );
        var placement = allocations.addPlacement( incoming.id, table.namespaceId, sourceAdapterId );
        var allocation = allocations.addAllocation( sourceAdapterId, placement.id, 1, incoming.id );
        incomingColumns.forEach( column -> allocations.addColumn( placement.id, incoming.id, column.id, sourceAdapterId, PlacementType.STATIC, column.position ) );
        catalog.getAdapterCatalog( sourceAdapterId ).orElseThrow().addPhysical( allocation,
                new PhysicalTable( catalog.idBuilder.getNewPhysicalId(), allocation.id, incoming.id,
                        "incoming_file", incomingColumns.stream().map( column -> new PhysicalColumn( column.name, incoming.id, allocation.id, sourceAdapterId, column.position - 1, column ) ).toList(),
                        table.namespaceId, "files", List.of(), sourceAdapterId ) );
        var mapping = SchemaMappingManager.createMapping( "Incoming import", incoming.id, DataModel.RELATIONAL,
                incomingColumns.stream().map( column -> column.id ).toList() );
        catalog.addSchemaMapping( mapping );
        catalog.commit();
        return RelMappingState.load( catalog, mapping.id() );
    }

    private void assertUnionAllPlan( long routedAllocationId ) {
        var planner = new org.polypheny.db.plan.hep.HepPlanner( new org.polypheny.db.plan.hep.HepProgramBuilder()
                .addRuleInstance( org.polypheny.db.algebra.rules.AllocationToPhysicalScanRule.REL_INSTANCE )
                .addRuleInstance( org.polypheny.db.algebra.rules.MappingTransformRule.REL_INSTANCE ).build() );
        planner.addAlgTraitDef( org.polypheny.db.plan.ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( org.polypheny.db.schema.trait.ModelTraitDef.INSTANCE );
        var cluster = org.polypheny.db.plan.AlgCluster.create( planner,
                new org.polypheny.db.rex.RexBuilder( org.polypheny.db.algebra.type.AlgDataTypeFactory.DEFAULT ), null, catalog.getSnapshot() );
        doAnswer( invocation -> physicalCatalog ).when( adapter ).getCatalog();
        doAnswer( invocation -> org.polypheny.db.algebra.logical.relational.LogicalRelScan.create( cluster,
                physicalCatalog.fromAllocation( invocation.getArgument( 0 ) ) ) ).when( adapter ).getRelScan( anyLong(), any() );
        var allocation = catalog.getSnapshot().alloc().getFromLogical( table.id ).stream().filter( alloc -> alloc.id == routedAllocationId ).findFirst().orElseThrow();
        planner.setRoot( org.polypheny.db.algebra.logical.relational.LogicalRelScan.create( cluster, allocation ) );
        var result = planner.findBestExp();
        assertEquals( columns.stream().map( column -> column.id ).toList(), result.getTupleType().getFieldIds() );
        var plan = org.junit.jupiter.api.Assertions.assertInstanceOf( org.polypheny.db.algebra.logical.relational.LogicalRelUnion.class,
                result instanceof org.polypheny.db.algebra.logical.relational.LogicalRelProject ? result.getInput( 0 ) : result );
        assertTrue( plan.all );
        assertEquals( 2, plan.getInputs().size() );

        assertNotEquals( plan.getInput( 0 ).algCompareString(), plan.getInput( 1 ).algCompareString() );
    }

    private void addOtherMapping( String name ) {
        long namespaceId = catalog.createNamespace( "other_mapping_namespace", DataModel.RELATIONAL, true, false );
        var relational = catalog.getLogicalRel( namespaceId );
        var otherTable = relational.addTable( "other_source", EntityType.SOURCE, false );
        var column = relational.addColumn( "id", otherTable.id, 1, PolyType.BIGINT, null, null, null, null, null, false, false, null );
        var allocations = catalog.getAllocRel( namespaceId );
        var placement = allocations.addPlacement( otherTable.id, namespaceId, adapterId );
        var allocation = allocations.addAllocation( adapterId, placement.id, 1, otherTable.id );
        allocations.addColumn( placement.id, otherTable.id, column.id, adapterId, PlacementType.AUTOMATIC, column.position );
        var physicalColumn = new PhysicalColumn( column.name, otherTable.id, allocation.id, adapterId, 0, column );
        physicalCatalog.addPhysical( allocation, new PhysicalTable( catalog.idBuilder.getNewPhysicalId(), allocation.id, otherTable.id,
                "other_source", List.of( physicalColumn ), namespaceId, "files", List.of(), adapterId ) );
        catalog.addSchemaMapping( new SchemaMapping( catalog.idBuilder.getNewMappingId(), name, MappingKind.PHYSICAL_TO_LOGICAL, null, otherTable.id,
                DataModel.RELATIONAL, DataModel.RELATIONAL, List.of( new RelCopyColumnMappingRule( column.id, null, false ) ), null, Map.of(), true ) );
        catalog.commit();
    }


    private RelMappingUpdate selection( RelMappingState state, boolean first, boolean second ) {
        return new RelMappingUpdate( adapterId, state.mapping().id(), state.revision(), state.mapping().name(), state.table().name,
                List.of( new RelMappingUpdate.ColumnUpdate( columns.get( 0 ).id, columns.get( 0 ).name, first ),
                        new RelMappingUpdate.ColumnUpdate( columns.get( 1 ).id, columns.get( 1 ).name, second ) ) );
    }


    private void assertRestored( PhysicalTable physical ) {
        catalog.updateSnapshot();
        var restored = RelMappingState.load( catalog, adapterId, original.mapping().id() );
        assertEquals( original.revision(), restored.revision() );
        assertEquals( original.mapping(), restored.mapping() );
        assertSame( physical, physicalCatalog.fromAllocation( allocationId ) );
        assertEquals( "id", physicalCatalog.getColumn( columns.get( 0 ).id, allocationId ).logicalName );
    }

}

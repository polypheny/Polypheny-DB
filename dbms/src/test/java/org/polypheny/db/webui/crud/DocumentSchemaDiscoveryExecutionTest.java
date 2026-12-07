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

package org.polypheny.db.webui.crud;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.javalin.http.Context;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.polypheny.db.PolyImplementation;
import org.polypheny.db.ResultIterator;
import org.polypheny.db.adapter.Adapter;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.algebra.logical.document.LogicalDocumentScan;
import org.polypheny.db.algebra.logical.document.LogicalDocumentSort;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.catalogs.DocAdapterCatalog;
import org.polypheny.db.catalog.entity.LogicalAdapter.AdapterType;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalCollection;
import org.polypheny.db.catalog.impl.PolyCatalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.PartitionType;
import org.polypheny.db.catalog.mapping.DocumentMappingState;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.processing.QueryProcessor;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.webui.Crud;
import org.polypheny.db.webui.models.mapping.MappingModel;


class DocumentSchemaDiscoveryExecutionTest {

    private PolyCatalog catalog;
    private DocumentMappingState state;
    private PhysicalCollection physical;
    private Adapter<?> adapter;
    private MockedStatic<AdapterManager> adapters;
    private QueryProcessor processor;
    private Transaction transaction;
    private Statement statement;
    private ResultIterator iterator;
    private Crud crud;
    private Context context;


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
        long namespace = catalog.createNamespace( "discovery", DataModel.DOCUMENT, true, false );
        var collection = catalog.getLogicalDoc( namespace ).addCollection( "customers", EntityType.SOURCE, false );
        long adapterId = catalog.createAdapter( "schema_source", "JSON", AdapterType.SOURCE, Map.of(), DeployMode.EMBEDDED );
        var adapterCatalog = new DocAdapterCatalog( adapterId );
        catalog.addStoreSnapshot( adapterCatalog );
        var allocations = catalog.getAllocDoc( namespace );
        var partition = allocations.addPartition( collection, PartitionType.NONE, null );
        var placement = allocations.addPlacement( collection, adapterId );
        var allocation = allocations.addAllocation( collection, placement.id, partition.id, adapterId );
        physical = adapterCatalog.createCollection( "physical", "customers", collection, allocation );
        catalog.updateSnapshot();
        var identity = SchemaMappingManager.createMapping( "Discovery mapping", collection.id, DataModel.DOCUMENT, List.of() );
        var mapping = new SchemaMapping( identity.id(), identity.name(), identity.kind(), null, collection.id, DataModel.DOCUMENT, DataModel.DOCUMENT,
                List.of( new DocumentCopyEntireMappingRule(), new DocumentConvertFieldMappingRule( List.of( "amount" ), List.of( "total" ), PolyType.INTEGER, null, null, null, false ) ), allocation.id, identity.excludedColumnRules(), identity.includeEmptyDocuments() );
        catalog.addSchemaMapping( mapping );
        catalog.commit();
        state = DocumentMappingState.load( catalog, mapping.id() );

        var planner = new VolcanoPlanner();
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        processor = mock( QueryProcessor.class );
        when( processor.getPlanner() ).thenReturn( planner );
        transaction = mock( Transaction.class );
        when( transaction.getTypeFactory() ).thenReturn( new JavaTypeFactoryImpl() );
        when( transaction.getSnapshot() ).thenReturn( catalog.getSnapshot() );
        when( transaction.isActive() ).thenReturn( true );
        statement = mock( Statement.class );
        when( transaction.createStatement() ).thenReturn( statement );
        when( statement.getTransaction() ).thenReturn( transaction );
        when( statement.getQueryProcessor() ).thenReturn( processor );
        adapter = mock( Adapter.class );
        when( adapter.getDocumentScan( anyLong(), any() ) ).thenAnswer( call -> LogicalDocumentScan.create( ((AlgBuilder) call.getArgument( 1 )).getCluster(), physical ) );
        var manager = mock( AdapterManager.class );
        when( manager.getAdapter( adapterId ) ).thenReturn( Optional.of( adapter ) );
        adapters = mockStatic( AdapterManager.class );
        adapters.when( AdapterManager::getInstance ).thenReturn( manager );
        iterator = mock( ResultIterator.class );
        when( iterator.getNextBatch( 3 ) ).thenReturn( List.of( List.of( PolyValue.fromJson( "{\"amount\":\"invalid number\",\"customer\":{\"name\":\"Ada\"}}" ) ) ) );
        var implementation = mock( PolyImplementation.class );
        when( implementation.execute( statement, 3 ) ).thenReturn( iterator );
        when( processor.prepareQuery( any( AlgRoot.class ), eq( true ), eq( false ) ) ).thenReturn( implementation );
        crud = mock( Crud.class );
        when( crud.getTransaction() ).thenReturn( transaction );
        context = mock( Context.class );
        when( context.status( anyInt() ) ).thenReturn( context );
        when( context.body() ).thenReturn( "{\"adapterId\":" + adapterId + ",\"mappingId\":" + mapping.id()
                + ",\"expectedRevision\":\"" + state.revision() + "\",\"sampleSize\":3}" );
    }


    @AfterEach
    void closeAdapters() {
        adapters.close();
    }


    @Test
    void samplesThePhysicalScanWithALimitAndAlwaysRollsBackWithoutChangingTheMapping() {
        var before = catalog.getSnapshot();
        new MappingCrud( crud ).discoverDocumentMappingSchema( context );
        var root = ArgumentCaptor.forClass( AlgRoot.class );
        verify( processor ).prepareQuery( root.capture(), eq( true ), eq( false ) );
        var limit = assertInstanceOf( LogicalDocumentSort.class, root.getValue().alg );
        assertEquals( 3, RexLiteral.intValue( limit.fetch ) );
        var scan = assertInstanceOf( LogicalDocumentScan.class, limit.getInput() );
        assertSame( physical, scan.getEntity() );
        verify( adapter ).getDocumentScan( eq( physical.allocationId ), any() );
        var response = ArgumentCaptor.forClass( MappingModel.DocumentSchema.class );
        verify( context ).json( response.capture() );
        assertTrue( response.getValue().fields().stream().anyMatch( field -> field.path().equals( List.of( "amount" ) ) ) );
        assertTrue( response.getValue().fields().stream().noneMatch( field -> field.path().equals( List.of( "total" ) ) ) );
        verify( iterator ).close();
        verify( transaction ).rollback( "Document schema discovery finished" );
        verify( transaction, never() ).commit();
        assertSame( before, catalog.getSnapshot() );
        assertEquals( state.revision(), DocumentMappingState.load( catalog, state.mapping().id() ).revision() );
    }


    @Test
    void closesTheCursorAndRollsBackWhenReadingTheSampleFails() {
        when( iterator.getNextBatch( 3 ) ).thenThrow( new IllegalStateException( "Source unavailable" ) );
        new MappingCrud( crud ).discoverDocumentMappingSchema( context );
        verify( context ).status( 500 );
        verify( iterator ).close();
        verify( transaction ).rollback( "Document schema discovery finished" );
        verify( transaction, never() ).commit();
    }


    @Test
    void rejectsOversizedSamplesAndStaleRequestsBeforeStartingATransaction() {
        when( context.body() ).thenReturn( "{\"adapterId\":1,\"sourceEntityId\":2,\"sampleSize\":1001}" );
        new MappingCrud( crud ).discoverDocumentMappingSchema( context );
        verify( context ).status( 400 );
        when( context.body() ).thenReturn( "{\"adapterId\":" + state.adapter().id + ",\"mappingId\":" + state.mapping().id()
                + ",\"expectedRevision\":\"stale\",\"sampleSize\":3}" );
        new MappingCrud( crud ).discoverDocumentMappingSchema( context );
        verify( context ).status( 409 );
        verify( crud, never() ).getTransaction();
    }
}

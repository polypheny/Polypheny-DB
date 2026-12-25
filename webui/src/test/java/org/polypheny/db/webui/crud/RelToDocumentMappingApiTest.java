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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import io.javalin.http.Context;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.catalogs.RelAdapterCatalog;
import org.polypheny.db.catalog.entity.LogicalAdapter.AdapterType;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.catalog.impl.PolyCatalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.catalog.logistic.PartitionType;
import org.polypheny.db.catalog.logistic.PlacementType;
import org.polypheny.db.catalog.mapping.RelToDocumentMappingState;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.webui.HttpServer;
import org.polypheny.db.webui.models.mapping.MappingModel;
import org.polypheny.db.webui.models.requests.MappingRequest.RelToDocumentCreateRequest;
import org.polypheny.db.webui.models.requests.MappingRequest.RelToDocumentDraftRequest;
import org.polypheny.db.webui.models.requests.MappingRequest.RelToDocumentUpdateRequest;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class RelToDocumentMappingApiTest {

    private PolyCatalog catalog;
    private LogicalTable table;
    private LogicalColumn amount;
    private AllocationTable source;
    private long documents;
    private final MappingCrud crud = new MappingCrud( null );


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
        long namespace = catalog.createNamespace( "source", DataModel.RELATIONAL, false, false );
        documents = catalog.createNamespace( "documents", DataModel.DOCUMENT, true, false );
        table = catalog.getLogicalRel( namespace ).addTable( "amounts", EntityType.SOURCE, false );
        var id = catalog.getLogicalRel( namespace ).addColumn( "id", table.id, 1, PolyType.INTEGER, null, null, null, null, null, false, false, null );
        amount = catalog.getLogicalRel( namespace ).addColumn( "amount", table.id, 2, PolyType.VARCHAR, null, 40, null, null, null, true, false, null );
        var scores = catalog.getLogicalRel( namespace ).addColumn( "scores", table.id, 3, PolyType.INTEGER, PolyType.ARRAY, null, null, 1, 8, true, true, null );
        long adapterId = catalog.createAdapter( "csv_source", "CSV", AdapterType.SOURCE, Map.of(), DeployMode.EMBEDDED );
        var physicals = new RelAdapterCatalog( adapterId );
        catalog.addStoreSnapshot( physicals );
        var allocations = catalog.getAllocRel( namespace );
        var placement = allocations.addPlacement( table.id, namespace, adapterId );
        source = allocations.addAllocation( adapterId, placement.id, 1, table.id );
        var columns = List.of( id, amount, scores );
        columns.forEach( column -> allocations.addColumn( placement.id, table.id, column.id, adapterId, PlacementType.AUTOMATIC, column.position ) );
        physicals.addPhysical( source, new PhysicalTable( catalog.idBuilder.getNewPhysicalId(), source.id, table.id, "raw_amounts",
                columns.stream().map( column -> new PhysicalColumn( "csv_" + column.name, table.id, source.id, adapterId, column.position - 1, column ) ).toList(),
                namespace, "files", List.of( id.id ), adapterId ) );
        catalog.updateSnapshot();
        catalog.addSchemaMapping( SchemaMappingManager.createDefaultMapping( "csv_source", "raw_amounts", table, List.of( id.id ) ) );
        catalog.commit();
    }


    @Test
    void listsPhysicalSourcesOnceAcrossAliasesWithoutCombiningAdaptersOrNamespaces() {
        registerSource( "alias_one", source.adapterId, "files", "raw_amounts" );
        registerSource( "alias_two", source.adapterId, "files", "raw_amounts" );
        registerSource( "other_namespace", source.adapterId, "other_files", "raw_amounts" );
        long otherAdapter = catalog.createAdapter( "hr_source", "JDBC", AdapterType.SOURCE, Map.of(), DeployMode.EMBEDDED );
        catalog.addStoreSnapshot( new RelAdapterCatalog( otherAdapter ) );
        registerSource( "other_adapter", otherAdapter, "files", "raw_amounts" );
        catalog.commit();
        var before = catalog.getSnapshot();
        var sources = call( crud::getRelToDocumentMappingSources, Map.of(), 200 ).path( "sources" );
        assertEquals( 3, sources.size() );
        assertEquals( source.id, sources.get( 0 ).path( "sourceAllocationId" ).asLong() );
        assertEquals( "other_files", sources.get( 1 ).at( "/physicalSource/namespaceName" ).asText() );
        assertEquals( otherAdapter, sources.get( 2 ).path( "adapterId" ).asLong() );
        assertEquals( 2, call( crud::getRelToDocumentMappingSources, Map.of( "adapterId", source.adapterId ), 200 ).path( "sources" ).size() );
        assertEquals( 1, call( crud::getRelToDocumentMappingSources, Map.of( "adapterId", otherAdapter ), 200 ).path( "sources" ).size() );
        var sharedSources = call( crud::getRelMappingSources, Map.of(), 200 ).path( "sources" );
        assertEquals( sources.size(), sharedSources.size() );
        for ( int i = 0; i < sources.size(); i++ ) {
            assertEquals( sources.get( i ).path( "adapterId" ), sharedSources.get( i ).path( "adapterId" ) );
            assertEquals( sources.get( i ).path( "sourceAllocationId" ), sharedSources.get( i ).path( "sourceAllocationId" ) );
            assertEquals( sources.get( i ).at( "/physicalSource/physicalName" ), sharedSources.get( i ).path( "logicalTableName" ) );
        }
        assertEquals( otherAdapter, sharedSources.get( 2 ).path( "adapterId" ).asLong() );
        assertSame( before, catalog.getSnapshot() );
    }


    private void registerSource( String name, long adapterId, String physicalNamespace, String physicalName ) {
        var relational = catalog.getLogicalRel( table.namespaceId );
        var alias = relational.addTable( name, EntityType.SOURCE, false );
        var column = relational.addColumn( "amount", alias.id, 1, PolyType.VARCHAR, null, 40, null, null, null, true, false, null );
        var allocations = catalog.getAllocRel( table.namespaceId );
        var placement = allocations.addPlacement( alias.id, table.namespaceId, adapterId );
        var allocation = allocations.addAllocation( adapterId, placement.id, 1, alias.id );
        allocations.addColumn( placement.id, alias.id, column.id, adapterId, PlacementType.AUTOMATIC, 1 );
        var physicals = (RelAdapterCatalog) catalog.getAdapterCatalog( adapterId ).orElseThrow();
        physicals.addPhysical( allocation, new PhysicalTable( catalog.idBuilder.getNewPhysicalId(), allocation.id, alias.id, physicalName,
                List.of( new PhysicalColumn( "csv_amount", alias.id, allocation.id, adapterId, 0, column ) ),
                table.namespaceId, physicalNamespace, List.of(), adapterId ) );
        catalog.updateSnapshot();
    }


    @Test
    void listsRelationalSourcesAndDraftsRawColumnsWithoutCatalogChanges() {
        var before = catalog.getSnapshot();
        var listed = call( crud::getRelToDocumentMappingSources, Map.of( "adapterId", source.adapterId ), 200 );
        assertEquals( 1, listed.path( "sources" ).size() );
        assertEquals( source.id, listed.at( "/sources/0/sourceAllocationId" ).asLong() );
        assertEquals( table.id, listed.at( "/sources/0/sourceEntityId" ).asLong() );
        assertEquals( "raw_amounts", listed.at( "/sources/0/physicalSource/physicalName" ).asText() );
        var draft = draft();
        assertEquals( draft, draft() );
        assertEquals( -1, draft.path( "mappingId" ).asLong() );
        assertEquals( "RELATIONAL", draft.path( "sourceModel" ).asText() );
        assertEquals( "DOCUMENT", draft.path( "targetModel" ).asText() );
        assertEquals( 3, draft.path( "sourceColumns" ).size() );
        assertEquals( 2, draft.path( "columns" ).size() );
        assertEquals( amount.id, draft.at( "/sourceColumns/1/sourceColumnId" ).asLong() );
        assertEquals( "csv_amount", draft.at( "/sourceColumns/1/physicalName" ).asText() );
        assertTrue( draft.at( "/sourceColumns/1/nullable" ).asBoolean() );
        assertTrue( draft.at( "/sourceColumns/1/copySupported" ).asBoolean() );
        assertFalse( draft.at( "/sourceColumns/2/copySupported" ).asBoolean() );
        assertTrue( draft.at( "/sourceColumns/2/targetTypeOptions" ).isEmpty() );
        assertEquals( HttpServer.mapper.valueToTree( List.of( "csv_amount" ) ), draft.at( "/columns/1/targetPath" ) );
        assertFalse( draft.has( "method" ) );
        assertFalse( draft.has( "documentRules" ) );
        assertEquals( 3, draft.path( "availableRules" ).size() );
        var conversion = java.util.stream.StreamSupport.stream( draft.path( "availableRules" ).spliterator(), false )
                .filter( rule -> rule.path( "type" ).asText().equals( "REL_TO_DOCUMENT_CONVERT_COLUMN" ) ).findFirst().orElseThrow();
        assertEquals( HttpServer.mapper.valueToTree( RelToDocumentConvertColumnMappingRule.SUPPORTED_TARGET_TYPES ), conversion.path( "supportedTargetTypes" ) );
        assertTrue( java.util.stream.StreamSupport.stream( draft.at( "/sourceColumns/1/targetTypeOptions" ).spliterator(), false )
                .anyMatch( type -> type.asText().equals( "DOCUMENT" ) ) );
        assertSame( before, catalog.getSnapshot() );
    }


    @Test
    void usesTheSamePhysicalFieldNamesAsTheRelationalEditorWhenLogicalFieldsWereRenamed() {
        catalog.runCatalogUpdate( () -> {
            catalog.getLogicalRel( table.namespaceId ).renameColumn( amount.id, "amount1" );
            catalog.getAdapterCatalog( source.adapterId ).orElseThrow().renameLogicalColumn( amount.id, "amount1" );
            catalog.commit();
        } );
        var relational = call( crud::getRelMappingDraft, Map.of( "adapterId", source.adapterId,
                "targetEntityId", table.id, "sourceAllocationId", source.id ), 200 );
        var document = draft();
        var relationalColumn = java.util.stream.StreamSupport.stream( relational.path( "columns" ).spliterator(), false )
                .filter( column -> column.path( "logicalColumnId" ).asLong() == amount.id ).findFirst().orElseThrow();
        assertEquals( "amount1", document.at( "/sourceColumns/1/logicalName" ).asText() );
        assertEquals( relationalColumn.at( "/physicalReferences/0/physicalName" ), document.at( "/sourceColumns/1/physicalName" ) );
        assertEquals( relationalColumn.path( "logicalName" ), document.at( "/columns/1/targetPath/0" ) );
        assertEquals( "csv_amount", document.at( "/columns/1/targetPath/0" ).asText() );
        assertEquals( amount.id, document.at( "/columns/1/sourceColumnId" ).asLong() );
        var physical = catalog.getAdapterCatalog( source.adapterId ).orElseThrow()
                .getPhysicalsFromAllocs( source.id ).get( 0 ).unwrapOrThrow( PhysicalTable.class );
        assertEquals( "amount1", physical.columns.stream().filter( column -> column.id == amount.id ).findFirst().orElseThrow().logicalName );
    }


    @Test
    void dispatchesSavedDetailsAndSharedListsByModelPair() {
        var collection = catalog.getLogicalDoc( documents ).addCollection( "totals", EntityType.SOURCE, false );
        var allocations = catalog.getAllocDoc( documents );
        var partition = allocations.addPartition( collection, PartitionType.NONE, null );
        var placement = allocations.addPlacement( collection, source.adapterId );
        allocations.addAllocation( collection, placement.id, partition.id, source.adapterId );
        catalog.updateSnapshot();
        var mapping = new SchemaMapping( catalog.idBuilder.getNewMappingId(), "Totals", MappingKind.PHYSICAL_TO_LOGICAL, null, collection.id,
                DataModel.RELATIONAL, DataModel.DOCUMENT, List.of( new RelToDocumentCopyColumnMappingRule( amount.id, List.of( "payment", "amount" ), null ) ),
                source.id, Map.of(), true );
        catalog.addSchemaMapping( mapping );
        catalog.commit();
        var detail = call( crud::getMapping, Map.of( "mappingId", mapping.id() ), 200 );
        assertEquals( HttpServer.mapper.valueToTree( MappingModel.RelToDocumentDetail.from( RelToDocumentMappingState.load( catalog, mapping.id() ) ) ), detail );
        assertEquals( detail, call( crud::getAdapterMapping, Map.of( "adapterId", source.adapterId, "mappingId", mapping.id() ), 200 ) );
        assertEquals( "MISSING", call( crud::getAdapterMapping, Map.of( "adapterId", -1, "mappingId", mapping.id() ), 404 ).path( "code" ).asText() );
        var overview = call( crud::getMappings, Map.of( "targetEntityId", collection.id ), 200 );
        assertEquals( "RELATIONAL", overview.at( "/mappings/0/sourceModel" ).asText() );
        assertEquals( "DOCUMENT", overview.at( "/mappings/0/targetModel" ).asText() );
        assertTrue( overview.at( "/mappings/0/removesTarget" ).asBoolean() );
        var grouped = call( crud::getAdapterMappings, Map.of( "adapterIds", List.of( source.adapterId ) ), 200 );
        assertEquals( 2, grouped.at( "/adapters/0/mappings" ).size() );
        assertTrue( call( crud::getDocumentMappingSources, Map.of(), 200 ).path( "sources" ).isEmpty() );
    }


    @Test
    void parsesCopyConversionExclusionAndScalarConstants() throws Exception {
        var request = MappingCrud.parseRequest( """
                {"adapterId":1,"sourceAllocationId":2,"targetNamespaceId":3,"expectedRevision":"draft",
                 "mappingName":"Totals","logicalCollectionName":"totals","columns":[
                 {"sourceColumnId":4,"targetPath":["original"]},
                 {"sourceColumnId":4,"targetPath":["payment","total"],"targetType":"DECIMAL","precision":12,"scale":2,"defaultValue":0},
                 {"sourceColumnId":5,"targetPath":[],"excluded":true}],
                 "constants":[{"targetPath":["empty"],"value":null},{"targetPath":["origin"],"value":"CRM"}]}
                """, RelToDocumentCreateRequest.class );
        var command = request.toCommand();
        assertEquals( -1, command.mappingId() );
        var rules = command.toMappingRules();
        assertEquals( 4, rules.size() );
        assertInstanceOf( RelToDocumentCopyColumnMappingRule.class, rules.get( 0 ) );
        assertInstanceOf( RelToDocumentConvertColumnMappingRule.class, rules.get( 1 ) );
        for ( int i = 0; i < command.columns().size(); i++ ) {
            var field = command.columns().get( i );
            var json = HttpServer.mapper.valueToTree( MappingModel.RelToDocumentColumn.from( field ) );
            assertEquals( field, HttpServer.mapper.treeToValue( json, MappingModel.RelToDocumentColumn.class ).toCommand( i ) );
        }
        for ( int i = 0; i < command.constants().size(); i++ ) {
            var constant = command.constants().get( i );
            var json = HttpServer.mapper.valueToTree( MappingModel.DocumentConstant.from( constant ) );
            assertTrue( json.has( "value" ) );
            assertEquals( constant, HttpServer.mapper.treeToValue( json, MappingModel.DocumentConstant.class ).toCommand( i ) );
        }
    }


    @Test
    void requiresSourceNamespaceRevisionAndCompleteRuleLists() {
        String body = """
                {"adapterId":1,"sourceAllocationId":2,"targetNamespaceId":3,"expectedRevision":"draft",
                 "mappingName":"Totals","logicalCollectionName":"totals","columns":[],"constants":[]}
                """;
        for ( String field : List.of( "\"adapterId\":1,", "\"sourceAllocationId\":2,", "\"targetNamespaceId\":3,", "\"expectedRevision\":\"draft\",",
                "\"mappingName\":\"Totals\",", "\"logicalCollectionName\":\"totals\",", "\"columns\":[],", ",\"constants\":[]" ) ) {
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( body.replace( field, "" ), RelToDocumentCreateRequest.class ), field );
        }
        assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( body.replace( "\"sourceAllocationId\":2", "\"sourceAllocationId\":2.5" ), RelToDocumentCreateRequest.class ) );
        assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( "{\"adapterId\":1,\"sourceAllocationId\":2}", RelToDocumentDraftRequest.class ) );
    }


    @Test
    void updatesRetainTheSavedSourceAndRejectMethodConfiguration() {
        String body = """
                {"adapterId":1,"mappingId":2,"expectedRevision":"saved","mappingName":"Totals",
                 "logicalCollectionName":"totals","columns":[],"constants":[]%s}
                """;
        var update = MappingCrud.parseRequest( body.formatted( "" ), RelToDocumentUpdateRequest.class ).toCommand( source.id );
        assertEquals( source.id, update.sourceAllocationId() );
        assertTrue( update.toMappingRules().isEmpty() );
        for ( String extra : List.of( ",\"sourceAllocationId\":3", ",\"sourceEntityId\":3", ",\"method\":\"ROW\"", ",\"includeEmptyDocuments\":false",
                ",\"documentRules\":{}", ",\"existingTargetEntityId\":3" ) ) {
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( body.formatted( extra ), RelToDocumentUpdateRequest.class ), extra );
        }
    }


    @Test
    void rejectsMalformedPathsNonScalarValuesAndCopyConversionSettings() {
        String body = """
                {"adapterId":1,"mappingId":2,"expectedRevision":"saved","mappingName":"Totals",
                 "logicalCollectionName":"totals","columns":[%s],"constants":%s}
                """;
        for ( String column : List.of(
                "{\"sourceColumnId\":4,\"targetPath\":[null]}",
                "{\"sourceColumnId\":4,\"targetPath\":[\"a.b\"]}",
                "{\"sourceColumnId\":4,\"targetPath\":[\"x\"],\"precision\":12}",
                "{\"sourceColumnId\":4,\"targetPath\":[\"x\"],\"errorAsDefault\":true}",
                "{\"sourceColumnId\":4,\"targetPath\":[\"x\"],\"targetType\":\"INTEGER\",\"defaultValue\":{}}",
                "{\"sourceColumnId\":4,\"targetPath\":[\"x\"],\"targetType\":\"INTEGER\",\"defaultValue\":0,\"errorAsDefault\":true}" ) ) {
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( body.formatted( column, "[]" ), RelToDocumentUpdateRequest.class ).toCommand( source.id ).toMappingRules() );
        }
        for ( String constant : List.of( "{\"targetPath\":[\"x\"]}", "{\"targetPath\":[\"x\"],\"value\":{}}",
                "{\"targetPath\":[null],\"value\":1}", "{\"targetPath\":[\"x\"],\"value\":[]}" ) ) {
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( body.formatted( "", "[" + constant + "]" ), RelToDocumentUpdateRequest.class ).toCommand( source.id ).toMappingRules() );
        }
    }


    private JsonNode draft() {
        return call( crud::getRelToDocumentMappingDraft, Map.of( "adapterId", source.adapterId, "sourceAllocationId", source.id, "targetNamespaceId", documents ), 200 );
    }


    @Test
    void exposesPhysicalPrimaryKeysAndPersistsCopyNullDefaults() {
        var detail = draft();
        assertTrue( detail.at( "/sourceColumns/0/primary" ).asBoolean() );
        assertFalse( detail.at( "/sourceColumns/1/primary" ).asBoolean() );
        for ( String value : List.of( "null", "false", "0", "\"unknown\"" ) ) {
            var request = MappingCrud.parseRequest( """
                    {"adapterId":1,"mappingId":2,"expectedRevision":"saved","mappingName":"Totals",
                     "logicalCollectionName":"totals","columns":[{"sourceColumnId":4,"targetPath":["x"],"defaultValue":%s}],"constants":[]}
                    """.formatted( value ), RelToDocumentUpdateRequest.class );
            var command = request.toCommand( source.id );
            var rules = command.toMappingRules();
            var copy = assertInstanceOf( RelToDocumentCopyColumnMappingRule.class, rules.get( 0 ) );
            assertEquals( command.columns().get( 0 ).defaultValue(), copy.defaultValue() );
            assertEquals( command.columns(), org.polypheny.db.ddl.RelToDocumentMappingUpdate.columnsFrom( rules ) );
            var json = HttpServer.mapper.valueToTree( MappingModel.RelToDocumentColumn.from( command.columns().get( 0 ) ) );
            assertTrue( json.has( "defaultValue" ) );
            assertEquals( value, json.path( "defaultValue" ).toString() );
        }
    }


    @Test
    void conversionChecksRejectCopyRulesAndStaleRevisionsBeforeReadingData() {
        var detail = draft();
        var body = new java.util.HashMap<String, Object>();
        body.put( "adapterId", source.adapterId );
        body.put( "sourceAllocationId", source.id );
        body.put( "targetNamespaceId", documents );
        body.put( "expectedRevision", detail.path( "revision" ).asText() );
        body.put( "column", Map.of( "sourceColumnId", amount.id, "targetPath", List.of( "total" ) ) );
        call( crud::validateRelToDocumentMappingConversion, body, 400 );
        body.put( "column", Map.of( "sourceColumnId", amount.id, "targetPath", List.of( "total" ), "targetType", "INTEGER" ) );
        body.put( "expectedRevision", "stale" );
        assertEquals( "REVISION", call( crud::validateRelToDocumentMappingConversion, body, 409 ).path( "code" ).asText() );
        body.put( "expectedRevision", detail.path( "revision" ).asText() );
        body.put( "mappingId", 1 );
        call( crud::validateRelToDocumentMappingConversion, body, 400 );
    }


    private JsonNode call( Consumer<Context> handler, Object body, int expectedStatus ) {
        var status = new AtomicInteger( 200 );
        var result = new AtomicReference<Object>();
        var context = (Context) Proxy.newProxyInstance( Context.class.getClassLoader(), new Class[]{ Context.class }, ( proxy, method, args ) -> {
            switch ( method.getName() ) {
                case "body" -> { return HttpServer.mapper.writeValueAsString( body ); }
                case "status" -> status.set( (Integer) args[0] );
                case "json" -> result.set( args[0] );
                default -> throw new UnsupportedOperationException( method.getName() );
            }
            return proxy;
        } );
        handler.accept( context );
        assertEquals( expectedStatus, status.get(), () -> String.valueOf( result.get() ) );
        return HttpServer.mapper.valueToTree( result.get() );
    }
}


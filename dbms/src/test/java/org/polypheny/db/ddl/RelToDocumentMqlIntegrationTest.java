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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.polypheny.db.ddl.DocumentMappingIntegrationTest.execute;
import static org.polypheny.db.ddl.DocumentMappingIntegrationTest.query;
import static org.polypheny.db.ddl.DocumentMappingIntegrationTest.post;
import static org.polypheny.db.ddl.DocumentMappingIntegrationTest.request;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.polypheny.db.TestHelper;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.logical.LogicalCollection;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RuleFieldsAccessor;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.mapping.RelToDocumentMappingState;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.webui.HttpServer;


@Tag("adapter")
class RelToDocumentMqlIntegrationTest {

    @BeforeAll
    static void startDatabase() throws Exception {
        DocumentMappingIntegrationTest.startDatabase();
    }


    @Test
    void apiPreviewsUnsavedRulesAndSavesTheSameDocuments( @TempDir Path directory ) throws Exception {
        try ( var fixture = Fixture.create( directory ) ) {
            var source = post( "/getRelToDocumentMappingSources", Map.of( "adapterId", fixture.source.adapterId ) ).path( "sources" );
            assertEquals( 1, source.size() );
            assertEquals( fixture.source.id, source.get( 0 ).path( "sourceAllocationId" ).asLong() );
            var draft = fixture.draft();
            var columns = fixture.columnIds();
            var body = fixture.createBody( draft, List.of(
                    Map.of( "sourceColumnId", columns.get( "name" ), "targetPath", List.of( "person", "name" ) ),
                    Map.of( "sourceColumnId", columns.get( "amount" ), "targetPath", List.of( "payment", "total" ),
                            "targetType", "BIGINT", "defaultValue", "failure" ) ),
                    List.of( Map.of( "targetPath", List.of( "origin" ), "value", "CRM" ) ) );
            var before = Catalog.snapshot();
            var ids = metadataIds();
            var physicals = Catalog.getInstance().getAdapterCatalog( fixture.source.adapterId ).orElseThrow();
            var physical = physicals.getPhysicalsFromAllocs( fixture.source.id );
            var preview = post( "/previewCreateRelToDocumentMapping", body );
            assertEquals( 3, preview.path( "data" ).size() );
            assertEquals( 10, readDocuments( preview ).get( 0 ).at( "/payment/total" ).asLong() );
            assertEquals( "failure", readDocuments( preview ).get( 2 ).at( "/payment/total" ).asText() );
            assertEquals( preview, post( "/previewCreateRelToDocumentMapping", body ) );
            assertSame( before, Catalog.snapshot() );
            assertEquals( ids, metadataIds() );
            assertEquals( physical, physicals.getPhysicalsFromAllocs( fixture.source.id ) );
            var created = post( "/createRelToDocumentMapping", body );
            long mappingId = created.path( "mappingId" ).asLong();
            long targetId = created.path( "targetEntityId" ).asLong();
            assertEquals( "RELATIONAL", created.path( "sourceModel" ).asText() );
            assertEquals( "DOCUMENT", created.path( "targetModel" ).asText() );
            assertEquals( created, post( "/getMapping", Map.of( "mappingId", mappingId ) ) );
            assertEquals( readDocuments( preview ), documents( "db.people.find({})", fixture.namespace ) );
            assertEquals( 1, physicals.allocations.size() );
            assertFalse( physicals.allocations.containsKey( Catalog.snapshot().alloc().getFromLogical( targetId ).get( 0 ).id ) );

            body.remove( "sourceAllocationId" );
            body.put( "mappingId", mappingId );
            body.put( "expectedRevision", created.path( "revision" ).asText() );
            body.put( "columns", List.of( Map.of( "sourceColumnId", columns.get( "age" ), "targetPath", List.of( "age" ) ) ) );
            var changedPreview = post( "/previewRelToDocumentMapping", body );
            assertEquals( created, post( "/getMapping", Map.of( "mappingId", mappingId ) ) );
            var updated = post( "/updateRelToDocumentMapping", body );
            assertEquals( readDocuments( changedPreview ), documents( "db.people.find({})", fixture.namespace ) );
            assertTrue( readDocuments( changedPreview ).get( 2 ).path( "age" ).isNull() );
            assertEquals( targetId, updated.path( "targetEntityId" ).asLong() );
            assertEquals( 409, request( "/previewRelToDocumentMapping", body ).getStatus() );
            assertEquals( 409, request( "/updateRelToDocumentMapping", body ).getStatus() );
            assertEquals( updated, post( "/getAdapterMapping", Map.of( "adapterId", fixture.source.adapterId, "mappingId", mappingId ) ) );
            var overview = post( "/getMappings", Map.of( "targetEntityId", targetId ) );
            assertEquals( "RELATIONAL", overview.at( "/mappings/0/sourceModel" ).asText() );
            assertEquals( "DOCUMENT", overview.at( "/mappings/0/targetModel" ).asText() );
            assertTrue( post( "/removeMapping", Map.of( "mappingId", mappingId, "expectedRevision", updated.path( "revision" ).asText() ) ).path( "removed" ).asBoolean() );
            assertTrue( Catalog.snapshot().doc().getCollection( targetId ).isEmpty() );
            assertTrue( Catalog.snapshot().rel().getTable( fixture.source.logicalId ).isPresent() );
            assertEquals( fixture.contents, Files.readString( fixture.file ) );
        }
    }


    @Test
    void previewsEmptyAndConstantDocumentsAndClosesFailedPreviews( @TempDir Path directory ) throws Exception {
        try ( var fixture = Fixture.create( directory ) ) {
            var draft = fixture.draft();
            var body = fixture.createBody( draft, List.of(), List.of() );
            var before = Catalog.snapshot();
            var ids = metadataIds();
            assertEquals( List.of( HttpServer.mapper.readTree( "{}" ), HttpServer.mapper.readTree( "{}" ), HttpServer.mapper.readTree( "{}" ) ),
                    readDocuments( post( "/previewCreateRelToDocumentMapping", body ) ) );
            body.put( "constants", List.of( Map.of( "targetPath", List.of( "empty" ), "value", HttpServer.mapper.nullNode() ) ) );
            var constants = readDocuments( post( "/previewCreateRelToDocumentMapping", body ) );
            assertEquals( 3, constants.size() );
            assertTrue( constants.stream().allMatch( document -> document.path( "empty" ).isNull() ) );
            body.put( "constants", List.of() );
            body.put( "columns", List.of( Map.of( "sourceColumnId", fixture.columnIds().get( "amount" ), "targetPath", List.of( "total" ), "targetType", "INTEGER" ) ) );
            var failed = request( "/previewCreateRelToDocumentMapping", body );
            assertEquals( 500, failed.getStatus(), failed.getBody() );
            assertEquals( "EXECUTION", HttpServer.mapper.readTree( failed.getBody() ).path( "code" ).asText() );
            body.put( "columns", List.of( Map.of( "sourceColumnId", fixture.columnIds().get( "amount" ), "targetPath", List.of( "total" ), "targetType", "INTEGER", "defaultValue", 0 ) ) );
            assertEquals( 3, post( "/previewCreateRelToDocumentMapping", body ).path( "data" ).size() );
            body.put( "columns", List.of( Map.of( "sourceColumnId", fixture.columnIds().get( "amount" ), "targetPath", List.of( "bad.path" ) ) ) );
            var invalid = request( "/previewCreateRelToDocumentMapping", body );
            assertEquals( 400, invalid.getStatus(), invalid.getBody() );
            assertTrue( HttpServer.mapper.readTree( invalid.getBody() ).path( "fieldErrors" ).has( "rules.0.targetPath" ) );
            assertSame( before, Catalog.snapshot() );
            assertEquals( ids, metadataIds() );
        }
    }


    @Test
    void previewLimitsRelationalInputBeforeEvaluatingRules( @TempDir Path directory ) throws Exception {
        String contents = "name:string,age:int,city:string,amount:string,secret:string\n"
                + "Ada,42,London,10,hidden\n".repeat( 100 ) + "Bob,40,Paris,invalid,hidden\n";
        try ( var fixture = Fixture.create( directory, contents ) ) {
            var draft = fixture.draft();
            var body = fixture.createBody( draft, List.of( Map.of( "sourceColumnId", fixture.columnIds().get( "amount" ),
                    "targetPath", List.of( "total" ), "targetType", "INTEGER" ) ), List.of() );
            var preview = readDocuments( post( "/previewCreateRelToDocumentMapping", body ) );
            assertEquals( 100, preview.size() );
            assertTrue( preview.stream().allMatch( document -> document.path( "total" ).asInt() == 10 ) );
        }
    }


    private static List<Long> metadataIds() {
        var ids = org.polypheny.db.catalog.IdBuilder.getInstance();
        return List.of( ids.entityId.get(), ids.physicalId.get(), ids.allocId.get(), ids.fieldId.get(), ids.partitionId.get(), ids.placementId.get() );
    }


    private static List<JsonNode> readDocuments( JsonNode result ) throws Exception {
        List<JsonNode> documents = new ArrayList<>();
        for ( var value : result.path( "data" ) ) {
            documents.add( HttpServer.mapper.readTree( value.asText() ) );
        }
        return documents;
    }


    @Test
    void queriesNamedMappedCollectionWithExistingMqlAndRejectsWrites( @TempDir Path directory ) throws Exception {
        try ( var fixture = Fixture.create( directory ) ) {
            var columns = Catalog.snapshot().rel().getColumns( fixture.source.logicalId ).stream()
                    .collect( java.util.stream.Collectors.toMap( column -> column.name, column -> column.id ) );
            var sourceMapping = Catalog.snapshot().mappings().getMappingsForLogicalEntity( fixture.source.logicalId ).get( 0 );
            var sourceRules = sourceMapping.rules().stream()
                    .filter( rule -> !columns.get( "amount" ).equals( RuleFieldsAccessor.getTargetLogicalColumnId( rule ) ) ).toList();
            Catalog.getInstance().updateSchemaMapping( new SchemaMapping( sourceMapping.id(), sourceMapping.name(), sourceMapping.kind(), null,
                    sourceMapping.targetEntityId(), sourceMapping.sourceModel(), sourceMapping.targetModel(), sourceRules,
                    sourceMapping.sourceAllocationId(), Map.of(), true ) );
            Catalog.getInstance().commit();
            assertTrue( Catalog.snapshot().rel().getColumns( fixture.source.logicalId ).stream().noneMatch( column -> column.id == columns.get( "amount" ) ) );
            var collection = fixture.addTarget( "people", List.of(
                    new RelToDocumentCopyColumnMappingRule( columns.get( "name" ), List.of( "profile", "name" ), null ),
                    new RelToDocumentCopyColumnMappingRule( columns.get( "age" ), List.of( "age" ), null ),
                    new RelToDocumentCopyColumnMappingRule( columns.get( "city" ), List.of( "location", "city" ), null ),
                    new RelToDocumentConvertColumnMappingRule( columns.get( "amount" ), List.of( "total" ), PolyType.INTEGER,
                            null, null, PolyInteger.of( 0 ), false ),
                    new DocumentConstantMappingRule( List.of( "origin" ), PolyString.of( "CRM" ) ) ) );

            var documents = documents( "db.people.find({})", fixture.namespace );
            assertEquals( 3, documents.size() );
            assertEquals( documents.get( 0 ), documents.get( 1 ) );
            assertEquals( HttpServer.mapper.readTree( """
                    {"profile":{"name":"Ada"},"age":42,"location":{"city":"London"},"total":10,"origin":"CRM"}
                    """ ), documents.get( 0 ) );
            assertTrue( documents.get( 2 ).get( "age" ).isNull() );
            assertEquals( 0, documents.get( 2 ).get( "total" ).asInt() );
            documents.forEach( document -> {
                assertFalse( document.has( "secret" ) );
                assertFalse( document.has( "_id" ) );
                assertFalse( document.has( "name" ) );
            } );
            assertEquals( 2, documents( "db.people.find({'location.city':'London',total:{$gte:10}})", fixture.namespace ).size() );
            var projected = HttpServer.mapper.readTree( """
                    {"profile":{"name":"Ada"}}
                    """ );
            assertEquals( List.of( projected, projected ),
                    documents( "db.people.find({'location.city':'London'},{'profile.name':1})", fixture.namespace ) );
            var grouped = documents( "db.people.aggregate([{$group:{_id:'$location.city',total:{$sum:'$total'}}}])", fixture.namespace );
            assertEquals( Map.of( "London", 20, "Paris", 0 ), grouped.stream().collect(
                    java.util.stream.Collectors.toMap( value -> value.get( "_id" ).asText(), value -> value.get( "total" ).asInt() ) ) );

            var adapter = Catalog.getInstance().getAdapterCatalog( fixture.source.adapterId ).orElseThrow();
            var routing = Catalog.snapshot().alloc().getFromLogical( collection.id ).get( 0 );
            assertFalse( adapter.allocations.containsKey( routing.id ) );
            assertFalse( adapter.allocToPhysicals.containsKey( routing.id ) );
            assertTrue( adapter.allocations.containsKey( fixture.source.id ) );

            for ( String write : List.of( "db.people.insert({name:'Eve'})", "db.people.update({},{$set:{total:1}})", "db.people.deleteMany({})" ) ) {
                var result = DocumentMappingIntegrationTest.queryResult( write, fixture.namespace );
                assertNotNull( result.error, write );
                assertTrue( result.error.toLowerCase().contains( "source" ) || result.error.toLowerCase().contains( "read-only" ), result.error );
            }
            assertEquals( documents, documents( "db.people.find({})", fixture.namespace ) );
            assertEquals( fixture.contents, Files.readString( fixture.file ) );
        }
    }


    @Test
    void parsesJsonInPreviewAndQueriesNestedConvertedFieldsWithMql( @TempDir Path directory ) throws Exception {
        String contents = """
                name:string,address:string
                Ada,"{""city"":""Zurich"",""zip"":""8001""}"
                Bob,invalid
                Eve,{}
                """;
        try ( var fixture = Fixture.create( directory, contents ) ) {
            var draft = fixture.draft();
            var ids = fixture.columnIds();
            var conversion = Map.of( "sourceColumnId", ids.get( "address" ), "targetPath", List.of( "address" ),
                    "targetType", "DOCUMENT", "defaultValue", "{\"city\":\"unknown\"}" );
            var body = fixture.createBody( draft, List.of(
                    Map.of( "sourceColumnId", ids.get( "name" ), "targetPath", List.of( "name" ) ), conversion ), List.of() );
            var preview = readDocuments( post( "/previewCreateRelToDocumentMapping", body ) );
            assertEquals( HttpServer.mapper.readTree( "{\"name\":\"Ada\",\"address\":{\"city\":\"Zurich\",\"zip\":\"8001\"}}" ), preview.get( 0 ) );
            assertEquals( "{\"city\":\"unknown\"}", preview.get( 1 ).path( "address" ).asText() );
            assertTrue( preview.get( 2 ).path( "address" ).isObject() );
            var created = post( "/createRelToDocumentMapping", body );
            assertEquals( "DOCUMENT", created.at( "/columns/1/targetType" ).asText() );
            assertEquals( "{\"city\":\"unknown\"}", created.at( "/columns/1/defaultValue" ).asText() );
            assertEquals( preview, documents( "db.people.find({})", fixture.namespace ) );
            assertEquals( List.of( preview.get( 0 ) ), documents( "db.people.find({'address.city':'Zurich'})", fixture.namespace ) );
            assertEquals( List.of( HttpServer.mapper.readTree( "{\"address\":{\"zip\":\"8001\"}}" ) ),
                    documents( "db.people.find({'address.city':'Zurich'},{'address.zip':1})", fixture.namespace ) );
        }
    }


    @Test
    void preservesRowsForEmptyAndConstantOnlyOutputs( @TempDir Path directory ) throws Exception {
        try ( var fixture = Fixture.create( directory ) ) {
            fixture.addTarget( "empty_documents", List.of() );
            fixture.addTarget( "constants", List.of( new DocumentConstantMappingRule( List.of( "origin" ), PolyString.of( "CRM" ) ) ) );
            var empty = documents( "db.empty_documents.find({})", fixture.namespace );
            assertEquals( 3, empty.size() );
            empty.forEach( document -> assertEquals( HttpServer.mapper.createObjectNode(), document ) );
            var constants = documents( "db.constants.find({})", fixture.namespace );
            assertEquals( 3, constants.size() );
            constants.forEach( document -> assertEquals( "CRM", document.get( "origin" ).asText() ) );
        }
    }


    @Test
    void updatesMovesAndRemovesSavedTargetsThroughDdl( @TempDir Path directory ) throws Exception {
        try ( var fixture = Fixture.create( directory ) ) {
            var target = fixture.addTarget( "people", List.of( new DocumentConstantMappingRule( List.of( "version" ), PolyString.of( "before" ) ) ) );
            assertEquals( "before", documents( "db.people.find({})", fixture.namespace ).get( 0 ).get( "version" ).asText() );
            var mapping = Catalog.snapshot().mappings().getMappingsForLogicalEntity( target.id ).get( 0 );
            var state = RelToDocumentMappingState.load( Catalog.getInstance(), mapping.id() );
            String movedNamespace = fixture.namespace + "moved";
            long movedNamespaceId = Catalog.getInstance().createNamespace( movedNamespace, DataModel.DOCUMENT, true, false );
            Catalog.getInstance().commit();
            try {
                var command = new RelToDocumentMappingUpdate( fixture.source.adapterId, mapping.id(), state.revision(), mapping.name(), "renamed",
                        movedNamespaceId, fixture.source.id, List.of(), List.of( new DocumentConstantMappingRule( List.of( "version" ), PolyString.of( "after" ) ) ) );
                var transaction = TestHelper.getInstance().getTransaction();
                var moved = DdlManager.getInstance().updateRelToDocumentMapping( command, transaction.createStatement() );
                var output = documents( "db.renamed.find({})", movedNamespace );
                assertEquals( 3, output.size() );
                output.forEach( document -> assertEquals( "after", document.get( "version" ).asText() ) );
                assertEquals( target.id, moved.collection().id );
                transaction = TestHelper.getInstance().getTransaction();
                DdlManager.getInstance().removeMapping( moved.mapping().id(), moved.revision(), transaction.createStatement() );
                assertTrue( Catalog.snapshot().doc().getCollection( target.id ).isEmpty() );
                assertTrue( Catalog.snapshot().rel().getTable( fixture.source.logicalId ).isPresent() );
                assertEquals( fixture.contents, Files.readString( fixture.file ) );
            } finally {
                Catalog.getInstance().dropNamespace( movedNamespaceId );
                Catalog.getInstance().commit();
            }
        }
    }


    @Test
    void adapterRemovalCleansDerivedTargetsAndPreservesTheExternalFile( @TempDir Path directory ) throws Exception {
        try ( var fixture = Fixture.create( directory ) ) {
            var target = fixture.addTarget( "people", List.of() );
            execute( "ALTER ADAPTERS DROP \"" + fixture.adapterName + "\"" );
            assertTrue( Catalog.snapshot().doc().getCollection( target.id ).isEmpty() );
            assertTrue( Catalog.snapshot().alloc().getFromLogical( target.id ).isEmpty() );
            assertTrue( Catalog.snapshot().rel().getTable( fixture.source.logicalId ).isEmpty() );
            assertEquals( fixture.contents, Files.readString( fixture.file ) );
        }
    }


    private static List<JsonNode> documents( String mql, String namespace ) throws Exception {
        var documents = new ArrayList<JsonNode>();
        for ( String value : query( mql, namespace ).data ) {
            documents.add( HttpServer.mapper.readTree( value ) );
        }
        return documents;
    }


    private record Fixture( String adapterName, String namespace, long namespaceId, AllocationEntity source, Path file, String contents ) implements AutoCloseable {

        static Fixture create( Path directory ) throws Exception {
            return create( directory, "name:string,age:int,city:string,amount:string,secret:string\nAda,42,London,10,hidden\nAda,42,London,10,hidden\nBob,,Paris,invalid,hidden\n" );
        }


        static Fixture create( Path directory, String contents ) throws Exception {
            String suffix = UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
            String adapterName = "reldoc" + suffix;
            String tableName = "people" + suffix;
            Path file = directory.resolve( tableName + ".csv" );
            Files.writeString( file, contents );
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", directory.toString(),
                    "directory", directory.toString(), "maxStringLength", "40" ) );
            execute( "ALTER ADAPTERS ADD \"" + adapterName + "\" USING 'CSV' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            var table = Catalog.snapshot().rel().getTable( Catalog.DEFAULT_NAMESPACE_NAME, tableName ).orElseThrow();
            var source = Catalog.snapshot().alloc().getFromLogical( table.id ).get( 0 );
            String namespace = "documents" + suffix;
            long namespaceId = Catalog.getInstance().createNamespace( namespace, DataModel.DOCUMENT, true, false );
            Catalog.getInstance().commit();
            return new Fixture( adapterName, namespace, namespaceId, source, file, contents );
        }


        JsonNode draft() throws Exception {
            return post( "/getRelToDocumentMappingDraft", Map.of( "adapterId", source.adapterId, "sourceAllocationId", source.id, "targetNamespaceId", namespaceId ) );
        }


        Map<String, Long> columnIds() {
            return RelToDocumentMappingState.draft( Catalog.getInstance(), source.adapterId, source.id, namespaceId ).sourceColumns().stream()
                    .collect( java.util.stream.Collectors.toMap( column -> column.logicalName, column -> column.id ) );
        }


        Map<String, Object> createBody( JsonNode draft, List<?> columns, List<?> constants ) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put( "adapterId", source.adapterId );
            body.put( "sourceAllocationId", source.id );
            body.put( "targetNamespaceId", namespaceId );
            body.put( "expectedRevision", draft.path( "revision" ).asText() );
            body.put( "mappingName", namespace + "_people" );
            body.put( "logicalCollectionName", "people" );
            body.put( "columns", columns );
            body.put( "constants", constants );
            return body;
        }


        LogicalCollection addTarget( String name, List<MappingRule> rules ) {
            var catalog = Catalog.getInstance();
            var draft = RelToDocumentMappingState.draft( catalog, source.adapterId, source.id, namespaceId );
            var command = new RelToDocumentMappingUpdate( source.adapterId, -1, draft.revision(), namespace + "_" + name, name,
                    namespaceId, source.id, RelToDocumentMappingUpdate.columnsFrom( rules ), RelToDocumentMappingUpdate.constantsFrom( rules ) );
            var transaction = TestHelper.getInstance().getTransaction();
            try {
                return DdlManager.getInstance().createRelToDocumentMapping( command, transaction.createStatement() ).collection();
            } finally {
                if ( transaction.isActive() ) {
                    transaction.rollback( "Mapping integration cleanup" );
                }
            }
        }


        @Override
        public void close() throws Exception {
            Catalog.getInstance().dropNamespace( namespaceId );
            Catalog.getInstance().commit();
            if ( Catalog.snapshot().getAdapter( adapterName ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapterName + "\"" );
            }
        }
    }

}

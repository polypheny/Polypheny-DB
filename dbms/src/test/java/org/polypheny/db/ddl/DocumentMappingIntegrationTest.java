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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import kong.unirest.HttpResponse;
import kong.unirest.Unirest;
import java.nio.file.Files;
import java.nio.file.Path;
import java.net.ServerSocket;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.polypheny.db.PolyphenyDb;
import org.polypheny.db.TestHelper;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.config.ConfigManager;
import org.polypheny.db.webui.HttpServer;
import org.polypheny.db.webui.models.results.DocResult;


@Tag("adapter")
class DocumentMappingIntegrationTest {

    private static int jdbcPort = 20590;
    private static int queryPort = 13137;

    @BeforeAll
    static void startDatabase() throws Exception {
        Runnable interfaceSetup = null;
        if ( Boolean.getBoolean( "polypheny.test.isolateDocumentMappingPorts" ) ) {
            int webPort = availablePort();
            do {
                jdbcPort = availablePort();
            } while ( jdbcPort == webPort );
            do {
                queryPort = availablePort();
            } while ( queryPort == webPort || queryPort == jdbcPort );
            var configFile = ConfigManager.class.getDeclaredField( "configFile" );
            configFile.setAccessible( true );
            configFile.set( null, Class.forName( "com.typesafe.config.ConfigFactory" ).getMethod( "parseString", String.class )
                    .invoke( null, "\"runtime/webuiServerPort\"=" + webPort ) );
            var externalConfig = ConfigManager.class.getDeclaredField( "usesExternalConfigFile" );
            externalConfig.setAccessible( true );
            externalConfig.setBoolean( null, true );
            interfaceSetup = () -> {
                Catalog.getInstance().createQueryInterface( "mapping_test_prism", "Prism Interface (Plain transport)", Map.of( "port", Integer.toString( jdbcPort ) ) );
                Catalog.getInstance().createQueryInterface( "mapping_test_http", "HTTP Interface",
                        Map.of( "port", Integer.toString( queryPort ), "maxUploadSizeMb", "10000" ) );
            };
            Catalog.afterInit( interfaceSetup );
        }
        boolean noDocker = PolyphenyDb.noAutoDocker;
        try {
            PolyphenyDb.noAutoDocker = true;
            TestHelper.getInstance();
        } finally {
            PolyphenyDb.noAutoDocker = noDocker;
            if ( interfaceSetup != null ) {
                var callbacks = Catalog.class.getDeclaredField( "afterInit" );
                callbacks.setAccessible( true );
                ((List<?>) callbacks.get( null )).remove( interfaceSetup );
            }
        }
    }


    private static int availablePort() throws Exception {
        try ( var socket = new ServerSocket( 0 ) ) {
            return socket.getLocalPort();
        }
    }


    @Test
    void managesAndQueriesAlternativeJsonCollectionsThroughTheApi( @TempDir Path directory ) throws Exception {
        String suffix = UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        String adapter = "docjson" + suffix;
        String targetNamespace = "doclogical" + suffix;
        Path file = directory.resolve( "customers.json" );
        String contents = """
                [{"_id":"one","customer":{"name":"Ada"},"amount":"42.50","items":[1,2],"optional":null},
                 {"_id":"two","customer":{"name":"Bob"},"amount":"7.00","active":true}]
                """;
        Files.writeString( file, contents );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            var catalog = Catalog.getInstance();
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "customers" ).orElseThrow();
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var defaultMapping = Catalog.snapshot().mappings().getMappingsForLogicalEntity( source.id ).get( 0 );
            assertEquals( List.of( new DocumentCopyEntireMappingRule() ), defaultMapping.rules() );
            var initial = documents( adapter, "customers" );
            assertEquals( 2, initial.size() );
            assertEquals( HttpServer.mapper.readTree( contents ), HttpServer.mapper.valueToTree( initial ) );
            assertTrue( post( "/getMappings", Map.of( "adapterId", adapterId ) ).get( "mappings" ).size() >= 1 );
            assertEquals( 1, post( "/getDocumentMappingSources", Map.of( "adapterId", adapterId ) ).get( "sources" ).size() );

            var tx = TestHelper.getInstance().getTransaction();
            long namespaceId;
            try {
                namespaceId = DdlManager.getInstance().createNamespace( targetNamespace, DataModel.DOCUMENT, false, false, false, tx.createStatement() );
                tx.commit();
            } finally {
                if ( tx.isActive() ) {
                    tx.rollback( "Document mapping integration namespace creation" );
                }
            }
            var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
            var created = post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                    "sourceAllocationId", draft.get( "sourceAllocationId" ).asLong(), "expectedRevision", draft.get( "revision" ).asText(),
                    "mappingName", "Alternative " + suffix, "logicalCollectionName", "logical_customers", "targetNamespaceId", namespaceId ) );
            long mappingId = created.get( "mappingId" ).asLong();
            assertNotEquals( source.id, created.get( "targetEntityId" ).asLong() );
            assertFalse( created.has( "columns" ) );
            assertEquals( initial, documents( targetNamespace, "logical_customers" ) );
            assertEquals( 1, query( "db.logical_customers.find({\"customer.name\":\"Ada\"})", targetNamespace ).getData().length );

            contents = contents.replace( "\"active\":true", "\"active\":true,\"later\":{\"value\":42}" );
            Files.writeString( file, contents );
            initial = documents( adapter, "customers" );
            assertEquals( 42, initial.get( 1 ).get( "later" ).get( "value" ).asInt() );
            assertEquals( initial, documents( targetNamespace, "logical_customers" ) );

            var fieldDraft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
            var copyName = Map.of( "action", "COPY", "sourcePath", List.of( "customer", "name" ), "targetPath", List.of( "buyer", "name" ) );
            var amount = Map.of( "action", "CONVERT", "sourcePath", List.of( "amount" ), "targetPath", List.of( "amount" ),
                    "targetType", "DECIMAL", "precision", 12, "scale", 2 );
            var exclude = Map.of( "action", "EXCLUDE", "sourcePath", List.of( "items" ) );
            var fields = post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                    "expectedRevision", fieldDraft.get( "revision" ).asText(), "mappingName", "Fields " + suffix,
                    "logicalCollectionName", "mapped_fields", "targetNamespaceId", namespaceId,
                    "documentRules", Map.of( "mode", "ENTIRE_DOCUMENT", "fields", List.of( copyName, amount, exclude ) ) ) );
            long fieldsId = fields.get( "mappingId" ).asLong();
            var transformed = documents( targetNamespace, "mapped_fields" );
            assertEquals( "Ada", transformed.get( 0 ).get( "buyer" ).get( "name" ).asText() );
            assertFalse( transformed.get( 0 ).get( "customer" ).has( "name" ) );
            assertFalse( transformed.get( 0 ).has( "items" ) );
            assertTrue( transformed.get( 0 ).get( "amount" ).isNumber() );
            assertEquals( 42.5, transformed.get( 0 ).get( "amount" ).asDouble() );
            assertEquals( 1, query( "db.mapped_fields.find({\"buyer.name\":\"Ada\"})", targetNamespace ).getData().length );
            assertEquals( fields.get( "documentRules" ), post( "/getMapping", Map.of( "mappingId", fieldsId ) ).get( "documentRules" ) );

            var selected = post( "/updateDocumentMapping", Map.of( "adapterId", adapterId, "mappingId", fieldsId,
                    "expectedRevision", fields.get( "revision" ).asText(), "mappingName", "Fields " + suffix, "logicalCollectionName", "mapped_fields",
                    "documentRules", Map.of( "mode", "SELECTED_FIELDS", "fields", List.of(
                            Map.of( "action", "COPY", "sourcePath", List.of( "customer", "name" ), "targetPath", List.of( "buyer", "name" ) ),
                            Map.of( "action", "CONVERT", "sourcePath", List.of( "amount" ), "targetPath", List.of( "amount" ), "targetType", "DECIMAL", "precision", 12, "scale", 2 ) ) ) ) );
            transformed = documents( targetNamespace, "mapped_fields" );
            assertEquals( 2, transformed.get( 0 ).size() );
            assertEquals( 2, transformed.get( 1 ).size() );
            assertFalse( transformed.get( 0 ).has( "_id" ) );
            assertFalse( transformed.get( 1 ).has( "_id" ) );
            assertEquals( "Bob", transformed.get( 1 ).get( "buyer" ).get( "name" ).asText() );
            assertEquals( "SELECTED_FIELDS", selected.get( "documentRules" ).get( "mode" ).asText() );
            assertEquals( initial, documents( adapter, "customers" ) );
            assertEquals( initial, documents( targetNamespace, "logical_customers" ) );
            post( "/removeMapping", Map.of( "mappingId", fieldsId, "expectedRevision", selected.get( "revision" ).asText() ) );

            var update = Map.of( "adapterId", adapterId, "mappingId", mappingId, "expectedRevision", created.get( "revision" ).asText(),
                    "mappingName", "Renamed " + suffix, "logicalCollectionName", "renamed_customers" );
            var saved = post( "/updateDocumentMapping", update );
            assertEquals( "customers", saved.get( "physicalSources" ).get( 0 ).get( "physicalName" ).asText() );
            assertEquals( initial, documents( targetNamespace, "renamed_customers" ) );
            assertEquals( 409, request( "/updateDocumentMapping", update ).getStatus() );
            assertEquals( "renamed_customers", post( "/getMapping", Map.of( "mappingId", mappingId ) ).get( "logicalCollectionName" ).asText() );

            var remainingDraft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
            var remaining = post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                    "sourceAllocationId", remainingDraft.get( "sourceAllocationId" ).asLong(), "expectedRevision", remainingDraft.get( "revision" ).asText(),
                    "mappingName", "Remaining " + suffix, "logicalCollectionName", "remaining_customers", "targetNamespaceId", namespaceId ) );

            post( "/removeMapping", Map.of( "mappingId", mappingId, "expectedRevision", saved.get( "revision" ).asText() ) );
            assertTrue( Catalog.snapshot().doc().getCollection( saved.get( "targetEntityId" ).asLong() ).isEmpty() );
            assertEquals( initial, documents( adapter, "customers" ) );
            assertEquals( initial, documents( targetNamespace, "remaining_customers" ) );
            post( "/removeMapping", Map.of( "mappingId", remaining.get( "mappingId" ).asLong(), "expectedRevision", remaining.get( "revision" ).asText() ) );
            assertEquals( 409, request( "/removeMapping", Map.of( "mappingId", defaultMapping.id(),
                    "expectedRevision", post( "/getMapping", Map.of( "mappingId", defaultMapping.id() ) ).get( "revision" ).asText() ) ).getStatus() );

            // Legacy source collections without a mapping retain their established scan path.
            catalog.removeSchemaMappingsForEntity( source.id );
            catalog.commit();
            assertEquals( initial, documents( adapter, "customers" ) );
            assertEquals( contents, Files.readString( file ) );
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
            if ( Catalog.snapshot().getNamespace( targetNamespace ).isPresent() ) {
                execute( "DROP NAMESPACE \"" + targetNamespace + "\"" );
            }
        }
    }


    private static List<JsonNode> documents( String namespace, String collection ) throws Exception {
        var result = query( "db." + collection + ".find({})", namespace );
        var rows = new java.util.ArrayList<JsonNode>();
        for ( String row : result.getData() ) {
            rows.add( HttpServer.mapper.readTree( row ) );
        }
        return rows;
    }


    @Test
    void createsIdentityMappingsForEmptyCollectionsWithoutDiscoveringFields( @TempDir Path directory ) throws Exception {
        String adapter = "emptyjson" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        Path file = directory.resolve( "empty.json" );
        Files.writeString( file, "[]" );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "empty" ).orElseThrow();
            assertEquals( List.of( new DocumentCopyEntireMappingRule() ), Catalog.snapshot().mappings().getMappingsForLogicalEntity( source.id ).get( 0 ).rules() );
            var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
            post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                    "expectedRevision", draft.get( "revision" ).asText(), "mappingName", "Empty " + adapter,
                    "logicalCollectionName", "alternative", "targetNamespaceId", source.namespaceId ) );
            assertTrue( documents( adapter, "alternative" ).isEmpty() );
            assertEquals( "[]", Files.readString( file ) );
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
        }
        assertTrue( Catalog.snapshot().getNamespace( adapter ).isEmpty() );
    }


    private static HttpResponse<String> request( String route, Object body ) throws Exception {
        return Unirest.post( "http://127.0.0.1:" + RuntimeConfig.WEBUI_SERVER_PORT.getInteger() + route )
                .header( "Content-Type", "application/json" ).basicAuth( "pa", "" )
                .body( HttpServer.mapper.writeValueAsString( body ) ).asString();
    }


    private static JsonNode post( String route, Object body ) throws Exception {
        var response = request( route, body );
        assertEquals( 200, response.getStatus(), response.getBody() );
        return HttpServer.mapper.readTree( response.getBody() );
    }


    private static void execute( String sql ) throws Exception {
        Class.forName( "org.polypheny.jdbc.PolyphenyDriver" );
        try ( Connection connection = DriverManager.getConnection( "jdbc:polypheny://localhost:" + jdbcPort + "/?strict=false", "pa", "" );
                var statement = connection.createStatement() ) {
            connection.setAutoCommit( false );
            statement.execute( sql );
            connection.commit();
        }
    }


    private static DocResult query( String query, String namespace ) throws Exception {
        var response = Unirest.post( "http://127.0.0.1:" + queryPort + "/mongo" )
                .header( "Content-Type", "application/json" ).basicAuth( "pa", "" )
                .body( HttpServer.mapper.writeValueAsString( Map.of( "query", query, "namespace", namespace ) ) ).asString();
        assertEquals( 200, response.getStatus(), response.getBody() );
        var results = HttpServer.mapper.readValue( response.getBody(), DocResult[].class );
        assertEquals( 1, results.length, response.getBody() );
        assertNull( results[0].error, response.getBody() );
        return results[0];
    }

}

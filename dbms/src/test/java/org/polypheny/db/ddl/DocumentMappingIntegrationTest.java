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
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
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
    void readsOrdinaryRelationalShowDataThroughTheSharedReader() throws Exception {
        String tableName = "sharedreader" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        String qualifiedName = Catalog.DEFAULT_NAMESPACE_NAME + "." + tableName;
        int previousPageSize = RuntimeConfig.UI_PAGE_SIZE.getInteger();
        RuntimeConfig.UI_PAGE_SIZE.setInteger( 2 );
        try {
            execute( "CREATE TABLE " + qualifiedName + " (id INTEGER NOT NULL, label VARCHAR(30) DEFAULT 'fallback', active BOOLEAN, PRIMARY KEY (id))" );
            execute( "INSERT INTO " + qualifiedName + " VALUES (1, 'Ada', TRUE), (2, NULL, FALSE), (3, 'Bob', NULL), (4, 'Ada2', TRUE), (5, 'Zoe', FALSE)" );
            var table = Catalog.snapshot().rel().getTable( Catalog.DEFAULT_NAMESPACE_NAME, tableName ).orElseThrow();
            assertTrue( Catalog.snapshot().mappings().getMappingsForLogicalEntity( table.id ).isEmpty() );
            var request = new java.util.LinkedHashMap<String, Object>();
            request.put( "type", "EntityRequest" );
            request.put( "namespace", Catalog.DEFAULT_NAMESPACE_NAME );
            request.put( "entityId", table.id );
            request.put( "currentPage", 1 );
            request.put( "sortState", Map.of( "id", Map.of( "sorting", true, "direction", "ASC" ) ) );
            var first = webSocketResult( request );
            assertFalse( first.hasNonNull( "error" ), first.toString() );
            assertEquals( HttpServer.mapper.readTree( "[[\"1\",\"Ada\",\"true\"],[\"2\",null,\"false\"]]" ), first.path( "data" ) );
            assertEquals( "fallback", first.at( "/header/1/defaultValue" ).asText() );
            assertTrue( first.at( "/header/0/sort/sorting" ).asBoolean() );
            assertEquals( "RELATIONAL", first.path( "dataModel" ).asText() );
            assertEquals( "DQL", first.path( "queryType" ).asText() );
            assertEquals( Catalog.DEFAULT_NAMESPACE_NAME, first.path( "namespace" ).asText() );
            assertEquals( tableName, first.path( "table" ).asText() );
            assertEquals( 3, first.path( "highestPage" ).asInt() );
            assertEquals( 2, first.path( "affectedTuples" ).asInt() );
            assertTrue( first.path( "hasMore" ).asBoolean() );
            assertFalse( first.hasNonNull( "cellErrors" ) );

            request.put( "currentPage", 2 );
            var second = webSocketResult( request );
            assertEquals( HttpServer.mapper.readTree( "[[\"3\",\"Bob\",null],[\"4\",\"Ada2\",\"true\"]]" ), second.path( "data" ) );
            assertEquals( 2, second.path( "currentPage" ).asInt() );
            request.put( "currentPage", 3 );
            var last = webSocketResult( request );
            assertEquals( HttpServer.mapper.readTree( "[[\"5\",\"Zoe\",\"false\"]]" ), last.path( "data" ) );
            assertFalse( last.path( "hasMore" ).asBoolean() );
            request.put( "currentPage", 4 );
            assertTrue( webSocketResult( request ).path( "data" ).isEmpty() );

            request.put( "currentPage", 1 );
            request.put( "noLimit", true );
            assertEquals( 5, webSocketResult( request ).path( "data" ).size() );
            request.put( "noLimit", false );
            request.put( "filter", Map.of( "label", "Ada" ) );
            var filtered = webSocketResult( request );
            assertEquals( 2, filtered.path( "data" ).size() );
            assertEquals( "Ada", filtered.at( "/header/1/filter" ).asText() );
            assertEquals( "4", filtered.at( "/data/1/0" ).asText() );
        } finally {
            try {
                if ( Catalog.snapshot().rel().getTable( Catalog.DEFAULT_NAMESPACE_NAME, tableName ).isPresent() ) {
                    execute( "DROP TABLE " + qualifiedName );
                }
            } finally {
                RuntimeConfig.UI_PAGE_SIZE.setInteger( previousPageSize );
            }
        }
    }


    @Test
    void previewsUnsavedDocumentRulesWithBoundedResultsAndExecutionErrors( @TempDir Path directory ) throws Exception {
        String suffix = UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        String adapter = "previewjson" + suffix;
        Path file = directory.resolve( "customers.json" );
        String contents = java.util.stream.IntStream.rangeClosed( 1, 105 )
                .mapToObj( i -> "{\"name\":\"Ada" + i + "\",\"amount\":\"" + i + "\",\"items\":[{\"v\":1},{\"v\":2}]}" )
                .collect( java.util.stream.Collectors.joining( ",", "[", "]" ) );
        Files.writeString( file, contents );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            var namespace = Catalog.snapshot().getNamespace( adapter ).orElseThrow();
            var source = Catalog.snapshot().doc().getCollection( namespace.id, "customers" ).orElseThrow();
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
            var rules = Map.of( "mode", "SELECTED_FIELDS", "fields", List.of(
                    Map.of( "type", "DOCUMENT_COPY_FIELD", "sourcePath", List.of( "name" ), "targetPath", List.of( "buyer" ) ),
                    Map.of( "type", "DOCUMENT_CONVERT_FIELD", "sourcePath", List.of( "amount" ), "targetPath", List.of( "total" ), "targetType", "INTEGER" ),
                    Map.of( "type", "DOCUMENT_CONSTANT", "targetPath", List.of( "origin" ), "value", "CRM" ),
                    Map.of( "type", "DOCUMENT_UNWIND_FIELD", "sourcePath", List.of( "items" ), "targetPath", List.of( "product" ) ) ) );
            int mappingsBefore = Catalog.snapshot().mappings().getMappings().size();
            var body = new java.util.LinkedHashMap<String, Object>();
            body.put( "adapterId", adapterId );
            body.put( "sourceEntityId", source.id );
            body.put( "sourceAllocationId", draft.path( "sourceAllocationId" ).asLong() );
            body.put( "expectedRevision", draft.path( "revision" ).asText() );
            body.put( "mappingName", "Preview " + suffix );
            body.put( "logicalCollectionName", "preview_customers" );
            body.put( "targetNamespaceId", namespace.id );
            body.put( "documentRules", rules );
            var preview = post( "/previewCreateDocumentMapping", body );
            assertEquals( 100, preview.path( "data" ).size() );
            var first = HttpServer.mapper.readTree( preview.path( "data" ).get( 0 ).asText() );
            assertEquals( "Ada1", first.path( "buyer" ).asText() );
            assertEquals( 1, first.path( "total" ).asInt() );
            assertEquals( "CRM", first.path( "origin" ).asText() );
            assertEquals( 1, first.path( "product" ).path( "v" ).asInt() );
            assertEquals( mappingsBefore, Catalog.snapshot().mappings().getMappings().size() );
            assertTrue( Catalog.snapshot().doc().getCollection( namespace.id, "preview_customers" ).isEmpty() );

            var savedMapping = Catalog.snapshot().mappings().getMappingsForLogicalEntity( source.id ).get( 0 );
            var saved = post( "/getMapping", Map.of( "mappingId", savedMapping.id() ) );
            body.remove( "sourceEntityId" );
            body.remove( "sourceAllocationId" );
            body.put( "mappingId", savedMapping.id() );
            body.put( "expectedRevision", saved.path( "revision" ).asText() );
            assertEquals( preview.path( "data" ), post( "/previewDocumentMapping", body ).path( "data" ) );
            assertEquals( saved, post( "/getMapping", Map.of( "mappingId", savedMapping.id() ) ) );

            body.put( "documentRules", Map.of( "mode", "SELECTED_FIELDS", "fields", List.of(
                    Map.of( "type", "DOCUMENT_CONVERT_FIELD", "sourcePath", List.of( "name" ), "targetPath", List.of( "total" ), "targetType", "INTEGER" ) ) ) );
            var failure = request( "/previewDocumentMapping", body );
            assertTrue( failure.getStatus() >= 400, failure.getBody() );
            assertTrue( failure.getBody().contains( "column 'name'" ), failure.getBody() );
            assertEquals( saved, post( "/getMapping", Map.of( "mappingId", savedMapping.id() ) ) );
            assertEquals( contents, Files.readString( file ) );

            body.put( "documentRules", Map.of( "mode", "SELECTED_FIELDS", "fields", List.of(
                    Map.of( "type", "DOCUMENT_COPY_FIELD", "sourcePath", List.of( "name" ), "targetPath", List.of( "buyer" ) ),
                    Map.of( "type", "DOCUMENT_CONVERT_FIELD", "sourcePath", List.of( "name" ), "targetPath", List.of( "profile", "total" ),
                            "targetType", "INTEGER", "errorAsDefault", true ),
                    Map.of( "type", "DOCUMENT_CONVERT_FIELD", "sourcePath", List.of( "name" ), "targetPath", List.of( "fallback" ),
                            "targetType", "INTEGER", "defaultValue", 0 ),
                    Map.of( "type", "DOCUMENT_UNWIND_FIELD", "sourcePath", List.of( "items" ), "targetPath", List.of( "product" ) ) ) ) );
            var errorPreview = post( "/previewDocumentMapping", body );
            var errorDocument = HttpServer.mapper.readTree( errorPreview.at( "/data/0" ).asText() );
            assertTrue( errorDocument.at( "/profile/total/$conversionError" ).asText().contains( "name" ) );
            assertEquals( 0, errorDocument.path( "fallback" ).asInt() );
            assertEquals( 100, errorPreview.path( "data" ).size() );
            var configured = post( "/updateDocumentMapping", body );
            var shown = showDocuments( namespace.name, configured.path( "targetEntityId" ).asLong(), 1, true );
            assertNull( shown.error );
            assertEquals( 210, shown.getData().length );
            assertEquals( errorPreview.path( "data" ), HttpServer.mapper.valueToTree( java.util.Arrays.copyOf( shown.getData(), 100 ) ) );
            post( "/updateDocumentMapping", Map.of( "adapterId", adapterId, "mappingId", savedMapping.id(),
                    "expectedRevision", configured.path( "revision" ).asText(), "mappingName", saved.path( "mappingName" ).asText(),
                    "logicalCollectionName", saved.path( "logicalCollectionName" ).asText(), "targetNamespaceId", namespace.id,
                    "documentRules", Map.of( "mode", "ENTIRE_DOCUMENT", "fields", List.of() ) ) );

            String otherAdapter = "previewjsonother" + suffix;
            Path otherFile = directory.resolve( "other.json" );
            Files.writeString( otherFile, "[{\"name\":\"Only this source\"}]" );
            try {
                String otherSettings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", otherFile.toString(), "url", otherFile.toUri().toString() ) );
                execute( "ALTER ADAPTERS ADD \"" + otherAdapter + "\" USING 'JSON' AS 'Source' WITH '" + otherSettings.replace( "'", "''" ) + "'" );
                long otherAdapterId = Catalog.snapshot().getAdapter( otherAdapter ).orElseThrow().id;
                var otherSource = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( otherAdapter ).orElseThrow().id, "other" ).orElseThrow();
                var sharedDraft = post( "/getDocumentMappingDraft", Map.of( "adapterId", otherAdapterId,
                        "sourceEntityId", otherSource.id, "existingTargetEntityId", source.id ) );
                var sharedBody = Map.of( "adapterId", otherAdapterId, "sourceEntityId", otherSource.id, "existingTargetEntityId", source.id,
                        "expectedRevision", sharedDraft.path( "revision" ).asText(), "mappingName", "Shared preview " + suffix,
                        "logicalCollectionName", source.name, "targetNamespaceId", namespace.id );
                var onlyCurrent = post( "/previewCreateDocumentMapping", sharedBody );
                assertEquals( 1, onlyCurrent.path( "data" ).size() );
                assertEquals( "Only this source", HttpServer.mapper.readTree( onlyCurrent.at( "/data/0" ).asText() ).path( "name" ).asText() );
                var shared = post( "/createDocumentMapping", sharedBody );
                var savedPreview = post( "/previewDocumentMapping", Map.of( "adapterId", otherAdapterId, "mappingId", shared.path( "mappingId" ).asLong(),
                        "expectedRevision", shared.path( "revision" ).asText(), "mappingName", shared.path( "mappingName" ).asText(),
                        "logicalCollectionName", source.name, "targetNamespaceId", namespace.id ) );
                assertEquals( onlyCurrent.path( "data" ), savedPreview.path( "data" ) );
            } finally {
                if ( Catalog.snapshot().getAdapter( otherAdapter ).isPresent() ) {
                    execute( "ALTER ADAPTERS DROP \"" + otherAdapter + "\"" );
                }
            }
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
        }
    }


    @Test
    void previewsRelationalDraftsAndOnlyTheCurrentMappingOfASharedTarget( @TempDir Path directory ) throws Exception {
        String suffix = UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        String adapter = "previewcsv" + suffix;
        String sourceName = "previewfile" + suffix;
        String secondName = "previewother" + suffix;
        String contents = "id:long,amount:string\n" + java.util.stream.IntStream.rangeClosed( 1, 105 )
                .mapToObj( i -> i + "," + (i == 105 ? "bad-outside-sample" : i) + "\n" ).collect( java.util.stream.Collectors.joining() );
        Files.writeString( directory.resolve( sourceName + ".csv" ), contents );
        Files.writeString( directory.resolve( secondName + ".csv" ), "id:long,amount:string\n9001,invalid\n9002,2\n" );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", directory.toString(),
                    "directory", directory.toString(), "maxStringLength", "40" ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'CSV' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            var snapshot = Catalog.snapshot();
            long adapterId = snapshot.getAdapter( adapter ).orElseThrow().id;
            var source = snapshot.rel().getTable( Catalog.DEFAULT_NAMESPACE_NAME, sourceName ).orElseThrow();
            var second = snapshot.rel().getTable( Catalog.DEFAULT_NAMESPACE_NAME, secondName ).orElseThrow();
            var draft = post( "/getRelMappingDraft", Map.of( "adapterId", adapterId, "targetEntityId", source.id ) );
            var columns = new java.util.ArrayList<Map<String, Object>>();
            for ( var column : draft.path( "columns" ) ) {
                var field = new java.util.LinkedHashMap<String, Object>();
                field.put( "logicalColumnId", column.path( "logicalColumnId" ).asLong() );
                boolean amount = column.path( "logicalName" ).asText().equals( "amount" );
                field.put( "logicalName", amount ? "total" : "id" );
                field.put( "included", amount );
                if ( amount ) {
                    field.put( "targetType", "INTEGER" );
                    field.put( "ruleType", "REL_CONVERT_COLUMN" );
                }
                columns.add( field );
            }
            var body = new java.util.LinkedHashMap<String, Object>();
            body.put( "adapterId", adapterId );
            body.put( "targetEntityId", source.id );
            body.put( "expectedRevision", draft.path( "revision" ).asText() );
            body.put( "mappingName", "Preview " + suffix );
            body.put( "logicalTableName", "preview_" + suffix );
            body.put( "targetNamespaceId", draft.path( "namespaceId" ).asLong() );
            body.put( "columns", columns );
            body.put( "constants", List.of( Map.of( "logicalName", "origin", "value", "CRM" ) ) );
            int mappingsBefore = Catalog.snapshot().mappings().getMappings().size();
            var preview = post( "/previewCreateRelMapping", body );
            assertEquals( 100, preview.path( "data" ).size() );
            assertEquals( "total", preview.at( "/header/0/name" ).asText() );
            assertEquals( "INTEGER", preview.at( "/header/0/dataType" ).asText() );
            assertEquals( "1", preview.at( "/data/0/0" ).asText() );
            assertEquals( "CRM", preview.at( "/data/0/1" ).asText() );
            assertEquals( mappingsBefore, Catalog.snapshot().mappings().getMappings().size() );
            assertTrue( Catalog.snapshot().rel().getTable( source.namespaceId, "preview_" + suffix ).isEmpty() );

            var created = post( "/createRelMapping", body );
            var savedColumns = new java.util.ArrayList<Map<String, Object>>();
            for ( var column : created.path( "columns" ) ) {
                savedColumns.add( Map.of( "logicalColumnId", column.path( "logicalColumnId" ).asLong(),
                        "logicalName", column.path( "logicalName" ).asText(), "included", column.path( "included" ).asBoolean() ) );
            }
            var savedBody = new java.util.LinkedHashMap<String, Object>();
            savedBody.put( "adapterId", adapterId );
            savedBody.put( "mappingId", created.path( "mappingId" ).asLong() );
            savedBody.put( "expectedRevision", created.path( "revision" ).asText() );
            savedBody.put( "mappingName", created.path( "mappingName" ).asText() );
            savedBody.put( "logicalTableName", created.path( "logicalTableName" ).asText() );
            savedBody.put( "targetNamespaceId", created.path( "namespaceId" ).asLong() );
            savedBody.put( "columns", savedColumns );
            assertEquals( preview.path( "data" ), post( "/previewRelMapping", savedBody ).path( "data" ) );

            var copyColumns = new java.util.ArrayList<Map<String, Object>>();
            for ( var column : created.path( "columns" ) ) {
                var field = new java.util.LinkedHashMap<String, Object>();
                field.put( "logicalColumnId", column.path( "logicalColumnId" ).asLong() );
                field.put( "logicalName", column.path( "included" ).asBoolean() ? "copied_amount" : column.path( "logicalName" ).asText() );
                field.put( "included", column.path( "included" ).asBoolean() );
                if ( column.path( "included" ).asBoolean() ) {
                    field.put( "targetType", "VARCHAR" );
                    field.put( "targetPrecision", 40 );
                    field.put( "ruleType", "REL_COPY_COLUMN" );
                }
                copyColumns.add( field );
            }
            savedBody.put( "columns", copyColumns );
            savedBody.put( "logicalTableName", "edited_" + suffix );
            savedBody.put( "mappingName", "Edited preview " + suffix );
            savedBody.put( "constants", List.of( Map.of( "logicalColumnId", created.at( "/constants/0/logicalColumnId" ).asLong(),
                    "logicalName", "source_origin", "value", false ), Map.of( "logicalName", "batch", "value", 42 ) ) );
            var copyPreview = post( "/previewRelMapping", savedBody );
            assertEquals( "copied_amount", copyPreview.at( "/header/0/name" ).asText() );
            assertEquals( "VARCHAR", copyPreview.at( "/header/0/dataType" ).asText() );
            assertEquals( "false", copyPreview.at( "/data/0/1" ).asText() );
            assertEquals( "42", copyPreview.at( "/data/0/2" ).asText() );
            assertEquals( created, post( "/getMapping", Map.of( "mappingId", created.path( "mappingId" ).asLong() ) ) );
            assertTrue( Catalog.snapshot().rel().getTable( source.namespaceId, "edited_" + suffix ).isEmpty() );
            var updated = post( "/updateRelMapping", savedBody );
            savedBody.put( "expectedRevision", updated.path( "revision" ).asText() );
            savedBody.put( "constants", updated.path( "constants" ) );
            assertEquals( copyPreview.path( "data" ), post( "/previewRelMapping", savedBody ).path( "data" ) );
            try ( Connection connection = DriverManager.getConnection( "jdbc:polypheny://localhost:" + jdbcPort + "/?strict=false", "pa", "" );
                    var statement = connection.createStatement(); var result = statement.executeQuery( "SELECT * FROM public.edited_" + suffix + " LIMIT 100" ) ) {
                int rows = 0;
                while ( result.next() ) {
                    assertEquals( copyPreview.at( "/data/" + rows + "/0" ).asText(), result.getString( 1 ) );
                    assertFalse( result.getBoolean( 2 ) );
                    assertEquals( 42, result.getInt( 3 ) );
                    rows++;
                }
                assertEquals( 100, rows );
            }

            var defaultMapping = Catalog.snapshot().mappings().getMappingsForLogicalEntity( second.id ).get( 0 );
            var saved = post( "/getMapping", Map.of( "mappingId", defaultMapping.id() ) );
            body.remove( "targetEntityId" );
            body.put( "mappingId", defaultMapping.id() );
            body.put( "expectedRevision", saved.path( "revision" ).asText() );
            var failingColumns = new java.util.ArrayList<Map<String, Object>>();
            for ( var column : saved.path( "columns" ) ) {
                failingColumns.add( Map.of( "logicalColumnId", column.path( "logicalColumnId" ).asLong(),
                        "logicalName", column.path( "logicalName" ).asText(), "included", true,
                        "ruleType", "REL_CONVERT_COLUMN", "targetType", column.path( "logicalName" ).asText().equals( "amount" ) ? "INTEGER" : "BIGINT" ) );
            }
            body.put( "columns", failingColumns );
            var errorPreview = post( "/previewRelMapping", body );
            assertEquals( 2, errorPreview.path( "data" ).size() );
            assertEquals( "9001", errorPreview.at( "/data/0/0" ).asText() );
            assertTrue( errorPreview.at( "/data/0/1" ).isNull() );
            assertEquals( "CRM", errorPreview.at( "/data/0/2" ).asText() );
            assertEquals( "2", errorPreview.at( "/data/1/1" ).asText() );
            assertEquals( 1, errorPreview.path( "cellErrors" ).size() );
            var message = errorPreview.at( "/cellErrors/0/1" ).asText();
            assertTrue( message.contains( "amount" ), message );
            assertTrue( message.contains( "target '" + Catalog.DEFAULT_NAMESPACE_NAME + "." + secondName + "'" ), message );
            assertFalse( message.contains( "preview_" + suffix ), message );
            assertEquals( saved, post( "/getMapping", Map.of( "mappingId", defaultMapping.id() ) ) );

            var configured = post( "/updateRelMapping", body );
            body.put( "expectedRevision", configured.path( "revision" ).asText() );
            body.put( "constants", List.of( Map.of( "logicalColumnId", configured.at( "/constants/0/logicalColumnId" ).asLong(),
                    "logicalName", "origin", "value", "CRM" ) ) );
            var savedErrorPreview = post( "/previewRelMapping", body );
            var shown = webSocketResult( Map.of( "type", "EntityRequest", "namespace", Catalog.DEFAULT_NAMESPACE_NAME,
                    "entityId", configured.path( "targetEntityId" ).asLong(), "currentPage", 1 ) );
            assertFalse( shown.hasNonNull( "error" ), shown.toString() );
            assertEquals( savedErrorPreview.path( "data" ), shown.path( "data" ) );
            assertEquals( savedErrorPreview.path( "cellErrors" ), shown.path( "cellErrors" ) );
            var sorted = webSocketResult( Map.of( "type", "EntityRequest", "namespace", Catalog.DEFAULT_NAMESPACE_NAME,
                    "entityId", configured.path( "targetEntityId" ).asLong(), "currentPage", 1,
                    "sortState", Map.of( "id", Map.of( "sorting", true, "direction", "DESC" ) ) ) );
            assertEquals( "9002", sorted.at( "/data/0/0" ).asText() );
            assertEquals( savedErrorPreview.at( "/cellErrors/0/1" ), sorted.at( "/cellErrors/1/1" ) );
            var filtered = webSocketResult( Map.of( "type", "EntityRequest", "namespace", Catalog.DEFAULT_NAMESPACE_NAME,
                    "entityId", configured.path( "targetEntityId" ).asLong(), "currentPage", 1, "filter", Map.of( "id", "9002" ) ) );
            assertEquals( 1, filtered.path( "data" ).size() );
            assertEquals( "2", filtered.at( "/data/0/1" ).asText() );
            assertTrue( filtered.path( "cellErrors" ).isEmpty() );

            var sharedDraft = post( "/getRelMappingDraft", Map.of( "adapterId", adapterId, "targetEntityId", second.id, "existingTargetEntityId", source.id ) );
            var sharedColumns = new java.util.ArrayList<Map<String, Object>>();
            for ( var column : sharedDraft.path( "columns" ) ) {
                sharedColumns.add( Map.of( "logicalColumnId", column.path( "logicalColumnId" ).asLong(),
                        "logicalName", column.path( "logicalName" ).asText(), "included", true ) );
            }
            var shared = post( "/createRelMapping", Map.of( "adapterId", adapterId, "targetEntityId", second.id, "existingTargetEntityId", source.id,
                    "expectedRevision", sharedDraft.path( "revision" ).asText(), "mappingName", "Shared " + suffix,
                    "logicalTableName", source.name, "targetNamespaceId", source.namespaceId, "columns", sharedColumns ) );
            var existingColumns = new java.util.ArrayList<Map<String, Object>>();
            for ( var column : shared.path( "columns" ) ) {
                existingColumns.add( Map.of( "logicalColumnId", column.path( "logicalColumnId" ).asLong(),
                        "logicalName", column.path( "logicalName" ).asText(), "included", column.path( "included" ).asBoolean() ) );
            }
            var onlyCurrent = post( "/previewRelMapping", Map.of( "adapterId", adapterId, "mappingId", shared.path( "mappingId" ).asLong(),
                    "expectedRevision", shared.path( "revision" ).asText(), "mappingName", shared.path( "mappingName" ).asText(),
                    "logicalTableName", source.name, "targetNamespaceId", source.namespaceId, "columns", existingColumns ) );
            assertEquals( 2, onlyCurrent.path( "data" ).size() );
            assertEquals( "9001", onlyCurrent.at( "/data/0/0" ).asText() );
            assertEquals( contents, Files.readString( directory.resolve( sourceName + ".csv" ) ) );
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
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
            var copyName = Map.of( "type", "DOCUMENT_COPY_FIELD", "sourcePath", List.of( "customer", "name" ), "targetPath", List.of( "buyer", "name" ) );
            var amount = Map.of( "type", "DOCUMENT_CONVERT_FIELD", "sourcePath", List.of( "amount" ), "targetPath", List.of( "amount" ),
                    "targetType", "DECIMAL", "precision", 12, "scale", 2 );
            var exclude = Map.of( "type", "DOCUMENT_EXCLUDE_FIELD", "sourcePath", List.of( "items" ) );
            var fields = post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                    "expectedRevision", fieldDraft.get( "revision" ).asText(), "mappingName", "Fields " + suffix,
                    "logicalCollectionName", "mapped_fields", "targetNamespaceId", namespaceId,
                    "documentRules", Map.of( "mode", "ENTIRE_DOCUMENT", "fields", List.of( copyName, amount, exclude ) ) ) );
            long fieldsId = fields.get( "mappingId" ).asLong();
            var transformed = documents( targetNamespace, "mapped_fields" );
            assertEquals( "Ada", transformed.get( 0 ).get( "buyer" ).get( "name" ).asText() );
            assertEquals( "Ada", transformed.get( 0 ).get( "customer" ).get( "name" ).asText() );
            assertFalse( transformed.get( 0 ).has( "items" ) );
            assertTrue( transformed.get( 0 ).get( "amount" ).isNumber() );
            assertEquals( 42.5, transformed.get( 0 ).get( "amount" ).asDouble() );
            assertEquals( 1, query( "db.mapped_fields.find({\"buyer.name\":\"Ada\"})", targetNamespace ).getData().length );
            assertEquals( fields.get( "documentRules" ), post( "/getMapping", Map.of( "mappingId", fieldsId ) ).get( "documentRules" ) );

            var selected = post( "/updateDocumentMapping", Map.of( "adapterId", adapterId, "mappingId", fieldsId,
                    "expectedRevision", fields.get( "revision" ).asText(), "mappingName", "Fields " + suffix, "logicalCollectionName", "mapped_fields",
                    "documentRules", Map.of( "mode", "SELECTED_FIELDS", "fields", List.of(
                            Map.of( "type", "DOCUMENT_COPY_FIELD", "sourcePath", List.of( "customer", "name" ), "targetPath", List.of( "buyer", "name" ) ),
                            Map.of( "type", "DOCUMENT_CONVERT_FIELD", "sourcePath", List.of( "amount" ), "targetPath", List.of( "amount" ), "targetType", "DECIMAL", "precision", 12, "scale", 2 ) ) ) ) );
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


    @Test
    void discoversAndMapsArrayFieldsWithRestorationAndWholeArrayExclusion( @TempDir Path directory ) throws Exception {
        String adapter = "arrayjson" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        Path file = directory.resolve( "addresses.json" );
        String contents = "[{\"addresses\":[{\"city\":\"Zurich\",\"street\":\"Main\",\"number\":\"10\"},{\"city\":\"Bern\",\"street\":\"Park\",\"number\":\"5\"}],\"other\":true}]";
        Files.writeString( file, contents );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "addresses" ).orElseThrow();
            var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
            var schema = post( "/discoverDocumentMappingSchema", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                    "sourceAllocationId", draft.get( "sourceAllocationId" ).asLong(), "sampleSize", 10 ) );
            assertTrue( java.util.stream.StreamSupport.stream( schema.get( "fields" ).spliterator(), false )
                    .anyMatch( field -> field.get( "path" ).equals( HttpServer.mapper.valueToTree( List.of( "addresses", "*", "city" ) ) )
                            && field.get( "types" ).get( 0 ).asText().equals( "VARCHAR" ) ) );
            var cities = Map.of( "type", "DOCUMENT_COPY_FIELD", "sourcePath", List.of( "addresses", "*", "city" ), "targetPath", List.of( "cities" ) );
            var restore = Map.of( "type", "DOCUMENT_COPY_FIELD", "sourcePath", List.of( "addresses", "*", "city" ), "targetPath", List.of( "addresses", "*", "city" ) );
            var numbers = Map.of( "type", "DOCUMENT_CONVERT_FIELD", "sourcePath", List.of( "addresses", "*", "number" ), "targetPath", List.of( "numbers" ), "targetType", "INTEGER" );
            var exclude = Map.of( "type", "DOCUMENT_EXCLUDE_FIELD", "sourcePath", List.of( "addresses" ) );
            var created = post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                    "expectedRevision", draft.get( "revision" ).asText(), "mappingName", "Array fields " + adapter,
                    "logicalCollectionName", "mapped_addresses", "targetNamespaceId", source.namespaceId,
                    "documentRules", Map.of( "mode", "ENTIRE_DOCUMENT", "fields", List.of( cities ) ) ) );
            var output = documents( adapter, "mapped_addresses" ).get( 0 );
            assertEquals( HttpServer.mapper.valueToTree( List.of( "Zurich", "Bern" ) ), output.get( "cities" ) );
            assertEquals( "Zurich", output.get( "addresses" ).get( 0 ).get( "city" ).asText() );
            assertEquals( "Main", output.get( "addresses" ).get( 0 ).get( "street" ).asText() );
            assertEquals( created.get( "documentRules" ), post( "/getMapping", Map.of( "mappingId", created.get( "mappingId" ).asLong() ) ).get( "documentRules" ) );
            for ( var fields : List.of( List.of( cities, restore ), List.of( cities, numbers, exclude ) ) ) {
                created = post( "/updateDocumentMapping", Map.of( "adapterId", adapterId, "mappingId", created.get( "mappingId" ).asLong(),
                        "expectedRevision", created.get( "revision" ).asText(), "mappingName", "Array fields " + adapter, "logicalCollectionName", "mapped_addresses",
                        "documentRules", Map.of( "mode", "ENTIRE_DOCUMENT", "fields", fields ) ) );
                output = documents( adapter, "mapped_addresses" ).get( 0 );
                assertEquals( HttpServer.mapper.valueToTree( List.of( "Zurich", "Bern" ) ), output.get( "cities" ) );
                if ( fields.size() == 2 ) {
                    assertEquals( HttpServer.mapper.readTree( contents ).get( 0 ).get( "addresses" ), output.get( "addresses" ) );
                } else {
                    assertFalse( output.has( "addresses" ) );
                    assertEquals( HttpServer.mapper.valueToTree( List.of( 10, 5 ) ), output.get( "numbers" ) );
                    assertTrue( output.get( "other" ).asBoolean() );
                }
            }
            post( "/updateDocumentMapping", Map.of( "adapterId", adapterId, "mappingId", created.get( "mappingId" ).asLong(),
                    "expectedRevision", created.get( "revision" ).asText(), "mappingName", "Array fields " + adapter, "logicalCollectionName", "mapped_addresses",
                    "documentRules", Map.of( "mode", "SELECTED_FIELDS", "fields", List.of( cities, numbers ) ) ) );
            output = documents( adapter, "mapped_addresses" ).get( 0 );
            assertEquals( 2, output.size() );
            assertEquals( HttpServer.mapper.valueToTree( List.of( 10, 5 ) ), output.get( "numbers" ) );
            assertEquals( HttpServer.mapper.readTree( contents ), HttpServer.mapper.valueToTree( documents( adapter, "addresses" ) ) );
            assertEquals( contents, Files.readString( file ) );
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
        }
    }


    @Test
    void queriesArrayCopyDefaultsOnlyForFieldsInsideExistingElements( @TempDir Path directory ) throws Exception {
        String adapter = "arraydefaults" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        Path file = directory.resolve( "people.json" );
        String contents = """
                [{"_id":"missing"},{"_id":"empty","people":[]},
                 {"_id":"mixed","people":[{}, {"email":"bob@example.com"}, {"email":null}]},
                 {"_id":"null","people":null}]
                """;
        Files.writeString( file, contents );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "people" ).orElseThrow();
            for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
                String target = mode.equals( "ENTIRE_DOCUMENT" ) ? "entire_emails" : "selected_emails";
                var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
                var copy = Map.of( "type", "DOCUMENT_COPY_FIELD", "sourcePath", List.of( "people", "*", "email" ), "targetPath", List.of( "emails" ), "defaultValue", "not provided" );
                var fields = mode.equals( "ENTIRE_DOCUMENT" ) ? List.of( copy, Map.of( "type", "DOCUMENT_EXCLUDE_FIELD", "sourcePath", List.of( "people" ) ) ) : List.of( copy );
                post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                        "expectedRevision", draft.get( "revision" ).asText(), "mappingName", target + adapter,
                        "logicalCollectionName", target, "targetNamespaceId", source.namespaceId,
                        "documentRules", Map.of( "mode", mode, "fields", fields ) ) );
                var output = documents( adapter, target );
                assertEquals( 4, output.size() );
                assertFalse( output.get( 0 ).has( "emails" ) );
                assertTrue( output.get( 1 ).get( "emails" ).isArray() );
                assertEquals( 0, output.get( 1 ).get( "emails" ).size() );
                assertEquals( HttpServer.mapper.readTree( "[\"not provided\",\"bob@example.com\",null]" ), output.get( 2 ).get( "emails" ) );
                assertTrue( output.get( 3 ).get( "emails" ).isNull() );
                assertTrue( output.stream().noneMatch( document -> document.has( "people" ) ) );
            }
            assertEquals( HttpServer.mapper.readTree( contents ), HttpServer.mapper.valueToTree( documents( adapter, "people" ) ) );
            assertEquals( contents, Files.readString( file ) );
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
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
    void queriesConstantFieldsInBothModesWithoutCreatingDocumentsOrChangingTheSource( @TempDir Path directory ) throws Exception {
        String adapter = "constantjson" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        Path file = directory.resolve( "constants.json" );
        Files.writeString( file, "[]" );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "constants" ).orElseThrow();
            for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
                Files.writeString( file, "[]" );
                String target = mode.equals( "ENTIRE_DOCUMENT" ) ? "entire_constants" : "selected_constants";
                var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
                var options = draft.path( "availableRules" );
                assertEquals( 5, options.size() );
                assertEquals( List.of( "DOCUMENT_COPY_FIELD", "DOCUMENT_CONVERT_FIELD", "DOCUMENT_UNWIND_FIELD", "DOCUMENT_CONSTANT", "DOCUMENT_EXCLUDE_FIELD" ),
                        java.util.stream.StreamSupport.stream( options.spliterator(), false ).map( option -> option.path( "type" ).asText() ).toList() );
                assertEquals( "Constant", options.get( 3 ).path( "label" ).asText() );
                var rules = HttpServer.mapper.readTree( """
                        {"mode":"%s","fields":[
                          {"type":"DOCUMENT_CONSTANT","targetPath":["system"],"value":"CRM"},
                          {"type":"DOCUMENT_CONSTANT","targetPath":["metadata","system"],"value":true},
                          {"type":"DOCUMENT_CONSTANT","targetPath":["metadata","count"],"value":42},
                          {"type":"DOCUMENT_CONSTANT","targetPath":["metadata","optional"],"value":null}
                        ]}
                        """.formatted( mode ) );
                var created = post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                        "expectedRevision", draft.get( "revision" ).asText(), "mappingName", target + adapter,
                        "logicalCollectionName", target, "targetNamespaceId", source.namespaceId, "documentRules", rules ) );
                assertTrue( documents( adapter, target ).isEmpty() );
                String contents = "[{},{\"system\":\"ERP\",\"metadata\":{\"system\":null,\"other\":1},\"items\":[1,2]}]";
                Files.writeString( file, contents );
                var output = documents( adapter, target );
                assertEquals( 2, output.size() );
                for ( var document : output ) {
                    assertEquals( "CRM", document.get( "system" ).asText() );
                    assertTrue( document.get( "metadata" ).get( "system" ).asBoolean() );
                    assertEquals( 42, document.get( "metadata" ).get( "count" ).asInt() );
                    assertTrue( document.get( "metadata" ).get( "optional" ).isNull() );
                }
                assertEquals( mode.equals( "ENTIRE_DOCUMENT" ), output.get( 1 ).get( "metadata" ).has( "other" ) );
                assertEquals( 2, query( "db." + target + ".find({\"system\":\"CRM\"})", adapter ).getData().length );
                ((com.fasterxml.jackson.databind.node.ArrayNode) rules.get( "fields" )).add( HttpServer.mapper.readTree(
                        "{\"type\":\"DOCUMENT_UNWIND_FIELD\",\"sourcePath\":[\"items\"],\"targetPath\":[\"item\"]}" ) );
                post( "/updateDocumentMapping", Map.of( "adapterId", adapterId, "mappingId", created.get( "mappingId" ).asLong(),
                        "expectedRevision", created.get( "revision" ).asText(), "mappingName", target + adapter,
                        "logicalCollectionName", target, "documentRules", rules ) );
                var expanded = documents( adapter, target );
                assertEquals( 2, expanded.size() );
                for ( int i = 0; i < 2; i++ ) {
                    var expected = output.get( 0 ).deepCopy();
                    ((com.fasterxml.jackson.databind.node.ObjectNode) expected).put( "item", i + 1 );
                    assertEquals( expected, expanded.get( i ) );
                }
                assertEquals( contents, Files.readString( file ) );
            }
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
        }
    }


    @Test
    void queriesDefaultsOnlyForMissingFieldsAndPreservesNullsInBothModes( @TempDir Path directory ) throws Exception {
        String adapter = "defaultjson" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        Path file = directory.resolve( "defaults.json" );
        Files.writeString( file, "[]" );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "defaults" ).orElseThrow();
            for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
                Files.writeString( file, "[]" );
                String target = mode.equals( "ENTIRE_DOCUMENT" ) ? "entire_defaults" : "selected_defaults";
                var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
                var rules = HttpServer.mapper.readTree( """
                        {"mode":"%s","fields":[
                          {"type":"DOCUMENT_COPY_FIELD","sourcePath":["status"],"targetPath":["status"],"defaultValue":"unknown"},
                          {"type":"DOCUMENT_COPY_FIELD","sourcePath":["nickname"],"targetPath":["displayName"],"defaultValue":"unnamed"},
                          {"type":"DOCUMENT_COPY_FIELD","sourcePath":["metadata","count"],"targetPath":["metadata","count"],"defaultValue":42},
                          {"type":"DOCUMENT_COPY_FIELD","sourcePath":["optional"],"targetPath":["optional"],"defaultValue":null},
                          {"type":"DOCUMENT_CONVERT_FIELD","sourcePath":["count"],"targetPath":["convertedCount"],"targetType":"INTEGER","defaultValue":"unknown"}
                        ]}
                        """.formatted( mode ) );
                var created = post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                        "expectedRevision", draft.get( "revision" ).asText(), "mappingName", target + adapter,
                        "logicalCollectionName", target, "targetNamespaceId", source.namespaceId, "documentRules", rules ) );
                assertTrue( documents( adapter, target ).isEmpty() );
                String contents = "[{},{\"status\":null,\"nickname\":null,\"count\":null},{\"status\":\"ready\",\"nickname\":\"Ada\",\"other\":true,\"count\":\"12\"},"
                        + "{\"status\":false,\"nickname\":\"\",\"count\":\"bad\"},{\"status\":0,\"count\":42}]";
                Files.writeString( file, contents );
                var output = documents( adapter, target );
                assertEquals( 5, output.size() );
                assertEquals( "unknown", output.get( 0 ).get( "status" ).asText() );
                assertEquals( "unnamed", output.get( 0 ).get( "displayName" ).asText() );
                assertTrue( output.get( 1 ).get( "status" ).isNull() );
                assertTrue( output.get( 1 ).get( "displayName" ).isNull() );
                assertEquals( "ready", output.get( 2 ).get( "status" ).asText() );
                assertEquals( "Ada", output.get( 2 ).get( "displayName" ).asText() );
                assertEquals( mode.equals( "ENTIRE_DOCUMENT" ), output.get( 2 ).has( "other" ) );
                assertTrue( output.get( 3 ).get( "status" ).isBoolean() );
                assertFalse( output.get( 3 ).get( "status" ).asBoolean() );
                assertEquals( "", output.get( 3 ).get( "displayName" ).asText() );
                assertEquals( 0, output.get( 4 ).get( "status" ).asInt() );
                assertFalse( output.get( 0 ).has( "convertedCount" ) );
                assertTrue( output.get( 1 ).get( "convertedCount" ).isNull() );
                assertEquals( 12, output.get( 2 ).get( "convertedCount" ).asInt() );
                assertTrue( output.get( 3 ).get( "convertedCount" ).isTextual() );
                assertEquals( "unknown", output.get( 3 ).get( "convertedCount" ).asText() );
                assertEquals( 42, output.get( 4 ).get( "convertedCount" ).asInt() );
                assertTrue( output.stream().allMatch( document -> document.get( "metadata" ).get( "count" ).asInt() == 42
                        && document.get( "optional" ).isNull() ) );
                var originalDocuments = HttpServer.mapper.readTree( contents );
                for ( int i = 0; i < output.size(); i++ ) {
                    assertEquals( mode.equals( "ENTIRE_DOCUMENT" ) ? originalDocuments.get( i ).get( "nickname" ) : null, output.get( i ).get( "nickname" ) );
                }
                assertEquals( 1, query( "db." + target + ".find({\"status\":\"unknown\"})", adapter ).getData().length );
                assertEquals( created.get( "documentRules" ), post( "/getMapping", Map.of( "mappingId", created.get( "mappingId" ).asLong() ) ).get( "documentRules" ) );
                ((com.fasterxml.jackson.databind.node.ObjectNode) rules.get( "fields" ).get( 0 )).put( "defaultValue", "missing" );
                post( "/updateDocumentMapping", Map.of( "adapterId", adapterId, "mappingId", created.get( "mappingId" ).asLong(),
                        "expectedRevision", created.get( "revision" ).asText(), "mappingName", target + adapter,
                        "logicalCollectionName", target, "documentRules", rules ) );
                assertEquals( "missing", documents( adapter, target ).get( 0 ).get( "status" ).asText() );
                assertEquals( contents, Files.readString( file ) );
            }
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
        }
    }


    @Test
    void skipsArrayBlockedDefaultsWhenQueryingMappedCollections( @TempDir Path directory ) throws Exception {
        String adapter = "blockeddefaultjson" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        Path file = directory.resolve( "blocked_defaults.json" );
        String contents = """
                [{"values":[]}, {"values":["red",10,null]}, {"name":null,"values":[{"age":28},{"name":null}]},
                 {"values":{"age":28}}, {"values":{"name":null}}, {}, {"values":{"name":"Bob"}}]
                """;
        Files.writeString( file, contents );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "blocked_defaults" ).orElseThrow();
            var input = HttpServer.mapper.readTree( contents );
            for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
                String target = mode.equals( "ENTIRE_DOCUMENT" ) ? "entire_blocked" : "selected_blocked";
                var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
                var rules = HttpServer.mapper.readTree( """
                        {"mode":"%s","fields":[
                          {"type":"DOCUMENT_COPY_FIELD","sourcePath":["name"],"targetPath":["name"],"defaultValue":"unknown"},
                          {"type":"DOCUMENT_COPY_FIELD","sourcePath":["values","name"],"targetPath":["values","name"],"defaultValue":"unknown"}
                        ]}
                        """.formatted( mode ) );
                post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                        "expectedRevision", draft.get( "revision" ).asText(), "mappingName", target + adapter,
                        "logicalCollectionName", target, "targetNamespaceId", source.namespaceId, "documentRules", rules ) );
                var output = documents( adapter, target );
                assertEquals( 7, output.size() );
                for ( int i = 0; i < 3; i++ ) {
                    if ( mode.equals( "ENTIRE_DOCUMENT" ) ) {
                        assertEquals( input.get( i ).get( "values" ), output.get( i ).get( "values" ) );
                    } else {
                        assertFalse( output.get( i ).has( "values" ) );
                    }
                }
                assertEquals( "unknown", output.get( 0 ).get( "name" ).asText() );
                assertTrue( output.get( 2 ).get( "name" ).isNull() );
                assertEquals( "unknown", output.get( 3 ).get( "values" ).get( "name" ).asText() );
                assertTrue( output.get( 4 ).get( "values" ).get( "name" ).isNull() );
                assertEquals( "unknown", output.get( 5 ).get( "values" ).get( "name" ).asText() );
                assertEquals( "Bob", output.get( 6 ).get( "values" ).get( "name" ).asText() );
                assertEquals( 6, query( "db." + target + ".find({\"name\":\"unknown\"})", adapter ).getData().length );
                assertEquals( contents, Files.readString( file ) );
            }
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
        }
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


    @Test
    void returnsConfiguredConversionErrorsInShowDataAndNormalQueries( @TempDir Path directory ) throws Exception {
        String adapter = "docpreview" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        Path file = directory.resolve( "preview.json" );
        String contents = """
                [{"_id":"1","name":"Alice","amount":"bad","nested":{"score":"bad"},"literal":{"name":"bad"},"present":null,"items":[1,2]},
                 {"_id":"2","name":"12","amount":"3","nested":{"score":"4"},"literal":{"name":"5"},"items":[]},
                 {"_id":"3","name":"Bob","amount":"bad"},
                 {"_id":"4","name":null,"amount":null}]
                """;
        Files.writeString( file, contents );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "preview" ).orElseThrow();
            int pageSize = RuntimeConfig.UI_PAGE_SIZE.getInteger();
            RuntimeConfig.UI_PAGE_SIZE.setInteger( 2 );
            try {
                for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
                    Files.writeString( file, contents );
                    String target = mode.equals( "ENTIRE_DOCUMENT" ) ? "preview_entire" : "preview_selected";
                    var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
                    var rules = HttpServer.mapper.readTree( """
                            {"mode":"%s","fields":[
                              {"type":"DOCUMENT_COPY_FIELD","sourcePath":["_id"],"targetPath":["_id"]},
                              {"type":"DOCUMENT_CONVERT_FIELD","sourcePath":["name"],"targetPath":["convertedName"],"targetType":"BIGINT"},
                              {"type":"DOCUMENT_CONVERT_FIELD","sourcePath":["amount"],"targetPath":["amount"],"targetType":"BIGINT","defaultValue":"conversion failed"},
                              {"type":"DOCUMENT_COPY_FIELD","sourcePath":["missing"],"targetPath":["status"],"defaultValue":"unknown"},
                              {"type":"DOCUMENT_COPY_FIELD","sourcePath":["present"],"targetPath":["present"],"defaultValue":"fallback"},
                              {"type":"DOCUMENT_CONVERT_FIELD","sourcePath":["nested","score"],"targetPath":["result","score"],"targetType":"BIGINT"},
                              {"type":"DOCUMENT_CONVERT_FIELD","sourcePath":["literal","name"],"targetPath":["literalError"],"targetType":"BIGINT"},
                              {"type":"DOCUMENT_CONSTANT","targetPath":["system"],"value":"CRM"}
                            ]}
                            """.formatted( mode ) );
                    var created = post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                            "expectedRevision", draft.path( "revision" ).asText(), "mappingName", target + adapter,
                            "logicalCollectionName", target, "targetNamespaceId", source.namespaceId, "documentRules", rules ) );
                    long targetId = created.path( "targetEntityId" ).asLong();
                    var failed = showDocuments( adapter, targetId, 1, false );
                    assertTrue( failed.error.contains( "Alice" ) );
                    for ( var field : rules.path( "fields" ) ) {
                        if ( field.path( "type" ).asText().equals( "DOCUMENT_CONVERT_FIELD" ) && !field.has( "defaultValue" ) ) {
                            ((com.fasterxml.jackson.databind.node.ObjectNode) field).put( "errorAsDefault", true );
                        }
                    }
                    var updated = post( "/updateDocumentMapping", Map.of( "adapterId", adapterId, "mappingId", created.path( "mappingId" ).asLong(),
                            "expectedRevision", created.path( "revision" ).asText(), "mappingName", target + adapter,
                            "logicalCollectionName", target, "documentRules", rules ) );
                    assertTrue( updated.path( "documentRules" ).path( "fields" ).get( 1 ).path( "errorAsDefault" ).asBoolean() );
                    var first = showDocuments( adapter, targetId, 1, false );
                    assertNull( first.error );
                    assertEquals( 2, first.getData().length );
                    assertTrue( first.hasMore );
                    var one = HttpServer.mapper.readTree( first.getData()[0] );
                    var two = HttpServer.mapper.readTree( first.getData()[1] );
                    assertEquals( "conversion failed", one.path( "amount" ).asText() );
                    assertEquals( "unknown", one.path( "status" ).asText() );
                    assertTrue( one.path( "present" ).isNull() );
                    assertEquals( "CRM", one.path( "system" ).asText() );
                    assertEquals( 12, two.path( "convertedName" ).asLong() );
                    assertEquals( 3, two.path( "amount" ).asLong() );
                    assertEquals( "fallback", two.path( "present" ).asText() );
                    assertEquals( 4, two.path( "result" ).path( "score" ).asLong() );
                    assertEquals( 5, two.path( "literalError" ).asLong() );
                    assertTrue( one.path( "convertedName" ).path( "$conversionError" ).asText().contains( "Alice" ) );
                    assertTrue( one.path( "result" ).path( "score" ).path( "$conversionError" ).asText().contains( "nested.score" ) );
                    assertTrue( one.path( "literalError" ).path( "$conversionError" ).asText().contains( "literal.name" ) );
                    var second = showDocuments( adapter, targetId, 2, false );
                    assertEquals( 2, second.getData().length );
                    assertFalse( second.hasMore );
                    assertTrue( HttpServer.mapper.readTree( second.getData()[0] ).path( "convertedName" ).path( "$conversionError" ).asText().contains( "Bob" ) );
                    var four = HttpServer.mapper.readTree( second.getData()[1] );
                    assertTrue( four.path( "convertedName" ).isNull() );
                    assertTrue( four.path( "amount" ).isNull() );
                    var all = showDocuments( adapter, targetId, 1, true );
                    assertEquals( 4, all.getData().length );
                    var strictResponse = Unirest.post( "http://127.0.0.1:" + queryPort + "/mongo" )
                            .header( "Content-Type", "application/json" ).basicAuth( "pa", "" )
                            .body( HttpServer.mapper.writeValueAsString( Map.of( "query", "db." + target + ".find({})", "namespace", adapter ) ) ).asString();
                    var strict = HttpServer.mapper.readValue( strictResponse.getBody(), DocResult[].class );
                    assertNull( strict[0].error );
                    assertEquals( 4, strict[0].getData().length );
                    assertEquals( one, HttpServer.mapper.readTree( strict[0].getData()[0] ) );
                    ((com.fasterxml.jackson.databind.node.ArrayNode) rules.get( "fields" )).add( HttpServer.mapper.readTree(
                            "{\"type\":\"DOCUMENT_UNWIND_FIELD\",\"sourcePath\":[\"items\"],\"targetPath\":[\"item\"]}" ) );
                    post( "/updateDocumentMapping", Map.of( "adapterId", adapterId, "mappingId", created.path( "mappingId" ).asLong(),
                            "expectedRevision", updated.path( "revision" ).asText(), "mappingName", target + adapter,
                            "logicalCollectionName", target, "documentRules", rules ) );
                    var unwound = showDocuments( adapter, targetId, 1, true );
                    // Entire-document output preserves documents with a missing unwind field.
                    assertEquals( mode.equals( "ENTIRE_DOCUMENT" ) ? 4 : 2, unwound.getData().length );
                    for ( int i = 0; i < 2; i++ ) {
                        var expected = one.deepCopy();
                        ((com.fasterxml.jackson.databind.node.ObjectNode) expected).put( "item", i + 1 );
                        assertEquals( expected, HttpServer.mapper.readTree( unwound.getData()[i] ) );
                    }
                    if ( mode.equals( "ENTIRE_DOCUMENT" ) ) {
                        assertEquals( HttpServer.mapper.readTree( second.getData()[0] ), HttpServer.mapper.readTree( unwound.getData()[2] ) );
                        assertEquals( HttpServer.mapper.readTree( second.getData()[1] ), HttpServer.mapper.readTree( unwound.getData()[3] ) );
                    }
                    Files.writeString( file, "[]" );
                    var empty = showDocuments( adapter, targetId, 1, false );
                    assertEquals( 0, empty.getData().length );
                    assertEquals( 0, empty.highestPage );
                }
            } finally {
                RuntimeConfig.UI_PAGE_SIZE.setInteger( pageSize );
            }
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
        }
    }


    @Test
    void filtersOnlyEmptyFinalDocumentsAndPersistsOutputOptions( @TempDir Path directory ) throws Exception {
        String adapter = "docoutput" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        Path file = directory.resolve( "output.json" );
        String contents = """
                [{},{"keep":null},{"keep":[]},{"keep":{}},{"keep":"bad"},{"keep":"12"},{"other":1}]
                """;
        Files.writeString( file, contents );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "output" ).orElseThrow();
            for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
                Files.writeString( file, contents );
                String target = mode.equals( "ENTIRE_DOCUMENT" ) ? "entire_output" : "selected_output";
                var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
                assertTrue( draft.path( "documentRules" ).path( "includeEmptyDocuments" ).asBoolean() );
                String copy = """
                        [{"type":"DOCUMENT_COPY_FIELD","sourcePath":["keep"],"targetPath":["keep"]}]
                        """;
                String fields = mode.equals( "ENTIRE_DOCUMENT" ) ? "[]" : copy;
                var created = post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                        "expectedRevision", draft.path( "revision" ).asText(), "mappingName", target + adapter, "logicalCollectionName", target,
                        "targetNamespaceId", source.namespaceId, "documentRules", Map.of( "mode", mode, "fields", HttpServer.mapper.readTree( fields ) ) ) );
                long mappingId = created.path( "mappingId" ).asLong();
                long targetId = created.path( "targetEntityId" ).asLong();
                assertEquals( 7, documents( adapter, target ).size() );
                Map<String, Object> request = new java.util.HashMap<>( Map.of( "adapterId", adapterId, "mappingId", mappingId,
                        "expectedRevision", created.path( "revision" ).asText(), "mappingName", target + adapter, "logicalCollectionName", target ) );
                var filtered = updateDocumentOutput( request, mode, false, fields );
                assertFalse( filtered.path( "documentRules" ).path( "includeEmptyDocuments" ).asBoolean() );
                assertFalse( Catalog.snapshot().mappings().getMapping( mappingId ).orElseThrow().includeEmptyDocuments() );
                assertFalse( created.path( "revision" ).asText().equals( filtered.path( "revision" ).asText() ) );
                int nonempty = mode.equals( "ENTIRE_DOCUMENT" ) ? 6 : 5;
                var output = documents( adapter, target );
                assertEquals( nonempty, output.size() );
                assertTrue( output.stream().noneMatch( JsonNode::isEmpty ) );
                assertTrue( output.stream().anyMatch( value -> value.path( "keep" ).isNull() ) );
                assertTrue( output.stream().anyMatch( value -> value.path( "keep" ).isArray() && value.path( "keep" ).isEmpty() ) );
                assertTrue( output.stream().anyMatch( value -> value.path( "keep" ).isObject() && value.path( "keep" ).isEmpty() ) );
                var shown = showDocuments( adapter, targetId, 1, true );
                assertNull( shown.error );
                assertEquals( nonempty, shown.getData().length );
                request.remove( "documentRules" );
                request.put( "mappingName", "Renamed " + target + adapter );
                var renamed = post( "/updateDocumentMapping", request );
                request.put( "expectedRevision", renamed.path( "revision" ).asText() );
                assertFalse( renamed.path( "documentRules" ).path( "includeEmptyDocuments" ).asBoolean() );
                assertEquals( nonempty, documents( adapter, target ).size() );
                updateDocumentOutput( request, mode, false, """
                        [{"type":"DOCUMENT_COPY_FIELD","sourcePath":["keep"],"targetPath":["keep"],"defaultValue":"unknown"}]
                        """ );
                assertEquals( 7, documents( adapter, target ).size() );
                updateDocumentOutput( request, mode, false, """
                        [{"type":"DOCUMENT_CONSTANT","targetPath":["system"],"value":"CRM"}]
                        """ );
                assertEquals( 7, documents( adapter, target ).size() );
                String conversion = """
                        [{"type":"DOCUMENT_CONVERT_FIELD","sourcePath":["keep"],"targetPath":["converted"],"targetType":"INTEGER"%s}]
                        """;
                updateDocumentOutput( request, mode, false, conversion.formatted( ",\"errorAsDefault\":true" ) );
                output = documents( adapter, target );
                assertEquals( nonempty, output.size() );
                assertTrue( output.stream().anyMatch( value -> value.path( "converted" ).has( "$conversionError" ) ) );
                assertTrue( output.stream().anyMatch( value -> value.path( "converted" ).isNull() ) );
                updateDocumentOutput( request, mode, false, conversion.formatted( ",\"defaultValue\":\"failed\"" ) );
                assertTrue( documents( adapter, target ).stream().anyMatch( value -> value.path( "converted" ).asText().equals( "failed" ) ) );
                updateDocumentOutput( request, mode, false, conversion.formatted( "" ) );
                var failure = Unirest.post( "http://127.0.0.1:" + queryPort + "/mongo" ).header( "Content-Type", "application/json" ).basicAuth( "pa", "" )
                        .body( HttpServer.mapper.writeValueAsString( Map.of( "query", "db." + target + ".find({})", "namespace", adapter ) ) ).asString();
                assertTrue( HttpServer.mapper.readValue( failure.getBody(), DocResult[].class )[0].error.contains( "cannot convert" ) );
                fields = mode.equals( "ENTIRE_DOCUMENT" ) ? """
                        [{"type":"DOCUMENT_EXCLUDE_FIELD","sourcePath":["keep"]},{"type":"DOCUMENT_EXCLUDE_FIELD","sourcePath":["other"]}]
                        """ : "[]";
                updateDocumentOutput( request, mode, false, fields );
                assertTrue( documents( adapter, target ).isEmpty() );
                updateDocumentOutput( request, mode, true, fields );
                output = documents( adapter, target );
                assertEquals( 7, output.size() );
                assertTrue( output.stream().allMatch( JsonNode::isEmpty ) );
                assertEquals( contents, Files.readString( file ) );
                Files.writeString( file, """
                        [{},{"items":[]},{"items":[null,{},1]}]
                        """ );
                updateDocumentOutput( request, mode, false, """
                        [{"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["items"],"targetPath":["item"]}]
                        """ );
                output = documents( adapter, target );
                assertEquals( 3, output.size() );
                assertTrue( output.stream().noneMatch( JsonNode::isEmpty ) );
                assertTrue( output.stream().anyMatch( value -> value.path( "item" ).isNull() ) );
                assertTrue( output.stream().anyMatch( value -> value.path( "item" ).isObject() && value.path( "item" ).isEmpty() ) );
                Files.writeString( file, "[]" );
                updateDocumentOutput( request, mode, false, """
                        [{"type":"DOCUMENT_CONSTANT","targetPath":["system"],"value":"CRM"}]
                        """ );
                assertTrue( documents( adapter, target ).isEmpty() );
            }
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
        }
    }


    @Test
    void unwindsFieldsSequentiallyAndMapsOtherFieldsFromTheSource( @TempDir Path directory ) throws Exception {
        String adapter = "independentjson" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        Path file = directory.resolve( "lists.json" );
        Files.writeString( file, """
                [{"numbers":[1,2,3,4]},{"colors":["red","green","blue","black"]}]
                """ );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "lists" ).orElseThrow();
            var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
            String fields = """
                    [{"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["numbers"],"targetPath":["number"]},
                     {"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["colors"],"targetPath":["color"]}]
                    """;
            var created = post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                    "expectedRevision", draft.path( "revision" ).asText(), "mappingName", "Independent lists", "logicalCollectionName", "unwound_lists",
                    "targetNamespaceId", source.namespaceId, "documentRules", Map.of( "mode", "SELECTED_FIELDS", "fields", HttpServer.mapper.readTree( fields ) ) ) );
            // Each source row lacks one of the arrays, so sequential Unwinds produce no combinations.
            var output = documents( adapter, "unwound_lists" );
            assertTrue( output.isEmpty() );
            assertEquals( 0, showDocuments( adapter, created.path( "targetEntityId" ).asLong(), 1, true ).getData().length );

            String contents = """
                    [{"numbers":[1,2],"colors":["red","blue"],"people":[{"name":"Alice"},{"name":"Bob"}],"amount":"42"}]
                    """;
            Files.writeString( file, contents );
            fields = """
                    [{"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["numbers"],"targetPath":["number"]},
                     {"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["colors"],"targetPath":["color"]},
                     {"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["people"],"targetPath":["result","person"]},
                     {"type":"DOCUMENT_COPY_FIELD","sourcePath":["numbers"],"targetPath":["originalNumbers"]},
                     {"type":"DOCUMENT_CONVERT_FIELD","sourcePath":["amount"],"targetPath":["amount"],"targetType":"INTEGER"},
                     {"type":"DOCUMENT_CONSTANT","targetPath":["system"],"value":"TEST"}]
                    """;
            Map<String, Object> request = new java.util.HashMap<>( Map.of( "adapterId", adapterId, "mappingId", created.path( "mappingId" ).asLong(),
                    "expectedRevision", created.path( "revision" ).asText(), "mappingName", "Independent lists", "logicalCollectionName", "unwound_lists" ) );
            for ( String mode : List.of( "SELECTED_FIELDS", "ENTIRE_DOCUMENT" ) ) {
                var ordinaryFields = HttpServer.mapper.createArrayNode();
                for ( var field : HttpServer.mapper.readTree( fields ) ) {
                    if ( !field.path( "type" ).asText().equals( "DOCUMENT_UNWIND_FIELD" ) ) {
                        ordinaryFields.add( field );
                    }
                }
                updateDocumentOutput( request, mode, true, ordinaryFields.toString() );
                var ordinary = documents( adapter, "unwound_lists" );
                updateDocumentOutput( request, mode, true, fields );
                output = documents( adapter, "unwound_lists" );
                assertEquals( 8, output.size() );
                for ( var document : output ) {
                    assertEquals( HttpServer.mapper.readTree( "[1,2]" ), document.path( "originalNumbers" ) );
                    assertEquals( 42, document.path( "amount" ).asInt() );
                    assertTrue( document.path( "amount" ).isNumber() );
                    assertEquals( "TEST", document.path( "system" ).asText() );
                    assertTrue( document.has( "number" ) && document.has( "color" ) && document.has( "result" ) );
                    assertEquals( mode.equals( "ENTIRE_DOCUMENT" ), document.has( "numbers" ) );
                }
                assertEquals( 4, output.stream().filter( document -> document.path( "number" ).asInt() == 1 ).count() );
                assertEquals( 4, output.stream().filter( document -> document.path( "result" ).path( "person" ).path( "name" ).asText().equals( "Alice" ) ).count() );
                assertEquals( 8, query( "db.unwound_lists.find({\"system\":\"TEST\"})", adapter ).getData().length );
                assertEquals( 8, showDocuments( adapter, created.path( "targetEntityId" ).asLong(), 1, true ).getData().length );
                assertEquals( contents, Files.readString( file ) );
                assertEquals( HttpServer.mapper.readTree( contents ), HttpServer.mapper.valueToTree( documents( adapter, "lists" ) ) );
            }

            fields = """
                    [{"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["numbers"],"targetPath":["number"]},
                     {"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["numbers"],"targetPath":["alias"]}]
                    """;
            updateDocumentOutput( request, "SELECTED_FIELDS", true, fields );
            assertEquals( HttpServer.mapper.readTree( "[{\"number\":1,\"alias\":1},{\"number\":1,\"alias\":2},{\"number\":2,\"alias\":1},{\"number\":2,\"alias\":2}]" ),
                    HttpServer.mapper.valueToTree( documents( adapter, "unwound_lists" ) ) );
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
        }
    }


    @Test
    void consoleHonorsExplicitLimitsAboveAndBelowItsDefaultPageSize( @TempDir Path directory ) throws Exception {
        String adapter = "limitjson" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        Path file = directory.resolve( "limits.json" );
        Files.writeString( file, HttpServer.mapper.writeValueAsString( List.of( Map.of( "numbers", java.util.stream.IntStream.range( 0, 125 ).boxed().toList() ) ) ) );
        int previousPageSize = RuntimeConfig.UI_PAGE_SIZE.getInteger();
        RuntimeConfig.UI_PAGE_SIZE.setInteger( 10 );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "limits" ).orElseThrow();
            var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
            post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                    "expectedRevision", draft.path( "revision" ).asText(), "mappingName", "Limited " + adapter, "logicalCollectionName", "limited_mapped",
                    "targetNamespaceId", source.namespaceId, "documentRules", Map.of( "mode", "SELECTED_FIELDS", "fields", List.of(
                            Map.of( "type", "DOCUMENT_UNWIND_FIELD", "sourcePath", List.of( "numbers" ), "targetPath", List.of( "number" ) ) ) ) ) );
            String query = adapter + ".limited_mapped.find()";
            var defaultResult = consoleQuery( adapter, query );
            assertNull( defaultResult.error );
            assertEquals( 10, defaultResult.getData().length );
            assertTrue( defaultResult.hasMore );
            for ( int limit : List.of( 100, 3, 200 ) ) {
                var result = consoleQuery( adapter, query + ".limit(" + limit + ")" );
                assertNull( result.error );
                assertEquals( Math.min( limit, 125 ), result.getData().length );
                assertFalse( result.hasMore );
            }
            assertEquals( 10, consoleQuery( adapter, query ).getData().length );
        } finally {
            RuntimeConfig.UI_PAGE_SIZE.setInteger( previousPageSize );
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
        }
    }


    @Test
    void expandsNestedSourcePathsOneLevelPerStageAndPreservesMappedFields( @TempDir Path directory ) throws Exception {
        String adapter = "deepjson" + UUID.randomUUID().toString().replace( "-", "" ).substring( 0, 8 );
        Path file = directory.resolve( "deep.json" );
        String contents = """
                [{},{"id":"one","alias":"old","amount":"42","system":"ERP","hidden":"source","numbers":[[1,2,3],[10,[20,30]]],
                  "persons":[{"addresses":[{"city":"Basel"},{"city":"Berlin"}]},
                             {"addresses":[{"city":"Bern"},{"city":"Zurich"}]},
                             {},null,{"addresses":[]},{"addresses":null}]}]
                """;
        Files.writeString( file, contents );
        try {
            String settings = HttpServer.mapper.writeValueAsString( Map.of( "method", "link", "directoryName", file.toString(), "url", file.toUri().toString() ) );
            execute( "ALTER ADAPTERS ADD \"" + adapter + "\" USING 'JSON' AS 'Source' WITH '" + settings.replace( "'", "''" ) + "'" );
            long adapterId = Catalog.snapshot().getAdapter( adapter ).orElseThrow().id;
            var source = Catalog.snapshot().doc().getCollection( Catalog.snapshot().getNamespace( adapter ).orElseThrow().id, "deep" ).orElseThrow();
            for ( String mode : List.of( "SELECTED_FIELDS", "ENTIRE_DOCUMENT" ) ) {
                String target = mode.equals( "ENTIRE_DOCUMENT" ) ? "deep_entire" : "deep_selected";
                var draft = post( "/getDocumentMappingDraft", Map.of( "adapterId", adapterId, "sourceEntityId", source.id ) );
                var fields = HttpServer.mapper.readTree( """
                        [{"type":"DOCUMENT_COPY_FIELD","sourcePath":["id"],"targetPath":["id"]},
                         {"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["persons","*","addresses"],"targetPath":["address"]},
                         {"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["numbers"],"targetPath":["number"]},
                         {"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["persons","*","addresses","*","city"],"targetPath":["city"]}]
                        """ );
                var created = post( "/createDocumentMapping", Map.of( "adapterId", adapterId, "sourceEntityId", source.id,
                        "expectedRevision", draft.path( "revision" ).asText(), "mappingName", target, "logicalCollectionName", target,
                        "targetNamespaceId", source.namespaceId, "documentRules", Map.of( "mode", mode, "includeEmptyDocuments", false, "fields", fields ) ) );
                assertEquals( fields, created.path( "documentRules" ).path( "fields" ) );
                var output = documents( adapter, target );
                assertEquals( 32, output.size() );
                assertTrue( output.stream().allMatch( document -> document.path( "id" ).asText().equals( "one" ) ) );
                assertTrue( output.stream().allMatch( document -> document.path( "address" ).isObject() && document.path( "number" ).isArray() && document.path( "city" ).isTextual() ) );
                assertEquals( 8, query( "db." + target + ".find({\"address.city\":\"Basel\"})", adapter ).getData().length );
                assertEquals( 32, showDocuments( adapter, created.path( "targetEntityId" ).asLong(), 1, true ).getData().length );
                if ( mode.equals( "ENTIRE_DOCUMENT" ) ) {
                    assertEquals( HttpServer.mapper.readTree( contents ).get( 1 ).path( "numbers" ), output.get( 0 ).path( "numbers" ) );
                    var updatedFields = fields.deepCopy();
                    ((com.fasterxml.jackson.databind.node.ArrayNode) updatedFields).addAll( (com.fasterxml.jackson.databind.node.ArrayNode) HttpServer.mapper.readTree( """
                            [{"type":"DOCUMENT_COPY_FIELD","sourcePath":["id"],"targetPath":["alias"]},
                             {"type":"DOCUMENT_COPY_FIELD","sourcePath":["alias"],"targetPath":["originalAlias"]},
                             {"type":"DOCUMENT_CONVERT_FIELD","sourcePath":["amount"],"targetPath":["amount"],"targetType":"INTEGER"},
                             {"type":"DOCUMENT_CONSTANT","targetPath":["system"],"value":"CRM"},
                             {"type":"DOCUMENT_CONSTANT","targetPath":["hidden"],"value":"written"},
                             {"type":"DOCUMENT_EXCLUDE_FIELD","sourcePath":["hidden"]},
                             {"type":"DOCUMENT_EXCLUDE_FIELD","sourcePath":["numbers"]},
                             {"type":"DOCUMENT_EXCLUDE_FIELD","sourcePath":["persons","*","addresses"]}]
                            """ ) );
                    post( "/updateDocumentMapping", Map.of( "adapterId", adapterId, "mappingId", created.path( "mappingId" ).asLong(),
                            "expectedRevision", created.path( "revision" ).asText(), "mappingName", target, "logicalCollectionName", target,
                            "documentRules", Map.of( "mode", mode, "includeEmptyDocuments", false, "fields", updatedFields ) ) );
                    var updatedOutput = documents( adapter, target );
                    assertEquals( 32, updatedOutput.size() );
                    for ( var document : updatedOutput ) {
                        assertEquals( "one", document.path( "alias" ).asText() );
                        assertEquals( "old", document.path( "originalAlias" ).asText() );
                        assertEquals( 42, document.path( "amount" ).asInt() );
                        assertEquals( "CRM", document.path( "system" ).asText() );
                        assertFalse( document.has( "hidden" ) || document.has( "numbers" ) );
                        assertTrue( document.has( "address" ) && document.has( "number" ) && document.has( "city" ) );
                    }
                } else {
                    assertFalse( output.get( 0 ).has( "persons" ) );
                }
            }
            assertEquals( HttpServer.mapper.readTree( contents ), HttpServer.mapper.valueToTree( documents( adapter, "deep" ) ) );
            assertEquals( contents, Files.readString( file ) );
        } finally {
            if ( Catalog.snapshot().getAdapter( adapter ).isPresent() ) {
                execute( "ALTER ADAPTERS DROP \"" + adapter + "\"" );
            }
        }
    }


    private static JsonNode updateDocumentOutput( Map<String, Object> request, String mode, boolean includeEmptyDocuments, String fields ) throws Exception {
        request.put( "documentRules", Map.of( "mode", mode, "fields", HttpServer.mapper.readTree( fields ), "includeEmptyDocuments", includeEmptyDocuments ) );
        var result = post( "/updateDocumentMapping", request );
        request.put( "expectedRevision", result.path( "revision" ).asText() );
        return result;
    }


    private static DocResult showDocuments( String namespace, long entityId, int page, boolean noLimit ) throws Exception {
        return webSocketRequest( Map.of( "type", "EntityRequest", "namespace", namespace,
                "entityId", entityId, "currentPage", page, "noLimit", noLimit ) );
    }


    private static DocResult consoleQuery( String namespace, String query ) throws Exception {
        return webSocketRequest( Map.of( "type", "QueryRequest", "namespace", namespace,
                "language", "mongo", "query", query, "noLimit", false ) );
    }


    private static DocResult webSocketRequest( Map<String, Object> request ) throws Exception {
        return HttpServer.mapper.treeToValue( webSocketResult( request ), DocResult.class );
    }


    private static JsonNode webSocketResult( Map<String, Object> request ) throws Exception {
        var result = new CompletableFuture<JsonNode>();
        var listener = new WebSocket.Listener() {
            private final StringBuilder message = new StringBuilder();

            @Override
            public void onOpen( WebSocket socket ) {
                socket.request( 1 );
            }

            @Override
            public CompletionStage<?> onText( WebSocket socket, CharSequence data, boolean last ) {
                message.append( data );
                if ( last ) {
                    try {
                        var response = HttpServer.mapper.readTree( message.toString() );
                        if ( response.isArray() ) {
                            assertEquals( 1, response.size() );
                            response = response.get( 0 );
                        }
                        if ( response.has( "data" ) || response.hasNonNull( "error" ) ) {
                            result.complete( response );
                        }
                    } catch ( Exception e ) {
                        result.completeExceptionally( e );
                    }
                    message.setLength( 0 );
                }
                socket.request( 1 );
                return CompletableFuture.completedFuture( null );
            }

            @Override
            public void onError( WebSocket socket, Throwable error ) {
                result.completeExceptionally( error );
            }
        };
        var socket = HttpClient.newHttpClient().newWebSocketBuilder()
                .buildAsync( URI.create( "ws://127.0.0.1:" + RuntimeConfig.WEBUI_SERVER_PORT.getInteger() + "/webSocket" ), listener ).join();
        try {
            socket.sendText( HttpServer.mapper.writeValueAsString( request ), true ).join();
            return result.get( 30, TimeUnit.SECONDS );
        } finally {
            socket.sendClose( WebSocket.NORMAL_CLOSURE, "Test completed" ).join();
        }
    }


    static HttpResponse<String> request( String route, Object body ) throws Exception {
        return Unirest.post( "http://127.0.0.1:" + RuntimeConfig.WEBUI_SERVER_PORT.getInteger() + route )
                .header( "Content-Type", "application/json" ).basicAuth( "pa", "" )
                .body( HttpServer.mapper.writeValueAsString( body ) ).asString();
    }


    static JsonNode post( String route, Object body ) throws Exception {
        var response = request( route, body );
        assertEquals( 200, response.getStatus(), response.getBody() );
        return HttpServer.mapper.readTree( response.getBody() );
    }


    static void execute( String sql ) throws Exception {
        Class.forName( "org.polypheny.jdbc.PolyphenyDriver" );
        try ( Connection connection = DriverManager.getConnection( "jdbc:polypheny://localhost:" + jdbcPort + "/?strict=false", "pa", "" );
                var statement = connection.createStatement() ) {
            connection.setAutoCommit( false );
            statement.execute( sql );
            connection.commit();
        }
    }


    static DocResult query( String query, String namespace ) throws Exception {
        var result = queryResult( query, namespace );
        assertNull( result.error, result.error );
        return result;
    }


    static DocResult queryResult( String query, String namespace ) throws Exception {
        var response = Unirest.post( "http://127.0.0.1:" + queryPort + "/mongo" )
                .header( "Content-Type", "application/json" ).basicAuth( "pa", "" )
                .body( HttpServer.mapper.writeValueAsString( Map.of( "query", query, "namespace", namespace ) ) ).asString();
        assertEquals( 200, response.getStatus(), response.getBody() );
        var results = HttpServer.mapper.readValue( response.getBody(), DocResult[].class );
        assertEquals( 1, results.length, response.getBody() );
        return results[0];
    }

}

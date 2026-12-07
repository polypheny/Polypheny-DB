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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.webui.HttpServer;
import org.polypheny.db.webui.models.mapping.MappingModel.DocumentSchemaField;
import org.polypheny.db.webui.models.requests.MappingRequest.DocumentSchemaRequest;


class DocumentSchemaDiscoveryTest {

    @BeforeAll
    static void initializeHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void discoversHeterogeneousDocumentsSubtreesNullsLiteralKeysAndArrayElements() {
        var rows = rows( "{\"customer\":{\"name\":\"Ada\"},\"empty\":{},\"items\":[{\"secret\":1}],\"a.b\":null}",
                "{\"customer\":{\"name\":null,\"city\":\"Basel\"},\"flag\":true}" );
        var original = rows.get( 0 ).get( 0 ).toJson();
        var schema = DocumentSchemaDiscovery.buildSchema( rows, 100, 32, 1000, 10000 );
        var fields = schema.fields().stream().collect( Collectors.toMap( DocumentSchemaField::path, DocumentSchemaField::types ) );
        assertEquals( List.of( "NULL", "VARCHAR" ), fields.get( List.of( "customer", "name" ) ) );
        assertEquals( List.of( "DOCUMENT" ), fields.get( List.of( "customer" ) ) );
        assertEquals( List.of( "DOCUMENT" ), fields.get( List.of( "empty" ) ) );
        assertEquals( List.of( "NULL" ), fields.get( List.of( "a.b" ) ) );
        assertEquals( List.of( "ARRAY" ), fields.get( List.of( "items" ) ) );
        assertFalse( fields.containsKey( List.of( "items", "secret" ) ) );
        assertEquals( List.of( "DOCUMENT" ), fields.get( List.of( "items", "*" ) ) );
        assertEquals( List.of( "INTEGER" ), fields.get( List.of( "items", "*", "secret" ) ) );
        assertTrue( fields.containsKey( List.of( "customer", "city" ) ) );
        assertEquals( 2, schema.sampledDocuments() );
        assertFalse( schema.truncated() );
        assertEquals( original, rows.get( 0 ).get( 0 ).toJson() );
    }


    @Test
    void stopsAtTheRequestedDocumentCountAndHandlesEmptyCollections() {
        var schema = DocumentSchemaDiscovery.buildSchema( rows( "{\"first\":1}", "{\"later\":true}" ), 1, 32, 1000, 10000 );
        assertEquals( List.of( List.of( "first" ) ), schema.fields().stream().map( DocumentSchemaField::path ).toList() );
        assertEquals( 1, schema.sampledDocuments() );
        var empty = DocumentSchemaDiscovery.buildSchema( List.of(), 100, 32, 1000, 10000 );
        assertEquals( 0, empty.sampledDocuments() );
        assertTrue( empty.fields().isEmpty() );
        assertFalse( empty.truncated() );
    }


    @Test
    void boundsDepthPathsAndInspectionWorkAndReportsTruncation() {
        var deep = DocumentSchemaDiscovery.buildSchema( rows( "{\"a\":{\"b\":{\"c\":1}}}" ), 10, 2, 1000, 10000 );
        assertEquals( 2, deep.fields().size() );
        assertTrue( deep.truncated() );
        var wide = DocumentSchemaDiscovery.buildSchema( rows( "{\"a\":1,\"b\":2,\"c\":3}" ), 10, 32, 2, 10000 );
        assertEquals( 2, wide.fields().size() );
        assertTrue( wide.truncated() );
        var bounded = DocumentSchemaDiscovery.buildSchema( rows( "{\"a\":1,\"b\":2,\"c\":3}" ), 10, 32, 1000, 2 );
        assertEquals( 2, bounded.fields().size() );
        assertTrue( bounded.truncated() );
    }


    @Test
    void validatesSampleSizesAndRejectsFractionalOrMissingRequestLimits() {
        for ( int size : new int[]{ 0, -1, 1001 } ) {
            assertThrows( MappingValidationException.class, () -> DocumentSchemaDiscovery.validateSampleSize( size ) );
        }
        DocumentSchemaDiscovery.validateSampleSize( 1000 );
        for ( String request : List.of( "{\"adapterId\":1,\"sourceEntityId\":2}",
                "{\"adapterId\":1,\"sourceEntityId\":2,\"sampleSize\":1.5}",
                "{\"adapterId\":1,\"sourceEntityId\":2,\"sampleSize\":null}" ) ) {
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( request, DocumentSchemaRequest.class ) );
        }
    }


    @Test
    void exposesOnlyFieldsSampledDocumentsAndTruncationWithTheProductionJsonMapper() throws Exception {
        var schema = DocumentSchemaDiscovery.buildSchema( rows( "{\"a.b\":{\"name\":\"Ada\"}}" ), 1, 32, 1000, 10000 );
        var json = HttpServer.mapper.readTree( HttpServer.mapper.writeValueAsString( schema ) );
        assertEquals( 1, json.get( "sampledDocuments" ).asInt() );
        assertEquals( 3, json.size() );
        assertFalse( json.get( "truncated" ).asBoolean() );
        assertEquals( "a.b", json.get( "fields" ).get( 0 ).get( "path" ).get( 0 ).asText() );
        assertEquals( "DOCUMENT", json.get( "fields" ).get( 0 ).get( "types" ).get( 0 ).asText() );
    }


    @Test
    void combinesElementTypesAndFieldsAcrossNestedAndMixedArrays() {
        var schema = DocumentSchemaDiscovery.buildSchema( rows( "{\"addresses\":[{\"city\":\"Bern\",\"number\":1},{\"city\":null,\"number\":\"2\"},null,7],\"matrix\":[[1,\"2\"],[]],\"empty\":[]}" ), 1, 32, 1000, 10000 );
        var fields = schema.fields().stream().collect( Collectors.toMap( DocumentSchemaField::path, DocumentSchemaField::types ) );
        assertEquals( List.of( "DOCUMENT", "INTEGER", "NULL" ), fields.get( List.of( "addresses", "*" ) ) );
        assertEquals( List.of( "NULL", "VARCHAR" ), fields.get( List.of( "addresses", "*", "city" ) ) );
        assertEquals( List.of( "INTEGER", "VARCHAR" ), fields.get( List.of( "addresses", "*", "number" ) ) );
        assertEquals( List.of( "ARRAY" ), fields.get( List.of( "matrix", "*" ) ) );
        assertEquals( List.of( "INTEGER", "VARCHAR" ), fields.get( List.of( "matrix", "*", "*" ) ) );
        assertEquals( List.of( "ARRAY" ), fields.get( List.of( "empty" ) ) );
        assertFalse( schema.truncated() );
    }


    @Test
    void boundsWorkAndDepthWhenInspectingArrayElements() {
        var rows = rows( "{\"items\":[{\"city\":\"Bern\"},{\"city\":\"Zurich\"}]}" );
        var bounded = DocumentSchemaDiscovery.buildSchema( rows, 1, 32, 1000, 3 );
        assertTrue( bounded.truncated() );
        var depth = DocumentSchemaDiscovery.buildSchema( rows, 1, 2, 1000, 10000 );
        assertEquals( 2, depth.fields().size() );
        assertTrue( depth.truncated() );
        var paths = DocumentSchemaDiscovery.buildSchema( rows, 1, 32, 2, 10000 );
        assertEquals( 2, paths.fields().size() );
        assertTrue( paths.truncated() );
    }


    private static List<List<PolyValue>> rows( String... documents ) {
        return java.util.Arrays.stream( documents ).map( document -> List.of( PolyValue.fromJson( document ) ) ).toList();
    }
}

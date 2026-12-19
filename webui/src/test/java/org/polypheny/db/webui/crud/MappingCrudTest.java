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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.javalin.http.Context;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.catalogs.RelAdapterCatalog;
import org.polypheny.db.catalog.entity.LogicalAdapter.AdapterType;
import org.polypheny.db.catalog.entity.LogicalAdapter;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.entity.mapping.rules.RelColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.catalog.impl.PolyCatalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.catalog.logistic.PlacementType;
import org.polypheny.db.catalog.mapping.RelMappingState;
import org.polypheny.db.ddl.DocumentMappingUpdate;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.webui.HttpServer;
import org.polypheny.db.webui.models.mapping.MappingModel;
import org.polypheny.db.webui.models.requests.MappingRequest.DetailRequest;
import org.polypheny.db.webui.models.requests.MappingRequest.DocumentCreateRequest;
import org.polypheny.db.webui.models.requests.MappingRequest.DocumentDraftRequest;
import org.polypheny.db.webui.models.requests.MappingRequest.DocumentUpdateRequest;
import org.polypheny.db.webui.models.requests.MappingRequest.MappingIdRequest;
import org.polypheny.db.webui.models.requests.MappingRequest.RelCreateRequest;
import org.polypheny.db.webui.models.requests.MappingRequest.RelUpdateRequest;
import org.polypheny.db.webui.models.requests.MappingRequest.RemoveRequest;


class MappingCrudTest {

    @Test
    void serializesEveryRulesDeclaredTypeCapabilities() {
        for ( var definition : org.polypheny.db.algebra.mapping.RuleRepository.definitions() ) {
            var option = HttpServer.mapper.valueToTree( MappingModel.RuleOption.from( definition ) );
            assertEquals( definition.id(), option.path( "type" ).asText() );
            assertEquals( HttpServer.mapper.valueToTree( definition.supportedTargetTypes() ), option.path( "supportedTargetTypes" ) );
            assertEquals( HttpServer.mapper.valueToTree( definition.supportedDefaultTypes() ), option.path( "supportedDefaultTypes" ) );
            assertEquals( HttpServer.mapper.valueToTree( definition.supportedConstantTypes() ), option.path( "supportedConstantTypes" ) );
        }
    }

    @Test
    void parsesRelationalConstantsAndRoundTripsScalarValuesAndIdentities() throws Exception {
        for ( String value : List.of( "\"CRM\"", "\"\"", "0", "false", "null", "42.50", "2147483648" ) ) {
            var request = MappingCrud.parseRequest( """
                    {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Constants","logicalTableName":"constants",
                     "columns":[],"constants":[{"logicalColumnId":99,"logicalName":"origin","value":%s}]}
                    """.formatted( value ), RelUpdateRequest.class );
            var constant = request.toCommand().constants().get( 0 );
            constant.validatedValue( "constants.0" );
            var json = HttpServer.mapper.valueToTree( MappingModel.ConstantColumn.from( constant ) );
            assertEquals( 99, json.path( "logicalColumnId" ).asLong() );
            assertEquals( "origin", json.path( "logicalName" ).asText() );
            assertTrue( json.has( "value" ) );
            assertEquals( constant, HttpServer.mapper.treeToValue( json, MappingModel.ConstantColumn.class ).toCommand( "constants.0" ) );
        }
    }

    @BeforeAll
    static void initializeTestHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void parsesAndSerializesDocumentModesPathsAndConversions() throws Exception {
        var create = MappingCrud.parseRequest( """
                {"adapterId":1,"sourceEntityId":2,"expectedRevision":"revision","mappingName":"Customers",
                 "logicalCollectionName":"customers","targetNamespaceId":3,
                 "documentRules":{"mode":"ENTIRE_DOCUMENT","fields":[
                   {"type":"DOCUMENT_CONVERT_FIELD","sourcePath":["customer","amount"],"targetPath":["payment","total"],"targetType":"DECIMAL","precision":12,"scale":2},
                   {"type":"DOCUMENT_EXCLUDE_FIELD","sourcePath":["internal"]}]}}
                """, DocumentCreateRequest.class );
        var rules = create.toCommand().documentRules().toMappingRules();
        assertEquals( 3, rules.size() );
        assertEquals( create.documentRules(), MappingModel.DocumentRules.from( rules ) );
        var field = (DocumentConvertFieldMappingRule) rules.get( 1 );
        assertEquals( List.of( "customer", "amount" ), field.sourcePath() );
        assertEquals( List.of( "payment", "total" ), field.targetPath() );
        assertEquals( PolyType.DECIMAL, field.targetType() );
        assertEquals( 2, field.scale() );
        assertTrue( rules.get( 2 ) instanceof DocumentExcludeFieldMappingRule );
        var json = HttpServer.mapper.readTree( HttpServer.mapper.writeValueAsString( create.documentRules() ) );
        assertEquals( "ENTIRE_DOCUMENT", json.get( "mode" ).asText() );
        assertEquals( "DOCUMENT_CONVERT_FIELD", json.get( "fields" ).get( 0 ).get( "type" ).asText() );
        assertFalse( json.get( "fields" ).get( 0 ).has( "action" ) );

        var update = MappingCrud.parseRequest( """
                {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers","logicalCollectionName":"customers",
                 "documentRules":{"mode":"SELECTED_FIELDS","fields":[{"type":"DOCUMENT_COPY_FIELD","sourcePath":["name"],"targetPath":["displayName"]},
                  {"type":"DOCUMENT_CONVERT_FIELD","sourcePath":["amount"],"targetPath":["total"],"targetType":"INTEGER"}]}}
                """, DocumentUpdateRequest.class );
        var selectedRules = update.toCommand().documentRules().toMappingRules();
        assertEquals( 2, selectedRules.size() );
        assertEquals( update.documentRules(), MappingModel.DocumentRules.from( selectedRules ) );
        var savedJson = HttpServer.mapper.readTree( HttpServer.mapper.writeValueAsString( MappingModel.DocumentRules.from( selectedRules ) ) );
        assertEquals( "DOCUMENT_COPY_FIELD", savedJson.get( "fields" ).get( 0 ).get( "type" ).asText() );
        assertEquals( "DOCUMENT_CONVERT_FIELD", savedJson.get( "fields" ).get( 1 ).get( "type" ).asText() );
    }


    @Test
    void rejectsUnsupportedRuleIdentifiersAndRequiresExplicitConversionSettings() {
        String request = """
                {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers","logicalCollectionName":"customers",
                 "documentRules":{"mode":"SELECTED_FIELDS","fields":[%s]}}
                """;
        for ( String type : List.of( "COPY", "MOVE", "TRANSFORM", "UNKNOWN_RULE", "DOCUMENT_DEFAULT_VALUE", "REL_COPY_COLUMN", "DOCUMENT_COPY_ENTIRE" ) ) {
            var error = assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( request.formatted(
                    "{\"type\":\"" + type + "\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"]}" ), DocumentUpdateRequest.class )
                    .toCommand().documentRules().toMappingRules() );
            assertTrue( error.fieldErrors.containsKey( "rules.0.type" ) );
        }
        for ( String field : List.of( "{\"type\":\"DOCUMENT_COPY_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"],\"targetType\":\"INTEGER\"}",
                "{\"type\":\"DOCUMENT_CONVERT_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"]}",
                "{\"type\":\"DOCUMENT_EXCLUDE_FIELD\",\"sourcePath\":[\"a\"]}" ) ) {
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( request.formatted( field ), DocumentUpdateRequest.class )
                    .toCommand().documentRules().toMappingRules() );
        }
    }

    @Test
    void defaultsToIncludingEmptyDocumentsAndRoundTripsExplicitOutputOptions() throws Exception {
        for ( String option : List.of( "", ",\"includeEmptyDocuments\":true", ",\"includeEmptyDocuments\":false" ) ) {
            var update = MappingCrud.parseRequest( """
                    {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Documents","logicalCollectionName":"documents",
                     "documentRules":{"mode":"SELECTED_FIELDS","fields":[]%s}}
                    """.formatted( option ), DocumentUpdateRequest.class );
            boolean expected = !option.endsWith( "false" );
            assertEquals( expected, update.documentRules().includeEmptyDocuments() );
            var json = HttpServer.mapper.valueToTree( update.documentRules() );
            assertEquals( expected, json.path( "includeEmptyDocuments" ).asBoolean() );
            assertEquals( update.documentRules(), HttpServer.mapper.treeToValue( json, MappingModel.DocumentRules.class ) );
        }
    }


    @Test
    void roundTripsConstantsWithoutSourcesAndPreservesExplicitNulls() throws Exception {
        for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
            for ( String value : List.of( "\"CRM\"", "\"\"", "\"null\"", "\"{}\"", "\"[]\"", "42", "42.5", "0", "true", "false", "null" ) ) {
                var update = MappingCrud.parseRequest( """
                        {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers","logicalCollectionName":"customers",
                         "documentRules":{"mode":"%s","fields":[{"type":"DOCUMENT_CONSTANT","targetPath":["metadata","system"],"value":%s}]}}
                        """.formatted( mode, value ), DocumentUpdateRequest.class );
                var rules = update.toCommand().documentRules().toMappingRules();
                var restored = MappingModel.DocumentRules.from( rules );
                assertEquals( update.documentRules(), restored );
                var json = HttpServer.mapper.readTree( HttpServer.mapper.writeValueAsString( restored ) );
                assertEquals( HttpServer.mapper.readTree( value ), json.get( "fields" ).get( 0 ).get( "value" ) );
                assertEquals( rules, HttpServer.mapper.treeToValue( json, MappingModel.DocumentRules.class ).toCommand().toMappingRules() );
            }
        }
    }


    @Test
    void roundTripsCopyAndConvertDefaultsWithSourceAndTargetPathsInBothModes() throws Exception {
        for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
            for ( String type : List.of( "DOCUMENT_COPY_FIELD", "DOCUMENT_CONVERT_FIELD" ) ) {
                for ( String value : List.of( "\"unknown\"", "\"\"", "0", "42.5", "false", "true", "null" ) ) {
                    String conversion = type.equals( "DOCUMENT_CONVERT_FIELD" ) ? ",\"targetType\":\"INTEGER\"" : "";
                    var update = MappingCrud.parseRequest( """
                            {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers","logicalCollectionName":"customers",
                             "documentRules":{"mode":"%s","fields":[{"type":"%s","sourcePath":["profile","status"],
                             "targetPath":["status"],"defaultValue":%s%s}]}}
                            """.formatted( mode, type, value, conversion ), DocumentUpdateRequest.class );
                    var rules = update.toCommand().documentRules().toMappingRules();
                    var restored = MappingModel.DocumentRules.from( rules );
                    assertEquals( update.documentRules(), restored );
                    var json = HttpServer.mapper.valueToTree( restored );
                    assertEquals( HttpServer.mapper.readTree( value ), json.get( "fields" ).get( 0 ).get( "defaultValue" ) );
                    assertEquals( rules, HttpServer.mapper.treeToValue( json, MappingModel.DocumentRules.class ).toCommand().toMappingRules() );
                }
            }
        }
    }


    @Test
    void roundTripsConversionErrorDefaultsAndRejectsConflictingOrUnsupportedOptions() throws Exception {
        for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
            String request = """
                    {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers","logicalCollectionName":"customers",
                     "documentRules":{"mode":"%s","fields":[{"type":"DOCUMENT_CONVERT_FIELD","sourcePath":["count"],
                     "targetPath":["count"],"targetType":"INTEGER","errorAsDefault":true}]}}
                    """.formatted( mode );
            var update = MappingCrud.parseRequest( request, DocumentUpdateRequest.class );
            var rules = update.toCommand().documentRules().toMappingRules();
            var conversion = (DocumentConvertFieldMappingRule) rules.get( rules.size() - 1 );
            assertTrue( conversion.errorAsDefault() );
            assertNull( conversion.defaultValue() );
            var restored = MappingModel.DocumentRules.from( rules );
            assertEquals( update.documentRules(), restored );
            var json = HttpServer.mapper.valueToTree( restored );
            assertTrue( json.path( "fields" ).get( 0 ).path( "errorAsDefault" ).asBoolean() );
            assertFalse( json.path( "fields" ).get( 0 ).has( "defaultValue" ) );
            assertEquals( rules, HttpServer.mapper.treeToValue( json, MappingModel.DocumentRules.class ).toCommand().toMappingRules() );
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest(
                    request.replace( "\"errorAsDefault\":true", "\"errorAsDefault\":true,\"defaultValue\":null" ), DocumentUpdateRequest.class )
                    .toCommand().documentRules().toMappingRules() );
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest(
                    request.replace( "DOCUMENT_CONVERT_FIELD", "DOCUMENT_COPY_FIELD" ).replace( ",\"targetType\":\"INTEGER\"", "" ), DocumentUpdateRequest.class )
                    .toCommand().documentRules().toMappingRules() );
            var noDefault = MappingCrud.parseRequest( request.replace( ",\"errorAsDefault\":true", "" ), DocumentUpdateRequest.class ).toCommand().documentRules().toMappingRules();
            assertFalse( ((DocumentConvertFieldMappingRule) noDefault.get( noDefault.size() - 1 )).errorAsDefault() );
        }
    }


    @Test
    void rejectsInvalidDefaultsAndDefaultsOnUnsupportedRules() {
        for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
            for ( String field : List.of(
                    "{\"type\":\"DOCUMENT_COPY_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"],\"defaultValue\":{}}",
                    "{\"type\":\"DOCUMENT_COPY_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"],\"defaultValue\":[]}",
                    "{\"type\":\"DOCUMENT_COPY_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"],\"defaultValue\":1e400}",
                    "{\"type\":\"DOCUMENT_CONVERT_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"],\"targetType\":\"INTEGER\",\"defaultValue\":{}}",
                    "{\"type\":\"DOCUMENT_CONVERT_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"],\"targetType\":\"INTEGER\",\"defaultValue\":[]}",
                    "{\"type\":\"DOCUMENT_CONVERT_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"],\"targetType\":\"INTEGER\",\"defaultValue\":1e400}",
                    "{\"type\":\"DOCUMENT_UNWIND_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"],\"defaultValue\":null}",
                    "{\"type\":\"DOCUMENT_CONSTANT\",\"targetPath\":[\"b\"],\"value\":1,\"defaultValue\":null}",
                    "{\"type\":\"DOCUMENT_EXCLUDE_FIELD\",\"sourcePath\":[\"a\"],\"defaultValue\":0}" ) ) {
                var error = assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( """
                        {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers","logicalCollectionName":"customers",
                         "documentRules":{"mode":"%s","fields":[%s]}}
                        """.formatted( mode, field ), DocumentUpdateRequest.class ).toCommand().documentRules().toMappingRules() );
                assertTrue( error.fieldErrors.containsKey( "rules." + (mode.equals( "ENTIRE_DOCUMENT" ) ? 1 : 0) + ".defaultValue" ) );
            }
        }
    }


    @Test
    void rejectsObjectAndArrayConstantsInBothModes() {
        for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
            for ( String value : List.of( "[]", "{}", "[1,null]", "{\"active\":true}" ) ) {
                var error = assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( """
                        {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers","logicalCollectionName":"customers",
                         "documentRules":{"mode":"%s","fields":[{"type":"DOCUMENT_CONSTANT","targetPath":["system"],"value":%s}]}}
                        """.formatted( mode, value ), DocumentUpdateRequest.class ).toCommand().documentRules().toMappingRules() );
                assertTrue( error.fieldErrors.containsKey( "rules." + (mode.equals( "ENTIRE_DOCUMENT" ) ? 1 : 0) + ".value" ) );
            }
        }
    }


    @Test
    void rejectsConstantNumbersOutsideTheJsonParserRangeAsFieldValidationErrors() {
        for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
            for ( String value : List.of( "1e400", "-1e400" ) ) {
                var error = assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( """
                        {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers","logicalCollectionName":"customers",
                         "documentRules":{"mode":"%s","fields":[{"type":"DOCUMENT_CONSTANT","targetPath":["number"],"value":%s}]}}
                        """.formatted( mode, value ), DocumentUpdateRequest.class ).toCommand().documentRules().toMappingRules() );
                assertTrue( error.fieldErrors.containsKey( "rules." + (mode.equals( "ENTIRE_DOCUMENT" ) ? 1 : 0) + ".value" ) );
            }
        }
    }


    @Test
    void rejectsMissingConstantValuesAndIrrelevantSourceOrConversionSettings() {
        for ( String field : List.of(
                "{\"type\":\"DOCUMENT_CONSTANT\",\"targetPath\":[\"system\"]}",
                "{\"type\":\"DOCUMENT_CONSTANT\",\"targetPath\":[\"system\"],\"sourcePath\":[\"name\"],\"value\":\"CRM\"}",
                "{\"type\":\"DOCUMENT_CONSTANT\",\"targetPath\":[\"system\"],\"targetType\":\"VARCHAR\",\"value\":\"CRM\"}",
                "{\"type\":\"DOCUMENT_CONSTANT\",\"targetPath\":[],\"value\":\"CRM\"}",
                "{\"type\":\"DOCUMENT_COPY_FIELD\",\"sourcePath\":[\"name\"],\"targetPath\":[\"name\"],\"value\":null}" ) ) {
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( """
                    {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers","logicalCollectionName":"customers",
                     "documentRules":{"mode":"SELECTED_FIELDS","fields":[%s]}}
                    """.formatted( field ), DocumentUpdateRequest.class ).toCommand().documentRules().toMappingRules() );
        }
    }


    @Test
    void roundTripsUnwindRulesInBothModesAndRejectsConversionParameters() throws Exception {
        for ( String mode : List.of( "ENTIRE_DOCUMENT", "SELECTED_FIELDS" ) ) {
            var update = MappingCrud.parseRequest( """
                    {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Orders","logicalCollectionName":"orders",
                     "documentRules":{"mode":"%s","fields":[{"type":"DOCUMENT_UNWIND_FIELD","sourcePath":["items"],"targetPath":["colors"]}]}}
                    """.formatted( mode ), DocumentUpdateRequest.class );
            var rules = update.toCommand().documentRules().toMappingRules();
            assertEquals( update.documentRules(), MappingModel.DocumentRules.from( rules ) );
            var json = HttpServer.mapper.readTree( HttpServer.mapper.writeValueAsString( MappingModel.DocumentRules.from( rules ) ) );
            assertEquals( "DOCUMENT_UNWIND_FIELD", json.get( "fields" ).get( 0 ).get( "type" ).asText() );
            ((com.fasterxml.jackson.databind.node.ObjectNode) json.get( "fields" ).get( 0 )).set( "targetPath", HttpServer.mapper.createArrayNode() );
            var rootRules = HttpServer.mapper.readValue( json.toString(), MappingModel.DocumentRules.class ).toCommand().toMappingRules();
            assertTrue( rootRules.stream().anyMatch( rule -> rule instanceof org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule unwind
                    && unwind.targetPath().isEmpty() && unwind.sourcePath().equals( List.of( "items" ) ) ) );
            ((com.fasterxml.jackson.databind.node.ObjectNode) json.get( "fields" ).get( 0 )).put( "targetType", "INTEGER" );
            assertThrows( MappingValidationException.class,
                    () -> HttpServer.mapper.readValue( json.toString(), MappingModel.DocumentRules.class ).toCommand().toMappingRules() );
        }
    }


    @Test
    void rejectsIrrelevantFieldSettingsBeforeCreatingCatalogRules() {
        String request = """
                {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers","logicalCollectionName":"customers",
                 "documentRules":{"mode":"ENTIRE_DOCUMENT","fields":[%s]}}
                """;
        for ( String field : List.of(
                "{\"type\":\"DOCUMENT_COPY_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"],\"precision\":12}",
                "{\"type\":\"DOCUMENT_COPY_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"],\"scale\":2}",
                "{\"type\":\"DOCUMENT_EXCLUDE_FIELD\",\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"]}",
                "{\"type\":\"DOCUMENT_EXCLUDE_FIELD\",\"sourcePath\":[\"a\"],\"targetType\":\"INTEGER\"}",
                "{\"type\":\"DOCUMENT_EXCLUDE_FIELD\",\"sourcePath\":[\"a\"],\"precision\":12}",
                "{\"sourcePath\":[\"a\"],\"targetPath\":[\"b\"]}" ) ) {
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( request.formatted( field ), DocumentUpdateRequest.class )
                    .toCommand().documentRules().toMappingRules() );
        }
    }


    @Test
    void usesOrdinaryJsonForDocumentDtosAndPreservesCatalogBytes() throws Exception {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        var fields = List.<org.polypheny.db.catalog.entity.mapping.rules.MappingRule>of(
                new DocumentCopyEntireMappingRule(),
                new DocumentCopyFieldMappingRule( List.of( "name" ), List.of( "displayName" ), null ),
                new DocumentConvertFieldMappingRule( List.of( "amount" ), List.of( "total" ), PolyType.INTEGER, null, null, null, false ),
                new DocumentExcludeFieldMappingRule( List.of( "internal" ) ),
                new DocumentUnwindFieldMappingRule( List.of( "items" ), List.of( "item" ) ) );
        var editable = MappingModel.DocumentRules.from( fields );
        assertEquals( DocumentCopyFieldMappingRule.DEFINITION.id(), editable.fields().get( 0 ).type() );
        var json = HttpServer.mapper.valueToTree( editable );
        assertEquals( "DOCUMENT_COPY_FIELD", json.get( "fields" ).get( 0 ).get( "type" ).asText() );
        assertFalse( json.get( "fields" ).get( 0 ).has( "targetType" ) );
        assertFalse( json.get( "fields" ).get( 0 ).has( "precision" ) );
        assertFalse( json.get( "fields" ).get( 0 ).has( "scale" ) );
        assertEquals( 3, json.get( "fields" ).get( 2 ).size() );
        assertTrue( json.get( "fields" ).get( 2 ).get( "targetPath" ).isEmpty() );
        assertFalse( json.get( "fields" ).get( 3 ).has( "targetType" ) );
        var restored = HttpServer.mapper.treeToValue( json, MappingModel.DocumentRules.class ).toCommand().toMappingRules();
        assertEquals( fields, restored );
        var plain = new com.fasterxml.jackson.databind.ObjectMapper();
        assertEquals( editable, plain.readValue( plain.writeValueAsString( editable ), MappingModel.DocumentRules.class ) );
        var first = new SchemaMapping( 1, "Document rules", MappingKind.PHYSICAL_TO_LOGICAL, null, 2, DataModel.DOCUMENT, DataModel.DOCUMENT, fields, 3L, Map.of(), true );
        var second = new SchemaMapping( 1, "Document rules", MappingKind.PHYSICAL_TO_LOGICAL, null, 2, DataModel.DOCUMENT, DataModel.DOCUMENT, restored, 3L, Map.of(), true );
        var serializer = org.polypheny.db.type.PolySerializable.buildSerializer( SchemaMapping.class );
        assertEquals( org.polypheny.db.type.PolySerializable.serialize( serializer, first ), org.polypheny.db.type.PolySerializable.serialize( serializer, second ) );
    }


    @Test
    void rejectsNonFieldIdentifiersPassedDirectlyToTheCommandDto() {
        for ( var rule : List.<org.polypheny.db.catalog.entity.mapping.rules.MappingRule>of( new DocumentCopyEntireMappingRule(), new RelCopyColumnMappingRule( 1, null, false ) ) ) {
            var type = org.polypheny.db.algebra.mapping.RuleRepository.definitionFor( rule.getClass() ).orElseThrow().id();
            var field = new DocumentMappingUpdate.Field( type, List.of( "a" ), List.of( "b" ), null, null, null );
            var rules = new DocumentMappingUpdate.Rules( DocumentMappingUpdate.Mode.SELECTED_FIELDS, List.of( field ), true );
            var error = assertThrows( MappingValidationException.class, rules::toMappingRules );
            assertTrue( error.fieldErrors.containsKey( "rules.0.type" ) );
        }
    }


    @Test
    void exposesDocumentSourcesWithTheProductionJsonMapper() throws Exception {
        var response = new MappingModel.DocumentSourcesResponse( List.of( new MappingModel.DocumentSource( 1, "JSON", 2, 3, "files", "customers" ) ) );
        var json = HttpServer.mapper.readTree( HttpServer.mapper.writeValueAsString( response ) );
        assertEquals( 1, json.get( "sources" ).size() );
        assertEquals( "customers", json.get( "sources" ).get( 0 ).get( "physicalName" ).asText() );
        assertEquals( 2, json.get( "sources" ).get( 0 ).get( "sourceEntityId" ).asLong() );
    }

    @Test
    void acceptsCollectionCommandsWithoutSchemaOrColumns() {
        var create = MappingCrud.parseRequest( """
                {"adapterId":1,"sourceEntityId":2,"expectedRevision":"revision","mappingName":"Customers",
                 "logicalCollectionName":"customers","targetNamespaceId":3,"sourceAllocationId":4}
                """, DocumentCreateRequest.class );
        assertEquals( -1, create.toCommand().mappingId() );
        assertEquals( 4L, create.toCommand().sourceAllocationId() );
        assertEquals( "customers", create.toCommand().logicalCollectionName() );
        assertNull( create.toCommand().existingTargetEntityId() );

        var attach = MappingCrud.parseRequest( """
                {"adapterId":1,"sourceEntityId":2,"expectedRevision":"revision","mappingName":"Customers",
                 "logicalCollectionName":"customers","targetNamespaceId":3,"sourceAllocationId":4,"existingTargetEntityId":5}
                """, DocumentCreateRequest.class );
        assertEquals( 5L, attach.toCommand().existingTargetEntityId() );
        assertEquals( 4L, attach.toCommand().sourceAllocationId() );

        var update = MappingCrud.parseRequest( """
                {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers",
                 "logicalCollectionName":"renamed"}
                """, DocumentUpdateRequest.class );
        assertEquals( "renamed", update.toCommand().logicalCollectionName() );
        assertNull( update.toCommand().targetNamespaceId() );
        assertNull( update.toCommand().sourceAllocationId() );

        var move = MappingCrud.parseRequest( """
                {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers",
                 "logicalCollectionName":"customers","targetNamespaceId":5}
                """, DocumentUpdateRequest.class );
        assertEquals( 5L, move.toCommand().targetNamespaceId() );
    }


    @Test
    void rejectsMalformedCommandsAndUnsupportedFieldRules() {
        for ( String body : new String[]{
                "{}",
                "{\"adapterId\":null,\"sourceEntityId\":2}",
                "{\"adapterId\":1,\"sourceEntityId\":2,\"columns\":[]}",
                "{\"adapterId\":1.5,\"sourceEntityId\":2}",
                "{\"adapterId\":1,\"sourceEntityId\":2} {}"} ) {
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( body, DocumentDraftRequest.class ) );
        }
    }


    @Test
    void preservesMappingCategoriesAndDetailsThroughWrappedErrors() {
        record ErrorCase( MappingException error, int status, String code ) {
        }
        var fieldErrors = Map.of( "mappingName", "A mapping with this name already exists." );
        var blockingEntities = List.of( "customer_view" );
        var cases = List.of(
                new ErrorCase( MappingError.Validation.fields( fieldErrors ), 400, "VALIDATION" ),
                new ErrorCase( MappingError.Duplicate.mappingName( "Import" ), 409, "DUPLICATE" ),
                new ErrorCase( MappingError.Duplicate.sourceTargetPair(), 409, "DUPLICATE" ),
                new ErrorCase( MappingError.Unsupported.existingSourceTargetRequired(), 400, "UNSUPPORTED" ),
                new ErrorCase( MappingError.Missing.mapping( 31 ), 404, "MISSING" ),
                new ErrorCase( MappingError.Missing.targetNamespace(), 404, "MISSING" ),
                new ErrorCase( MappingError.Revision.stale(), 409, "REVISION" ),
                new ErrorCase( MappingError.Conflict.schemaChangeBlocked( false, blockingEntities ), 409, "CONFLICT" ),
                new ErrorCase( MappingError.Missing.adapter( 7 ), 404, "MISSING" ),
                new ErrorCase( MappingError.Missing.sourceTable( "customers%data.csv", "Import 50%", "public.customers" ), 404, "MISSING" ),
                new ErrorCase( MappingError.Missing.sourceAllocation( 31, 60L ), 404, "MISSING" ),
                new ErrorCase( MappingError.Algebra.allocationMismatch( 31, 60 ), 500, "ALGEBRA" ),
                new ErrorCase( MappingError.Incompatible.sourceColumn( "amount", "Import", "public.customers", "amount" ), 409, "INCOMPATIBLE" ),
                new ErrorCase( MappingError.Operation.commitFailed( new IllegalStateException( "commit failed" ) ), 500, "OPERATION" ),
                new ErrorCase( MappingError.Execution.nullNotAllowed( "Import", "public.customers", "id", "INTEGER", "INTEGER" ), 500, "EXECUTION" ) );
        for ( var expected : cases ) {
            for ( boolean wrapped : List.of( false, true ) ) {
                RuntimeException failure = wrapped ? new RuntimeException( "outer wrapper", new GenericRuntimeException( expected.error() ) ) : expected.error();
                AtomicReference<Integer> status = new AtomicReference<>();
                AtomicReference<MappingModel.Error> response = new AtomicReference<>();
                Context context = errorContext( status, response );
                MappingCrud.respond( context, () -> {
                    throw failure;
                } );
                assertEquals( expected.status(), status.get() );
                assertEquals( expected.code(), response.get().code() );
                assertEquals( expected.error().getMessage(), response.get().message() );
                assertEquals( expected.error().getMessage(), LanguageCrud.errorMessage( failure ) );
                assertEquals( expected.error().fieldErrors, response.get().fieldErrors() );
                assertEquals( expected.error().blockingEntities, response.get().blockingEntities() );
            }
        }
    }


    @Test
    void keepsUnexpectedServerDetailsOutOfEditorResponses() {
        AtomicReference<Integer> status = new AtomicReference<>();
        AtomicReference<MappingModel.Error> response = new AtomicReference<>();
        MappingCrud.respond( errorContext( status, response ), () -> {
            throw new IllegalStateException( "internal implementation detail" );
        } );
        assertEquals( 500, status.get() );
        assertEquals( "OPERATION", response.get().code() );
        assertFalse( response.get().message().contains( "internal implementation detail" ) );
    }


    @Test
    void handlesMissingMessagesAndCyclicCauses() {
        assertEquals( "", LanguageCrud.errorMessage( null ) );
        assertEquals( IllegalStateException.class.getName(), LanguageCrud.errorMessage( new IllegalStateException() ) );
        var outer = new RuntimeException( "outer" );
        var inner = new RuntimeException( "inner", outer );
        outer.initCause( inner );
        assertTimeoutPreemptively( Duration.ofSeconds( 1 ), () -> assertEquals( "outer", LanguageCrud.errorMessage( outer ) ) );
    }


    private static Context errorContext( AtomicReference<Integer> status, AtomicReference<MappingModel.Error> response ) {
        return (Context) Proxy.newProxyInstance( Context.class.getClassLoader(), new Class[]{ Context.class },
                ( proxy, method, args ) -> {
                    if ( method.getName().equals( "status" ) ) {
                        status.set( (Integer) args[0] );
                    } else if ( method.getName().equals( "json" ) ) {
                        response.set( (MappingModel.Error) args[0] );
                    }
                    return proxy;
                } );
    }

    @Test
    void listsMappedPhysicalSourcesOnceEvenWhenSeveralTargetsUseThem() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        Catalog.mode = RunMode.TEST;
        Catalog.memoryCatalog = true;
        PolyCatalog catalog = new PolyCatalog();
        Catalog.setAndGetInstance( catalog );
        catalog.init();
        long namespaceId = catalog.createNamespace( "source_list", DataModel.RELATIONAL, false, false );
        long adapterId = catalog.createAdapter( "csv_test", "CSV", AdapterType.SOURCE, Map.of(), DeployMode.EMBEDDED );
        var physicals = new RelAdapterCatalog( adapterId );
        catalog.addStoreSnapshot( physicals );
        for ( String name : List.of( "employees", "employee_names", "departments" ) ) {
            var table = catalog.getLogicalRel( namespaceId ).addTable( name, EntityType.SOURCE, false );
            var column = catalog.getLogicalRel( namespaceId ).addColumn( "name", table.id, 1, PolyType.VARCHAR, null, 42, null, null, null, true, true, null );
            var placement = catalog.getAllocRel( namespaceId ).addPlacement( table.id, namespaceId, adapterId );
            var allocation = catalog.getAllocRel( namespaceId ).addAllocation( adapterId, placement.id, 1, table.id );
            catalog.getAllocRel( namespaceId ).addColumn( placement.id, table.id, column.id, adapterId, PlacementType.STATIC, 1 );
            physicals.addPhysical( allocation, new PhysicalTable( catalog.idBuilder.getNewPhysicalId(), allocation.id, table.id, name.equals( "departments" ) ? name : "employees",
                    List.of( new PhysicalColumn( "name", table.id, allocation.id, adapterId, 0, column ) ), namespaceId, "files", List.of(), adapterId ) );
            catalog.addSchemaMapping( SchemaMappingManager.createMapping( name + "_mapping", table.id, DataModel.RELATIONAL, List.of( column.id ) ) );
        }
        catalog.commit();
        AtomicReference<Object> response = new AtomicReference<>();
        AtomicReference<String> requestBody = new AtomicReference<>( "{}" );
        Context context = (Context) Proxy.newProxyInstance( Context.class.getClassLoader(), new Class[]{ Context.class },
                ( proxy, method, args ) -> {
                    if ( method.getName().equals( "body" ) ) {
                        return requestBody.get();
                    }
                    if ( method.getName().equals( "json" ) ) {
                        response.set( args[0] );
                    }
                    return proxy;
                } );
        new MappingCrud( null ).getRelMappingSources( context );
        var sources = (MappingModel.RelSourcesResponse) response.get();
        assertEquals( 2, sources.sources().size() );
        assertEquals( "employees", sources.sources().get( 0 ).logicalTableName() );
        assertEquals( "files", sources.sources().get( 0 ).namespaceName() );
        assertEquals( MappingKind.PHYSICAL_TO_LOGICAL, sources.sources().get( 0 ).kind() );
        for ( String targetName : List.of( "employees", "employee_names" ) ) {
            long targetId = catalog.getSnapshot().rel().getTable( namespaceId, targetName ).orElseThrow().id;
            requestBody.set( "{\"targetEntityId\":" + targetId + "}" );
            new MappingCrud( null ).getRelMappingSources( context );
            sources = (MappingModel.RelSourcesResponse) response.get();
            assertEquals( List.of( "departments" ), sources.sources().stream().map( MappingModel.RelSource::logicalTableName ).toList() );
        }
        assertEquals( 3, catalog.getSchemaMappings().size() );
    }

    @Test
    void acceptsGenericIdsAndRequiresARevisionForRemovalAndCreation() {
        assertEquals( 31, MappingCrud.parseRequest( "{\"mappingId\":31}", MappingIdRequest.class ).mappingId() );
        assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( "{\"mappingId\":31}", RemoveRequest.class ) );
        var create = MappingCrud.parseRequest( """
                {"adapterId":7,"targetEntityId":50,"expectedRevision":"draft","mappingName":"Created",
                 "logicalTableName":"customers","columns":[{"logicalColumnId":101,"logicalName":"id","included":true,"targetType":"INTEGER","targetNullable":false,"ruleType":"REL_CONVERT_COLUMN"}]}
                """, RelCreateRequest.class );
        assertEquals( -1, create.toCommand().mappingId() );
        assertEquals( 50, create.targetEntityId() );
        assertEquals( PolyType.INTEGER, create.toCommand().columns().get( 0 ).targetType() );
        assertEquals( Boolean.FALSE, create.toCommand().columns().get( 0 ).targetNullable() );
        assertEquals( RelConvertColumnMappingRule.DEFINITION.id(), create.toCommand().columns().get( 0 ).ruleType() );
        assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( """
                {"adapterId":7,"targetEntityId":50,"mappingId":31,"expectedRevision":"draft","mappingName":"Created",
                 "logicalTableName":"customers","columns":[]}
                """, RelCreateRequest.class ) );
    }

    @Test
    void parsesAndReturnsTheRelationalErrorOption() throws Exception {
        var request = MappingCrud.parseRequest( """
                {"adapterId":7,"mappingId":31,"expectedRevision":"original","mappingName":"Customers",
                 "logicalTableName":"customers","columns":[{"logicalColumnId":101,"logicalName":"id","errorAsDefault":true}]}
                """, RelUpdateRequest.class );
        assertTrue( request.toCommand().columns().get( 0 ).errorAsDefault() );
        assertEquals( null, request.toCommand().columns().get( 0 ).defaultValue() );
        var rule = new org.polypheny.db.catalog.entity.mapping.rules.RelConvertColumnMappingRule( 101, null, true );
        var json = HttpServer.mapper.readTree( HttpServer.mapper.writeValueAsString( MappingModel.Rule.from( rule ) ) );
        assertTrue( json.get( "errorAsDefault" ).asBoolean() );
        assertFalse( json.has( "defaultValue" ) );
    }


    @Test
    void parsesRelationalDefaultsAndDistinguishesMissingFromExplicitNull() throws Exception {
        for ( String json : List.of( "0", "false", "\"\"", "null" ) ) {
            var request = MappingCrud.parseRequest( """
                    {"adapterId":7,"mappingId":31,"expectedRevision":"original","mappingName":"Customers",
                     "logicalTableName":"customers","columns":[{"logicalColumnId":101,"logicalName":"id","defaultValue":%s}]}
                    """.formatted( json ), RelUpdateRequest.class );
            var value = request.toCommand().columns().get( 0 ).defaultValue();
            assertEquals( org.polypheny.db.type.entity.PolyValue.fromJson( json ), value );
            var rule = new org.polypheny.db.catalog.entity.mapping.rules.RelConvertColumnMappingRule( 101, value, false );
            var serialized = org.polypheny.db.webui.models.mapping.MappingModel.Rule.from( rule );
            assertEquals( HttpServer.mapper.readTree( json ), serialized.defaultValue() );
        }
        var missing = MappingCrud.parseRequest( """
                {"adapterId":7,"mappingId":31,"expectedRevision":"original","mappingName":"Customers",
                 "logicalTableName":"customers","columns":[{"logicalColumnId":101,"logicalName":"id"}]}
                """, RelUpdateRequest.class );
        assertEquals( null, missing.toCommand().columns().get( 0 ).defaultValue() );
    }


    @Test
    void parsesTheCompleteNamesOnlyCommand() {
        RelUpdateRequest request = MappingCrud.parseRequest( """
                {"adapterId":7,"mappingId":31,"expectedRevision":"original","mappingName":"Customers",
                 "logicalTableName":"customers","columns":[{"logicalColumnId":101,"logicalName":"id"}]}
                """, RelUpdateRequest.class );
        assertEquals( 31, request.toCommand().mappingId() );
        assertEquals( 101, request.toCommand().columns().get( 0 ).logicalColumnId() );
        assertEquals( "original", request.expectedRevision() );
        assertEquals( null, request.columns().get( 0 ).included() );
    }


    @Test
    void acceptsTargetNamespaceForCreationAndEditing() {
        String body = """
                {"adapterId":7,"expectedRevision":"original","mappingName":"Customers","targetNamespaceId":9,
                 "logicalTableName":"customers","columns":[{"logicalColumnId":101,"logicalName":"id"}],
                """;
        assertEquals( 9L, MappingCrud.parseRequest( body + "\"mappingId\":31}", RelUpdateRequest.class ).toCommand().targetNamespaceId() );
        assertEquals( 9L, MappingCrud.parseRequest( body + "\"targetEntityId\":50}", RelCreateRequest.class ).toCommand().targetNamespaceId() );
        assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( (body + "\"mappingId\":31}").replace( "\"targetNamespaceId\":9", "\"targetNamespaceId\":9.5" ), RelUpdateRequest.class ) );
    }


    @Test
    void parsesInclusionAndStillRequiresAllExistingFields() {
        String body = """
                {"adapterId":7,"mappingId":31,"expectedRevision":"original","mappingName":"Customers",
                 "logicalTableName":"customers","columns":[{"logicalColumnId":101,"logicalName":"id","included":false}]}
                """;
        assertFalse( MappingCrud.parseRequest( body, RelUpdateRequest.class ).columns().get( 0 ).included() );
        for ( String removed : List.of( "\"adapterId\":7,", "\"mappingId\":31,", "\"expectedRevision\":\"original\",",
                "\"mappingName\":\"Customers\",", "\"logicalTableName\":\"customers\",", "\"logicalColumnId\":101,", "\"logicalName\":\"id\"," ) ) {
            assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( body.replace( removed, "" ), RelUpdateRequest.class ), removed );
        }
    }


    @Test
    void rejectsUnknownPropertiesMissingIdsAndNonIntegerIds() {
        for ( String body : List.of(
                "{\"mappingId\":31}", "{\"adapterId\":null,\"mappingId\":31}",
                "{\"adapterId\":7.5,\"mappingId\":31}", "{\"adapterId\":7,\"mappingId\":31,\"rules\":[]}",
                "{\"adapterId\":7,\"mappingId\":31} {}", "null" ) ) {
            assertEquals( "VALIDATION", assertThrows( MappingValidationException.class,
                    () -> MappingCrud.parseRequest( body, DetailRequest.class ) ).getCode() );
        }
        assertThrows( MappingValidationException.class, () -> MappingCrud.parseRequest( """
                {"adapterId":7,"mappingId":31,"expectedRevision":"original","mappingName":"Customers",
                 "logicalTableName":"customers","columns":[{"logicalColumnId":101,"logicalName":"id","physicalName":"other"}]}
                """, RelUpdateRequest.class ) );
    }


    @Test
    void serializesEditorDtosWithTheWebuiMapper() throws Exception {
        var summary = new MappingModel.Summary( 31, 7, "csv_source", "Import", "public", "customers", true, null,
                MappingKind.PHYSICAL_TO_LOGICAL, null, 50, DataModel.RELATIONAL, DataModel.RELATIONAL, List.of(), "original", false, SchemaMappingManager.LAST_SOURCE_MAPPING_REASON, true );
        var result = new MappingModel.ListResponse( List.of( new MappingModel.AdapterMappings( 7, "csv_source", List.of( summary ) ) ) );
        var json = HttpServer.mapper.readTree( HttpServer.mapper.writeValueAsString( result ) );
        assertEquals( "csv_source", json.at( "/adapters/0/adapterName" ).asText() );
        assertEquals( 31, json.at( "/adapters/0/mappings/0/mappingId" ).asLong() );
        assertTrue( json.at( "/adapters/0/mappings/0/editable" ).asBoolean() );
        var mapping = json.at( "/adapters/0/mappings/0" );
        assertFalse( mapping.path( "removable" ).asBoolean() );
        assertEquals( SchemaMappingManager.LAST_SOURCE_MAPPING_REASON, mapping.path( "removalBlockedReason" ).asText() );
        assertEquals( "PHYSICAL_TO_LOGICAL", mapping.path( "kind" ).asText() );
        assertTrue( mapping.path( "sourceEntityId" ).isMissingNode() );
        assertEquals( 50, mapping.path( "targetEntityId" ).asLong() );
        assertFalse( mapping.has( "logicalEntityId" ) );
        assertFalse( mapping.has( "mappingMethod" ) );
        assertEquals( "RELATIONAL", mapping.path( "sourceModel" ).asText() );
        assertEquals( "RELATIONAL", mapping.path( "targetModel" ).asText() );
    }


    @Test
    void serializesSavedRulesPhysicalBindingsAndFullTypes() throws Exception {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        Catalog.mode = RunMode.TEST;
        Catalog.memoryCatalog = true;
        var catalog = new PolyCatalog();
        Catalog.setAndGetInstance( catalog );
        catalog.init();
        var columns = List.of(
                new LogicalColumn( 101, "scores", 50, 1, 1, PolyType.INTEGER, PolyType.ARRAY, null, null, 2, 8, true, true, null, null ),
                new LogicalColumn( 102, "amount", 50, 1, 2, PolyType.DECIMAL, null, 12, 3, null, null, false, false, null, null ),
                new LogicalColumn( 103, "labels", 50, 1, 3, PolyType.VARCHAR, PolyType.MAP, 42, null, null, null, true, true, null, null ),
                new LogicalColumn( 104, "open_scores", 50, 1, 4, PolyType.INTEGER, PolyType.ARRAY, null, null, null, null, true, true, null, null ) );
        var physicalColumns = columns.stream().map( c -> new PhysicalColumn( "source_" + c.name, 50, 60, 7, c.position - 1, c ) ).toList();
        var mapping = new SchemaMapping( 31, "Customer import", MappingKind.PHYSICAL_TO_LOGICAL, null, 50,
                DataModel.RELATIONAL, DataModel.RELATIONAL, List.of( new RelCopyColumnMappingRule( 102, null, false ), new RelCopyColumnMappingRule( 101, null, false ),
                new RelCopyColumnMappingRule( 104, null, false ), new RelCopyColumnMappingRule( 103, null, false ) ), null, Map.of(), true );
        var state = new RelMappingState(
                new LogicalAdapter( 7, "csv_source", "CSV", AdapterType.SOURCE, DeployMode.EMBEDDED, Map.of() ), mapping,
                new LogicalNamespace( 1, "analytics", DataModel.RELATIONAL, true, false ),
                new LogicalTable( 50, "customers", 1, EntityType.SOURCE, null, false ), columns,
                List.of( new PhysicalTable( 70, 60, 50, "customers.csv", physicalColumns, 1, "files", List.of(), 7 ) ), "saved-revision", null, SchemaMappingManager.LAST_SOURCE_MAPPING_REASON );
        var json = HttpServer.mapper.valueToTree( MappingModel.RelDetail.from( state, catalog ) );
        assertFalse( json.path( "removable" ).asBoolean() );
        assertEquals( SchemaMappingManager.LAST_SOURCE_MAPPING_REASON, json.path( "removalBlockedReason" ).asText() );
        var overview = HttpServer.mapper.valueToTree( new MappingModel.OverviewResponse( List.of( MappingModel.Summary.from( state ) ), List.of( DataModel.RELATIONAL ) ) );
        assertEquals( HttpServer.mapper.valueToTree( List.of( DataModel.values() ) ), overview.path( "dataModels" ) );
        assertEquals( HttpServer.mapper.valueToTree( List.of( DataModel.RELATIONAL ) ), overview.path( "adapterSourceModels" ) );
        assertFalse( overview.at( "/mappings/0" ).has( "mappingMethod" ) );
        assertEquals( "saved-revision", overview.at( "/mappings/0/revision" ).asText() );
        assertEquals( "customers.csv", overview.at( "/mappings/0/physicalSources/0/physicalName" ).asText() );
        var sources = HttpServer.mapper.valueToTree( new MappingModel.RelSourcesResponse( List.of( MappingModel.RelSource.from( state ) ) ) );
        assertEquals( 50, sources.at( "/sources/0/targetEntityId" ).asLong() );
        assertEquals( "PHYSICAL_TO_LOGICAL", sources.at( "/sources/0/kind" ).asText() );

        assertEquals( "Customer import", json.path( "mappingName" ).asText() );
        assertEquals( "saved-revision", json.path( "revision" ).asText() );
        assertEquals( "PHYSICAL_TO_LOGICAL", json.path( "kind" ).asText() );
        assertEquals( "RELATIONAL", json.path( "sourceModel" ).asText() );
        assertEquals( "RELATIONAL", json.path( "targetModel" ).asText() );
        assertTrue( json.path( "namespaceCaseSensitive" ).asBoolean() );
        assertEquals( "customers.csv", json.at( "/physicalSources/0/physicalName" ).asText() );
        assertEquals( 4, json.path( "rules" ).size() );
        assertEquals( "REL_COPY_COLUMN", json.at( "/rules/0/type" ).asText() );
        assertEquals( 102, json.at( "/rules/0/targetLogicalColumnId" ).asLong() );
        assertTrue( json.at( "/columns/0/typeDisplay" ).asText().contains( "ARRAY(8,2)" ) );
        assertTrue( json.at( "/columns/1/typeDisplay" ).asText().contains( "DECIMAL(12, 3)" ) );
        assertTrue( json.at( "/columns/2/typeDisplay" ).asText().contains( "MAP" ) );
        assertTrue( json.at( "/columns/2/typeDisplay" ).asText().contains( "VARCHAR(42)" ) );
        assertTrue( json.at( "/columns/3/typeDisplay" ).asText().contains( "ARRAY(-1,-1)" ) );
        var source = json.at( "/columns/0/physicalReferences/0" );
        assertEquals( "source_scores", source.path( "physicalName" ).asText() );
        assertEquals( 0, source.path( "physicalPosition" ).asInt() );
        assertEquals( 60, source.path( "allocationId" ).asLong() );
        assertEquals( 70, source.path( "physicalEntityId" ).asLong() );
        assertEquals( 101, source.path( "physicalColumnId" ).asLong() );
        assertEquals( json.at( "/columns/0/typeDisplay" ), source.path( "typeDisplay" ) );
        assertTrue( source.path( "nullable" ).asBoolean() );
        assertFalse( json.at( "/columns/1/nullable" ).asBoolean() );
        assertFalse( json.at( "/columns/1/typeDisplay" ).asText().contains( "NOT NULL" ) );
        assertTrue( json.at( "/columns/1/included" ).asBoolean() );
        assertEquals( "REL_COPY_COLUMN", json.at( "/availableRules/0/type" ).asText() );
        assertEquals( "Copy", json.at( "/availableRules/0/label" ).asText() );
        assertEquals( "REL_CONVERT_COLUMN", json.at( "/availableRules/1/type" ).asText() );
        assertEquals( "Convert", json.at( "/availableRules/1/label" ).asText() );
        var declaredTargets = json.at( "/availableRules/1/supportedTargetTypes" );
        assertTrue( declaredTargets.toString().contains( "\"DATE\"" ) );
        assertFalse( declaredTargets.toString().contains( "\"ANY\"" ) );
        assertFalse( declaredTargets.toString().contains( "\"ARRAY\"" ) );
        var decimalTargets = json.at( "/columns/1/targetTypeOptions" );
        assertTrue( decimalTargets.toString().contains( "\"DECIMAL\"" ) );
        assertTrue( decimalTargets.toString().contains( "\"VARCHAR\"" ) );
        assertFalse( decimalTargets.toString().contains( "\"DATE\"" ) );
        assertTrue( json.at( "/columns/0/targetTypeOptions" ).isEmpty() );

        var selectedMapping = new SchemaMapping( mapping.id(), mapping.name(), mapping.kind(), mapping.sourceEntityId(), mapping.targetEntityId(),
                mapping.sourceModel(), mapping.targetModel(), List.of( new RelCopyColumnMappingRule( 102, null, false ) ), null, mapping.excludedColumnRules(), mapping.includeEmptyDocuments() );
        var selectedState = new RelMappingState( state.adapter(), selectedMapping, state.namespace(), state.table(), state.columns(), state.physicalTables(), state.revision(), null, state.removalBlockedReason() );
        var selectedJson = HttpServer.mapper.valueToTree( MappingModel.RelDetail.from( selectedState, catalog ) );
        assertEquals( 4, selectedJson.path( "columns" ).size() );
        assertFalse( selectedJson.at( "/columns/0/included" ).asBoolean() );
        assertTrue( selectedJson.at( "/columns/1/included" ).asBoolean() );

        var validation = json.path( "validation" );
        assertEquals( SchemaMappingManager.MAPPING_NAME_MAX_LENGTH, validation.path( "mappingNameMaxLength" ).asInt() );
        assertEquals( SchemaMappingManager.IDENTIFIER_MAX_LENGTH, validation.path( "identifierMaxLength" ).asInt() );
        assertEquals( SchemaMappingManager.IDENTIFIER_PATTERN, validation.path( "identifierPattern" ).asText() );
        assertEquals( SchemaMappingManager.mappingNameMessage(), validation.path( "mappingNameMessage" ).asText() );
        assertEquals( SchemaMappingManager.identifierMessage(), validation.path( "identifierMessage" ).asText() );
    }


    @Test
    void describesTheConversionRuleWithItsRegisteredId() {
        var rule = new RelConvertColumnMappingRule( 103, null, false );
        assertEquals( "REL_CONVERT_COLUMN", MappingModel.Rule.from( rule ).type() );
    }


    @Test
    void doesNotDescribeAnUnknownRuleAsADirectCopy() {
        record OtherColumnRule( long targetLogicalColumnId ) implements RelColumnMappingRule {
        }
        var rule = MappingModel.Rule.from( new OtherColumnRule( 103 ) );
        assertEquals( "OtherColumnRule", rule.type() );
        assertEquals( 103L, rule.targetLogicalColumnId() );
    }

}

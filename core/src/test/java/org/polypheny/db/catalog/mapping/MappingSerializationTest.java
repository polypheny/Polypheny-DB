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

import io.activej.serializer.BinaryInput;
import io.activej.serializer.BinaryOutput;
import io.activej.serializer.annotations.SerializeClass;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.mapping.RuleRepository;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelConstantColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RuleDefinition;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.type.PolySerializable;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class MappingSerializationTest {

    @Test
    void registersEachPersistedRuleWithADistinctId() {
        var definitions = RuleRepository.definitions();
        var serializable = Set.of( MappingRule.class.getAnnotation( SerializeClass.class ).subclasses() );
        assertEquals( serializable, definitions.stream().map( RuleDefinition::ruleClass ).collect( Collectors.toSet() ) );
        assertEquals( definitions.size(), definitions.stream().map( RuleDefinition::id ).distinct().count() );
    }


    @Test
    void roundTripsRelationalErrorOptions() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        var serializer = PolySerializable.buildSerializer( SchemaMapping.class );
        var original = new SchemaMapping( 10, "Errors", MappingKind.PHYSICAL_TO_LOGICAL, null, 20,
                DataModel.RELATIONAL, DataModel.RELATIONAL, List.of( new RelCopyColumnMappingRule( 30, null, true ),
                        new RelConvertColumnMappingRule( 31, null, true ) ), 25L, Map.of(), true );
        byte[] bytes = new byte[1024];
        serializer.encode( new BinaryOutput( bytes ), original );
        assertEquals( original, serializer.decode( new BinaryInput( bytes ) ) );
    }


    @Test
    void roundTripsSourceAllocationsAndExcludedColumnRules() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        var serializer = PolySerializable.buildSerializer( SchemaMapping.class );
        byte[] bytes = new byte[1024];
        var out = new BinaryOutput( bytes );
        var first = new SchemaMapping( 10, "Bound mapping", MappingKind.PHYSICAL_TO_LOGICAL, null, 20,
                DataModel.RELATIONAL, DataModel.RELATIONAL, List.of( new RelConvertColumnMappingRule( 30, null, false ), new RelCopyColumnMappingRule( 31, null, false ) ), 25L,
                Map.of( 32L, RelConvertColumnMappingRule.DEFINITION.id(), 33L, RelCopyColumnMappingRule.DEFINITION.id() ), true );
        var second = mapping( 11, "Unbound mapping" );
        serializer.encode( out, first );
        serializer.encode( out, second );
        var in = new BinaryInput( bytes );
        assertEquals( first, serializer.decode( in ) );
        assertEquals( second, serializer.decode( in ) );
        assertEquals( out.pos(), in.pos() );
    }

    private static SchemaMapping mapping( long id, String name ) {
        return new SchemaMapping( id, name, MappingKind.PHYSICAL_TO_LOGICAL, null, 20,
                DataModel.RELATIONAL, DataModel.RELATIONAL, List.of( new RelCopyColumnMappingRule( 30, null, false ) ), null, Map.of(), true );
    }


    @Test
    void roundTripsConstantAndDefaultValues() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        var serializer = PolySerializable.buildSerializer( SchemaMapping.class );
        var values = new ArrayList<PolyValue>();
        for ( String json : List.of( "\"CRM\"", "\"\"", "\"Grüße 世界\"", "null", "42", "-42", "42.50", "0", "2147483648", "true", "false" ) ) {
            values.add( PolyValue.fromJson( json ) );
        }
        values.add( PolyBigDecimal.of( "42.50" ) );
        values.add( PolyBigDecimal.of( "9223372036854775808" ) );
        values.add( null );
        for ( PolyValue value : values ) {
            var relational = new SchemaMapping( 3, "Relational constants", MappingKind.PHYSICAL_TO_LOGICAL, null, 4,
                    DataModel.RELATIONAL, DataModel.RELATIONAL, List.of( new RelConstantColumnMappingRule( 5, value ), new RelConvertColumnMappingRule( 7, value, false ), new RelCopyColumnMappingRule( 8, value, false ) ), 6L, Map.of(), true );
            byte[] relBytes = new byte[4096];
            serializer.encode( new BinaryOutput( relBytes ), relational );
            assertEquals( relational, serializer.decode( new BinaryInput( relBytes ) ) );
            var rule = new DocumentConstantMappingRule( List.of( "metadata", "system" ), value );
            var original = new SchemaMapping( 1, "Constants", MappingKind.PHYSICAL_TO_LOGICAL, null, 2,
                    DataModel.DOCUMENT, DataModel.DOCUMENT, List.of( rule,
                            new DocumentCopyFieldMappingRule( List.of( "status" ), List.of( "status" ), value ),
                            new DocumentConvertFieldMappingRule( List.of( "count" ), List.of( "count" ), PolyType.VARCHAR, 100, null, value, false ) ), 3L, Map.of(), true );
            byte[] bytes = new byte[4096];
            var out = new BinaryOutput( bytes );
            serializer.encode( out, original );
            var in = new BinaryInput( bytes );
            assertEquals( original, serializer.decode( in ) );
            assertEquals( out.pos(), in.pos() );
        }
    }


    @Test
    void persistsEmptyDocumentOutputOptionsAndPreservesThemWhenCopyingMappings() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        var serializer = PolySerializable.buildSerializer( SchemaMapping.class );
        for ( boolean includeEmptyDocuments : List.of( true, false ) ) {
            var configured = new SchemaMapping( 1, "Output options", MappingKind.PHYSICAL_TO_LOGICAL, null, 2, DataModel.DOCUMENT, DataModel.DOCUMENT,
                    List.of( new DocumentCopyEntireMappingRule() ), 3L, Map.of(), includeEmptyDocuments );
            byte[] bytes = new byte[4096];
            var out = new BinaryOutput( bytes );
            serializer.encode( out, configured );
            assertEquals( configured, serializer.decode( new BinaryInput( bytes ) ) );
            assertEquals( includeEmptyDocuments, configured.withSourceAllocation( 4 ).includeEmptyDocuments() );
            assertEquals( includeEmptyDocuments, org.polypheny.db.catalog.entity.mapping.SchemaMappingManager.renameMapping( configured, "Renamed" ).includeEmptyDocuments() );
        }
    }


    @Test
    void roundTripsDocumentRulesWithPathsAndNullableConversionSettings() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        var serializer = PolySerializable.buildSerializer( SchemaMapping.class );
        var fields = List.<MappingRule>of( new DocumentCopyEntireMappingRule(),
                new DocumentCopyFieldMappingRule( List.of( "customer", "name" ), List.of( "buyer", "name" ), null ),
                new DocumentConvertFieldMappingRule( List.of( "amount" ), List.of( "amount" ), PolyType.DECIMAL, 12, 2, null, false ),
                new DocumentConvertFieldMappingRule( List.of( "count" ), List.of( "count" ), PolyType.INTEGER, null, null, null, false ),
                new DocumentConvertFieldMappingRule( List.of( "invalid" ), List.of( "error" ), PolyType.INTEGER, null, null, null, true ),
                new DocumentExcludeFieldMappingRule( List.of( "internal" ) ),
                new DocumentUnwindFieldMappingRule( List.of( "items" ), List.of( "colors" ) ) );
        var original = new SchemaMapping( 1, "Document rules", MappingKind.PHYSICAL_TO_LOGICAL, null, 2, DataModel.DOCUMENT, DataModel.DOCUMENT, fields, 3L, Map.of(), true );
        byte[] bytes = new byte[4096];
        var out = new BinaryOutput( bytes );
        serializer.encode( out, original );
        assertEquals( original, serializer.decode( new BinaryInput( bytes ) ) );
    }
}

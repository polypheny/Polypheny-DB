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

package org.polypheny.db.algebra.mapping;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.activej.serializer.BinaryInput;
import io.activej.serializer.BinaryOutput;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.mapping.expression.RelToDocumentMappingExpressionBuilder;
import org.polypheny.db.catalog.catalogs.RelAdapterCatalog;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.catalog.snapshot.impl.MappingSnapshotImpl;
import org.polypheny.db.type.PolySerializable;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.catalog.mapping.binding.RelToDocumentMappingBinding;
import org.polypheny.db.catalog.mapping.validation.RelToDocumentConversions;
import org.polypheny.db.catalog.mapping.validation.RelToDocumentMappingRulesValidator;

class RelToDocumentMappingRulesTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void allowsRepeatedSourceColumnsAtDistinctPathsAndEmptyOutputs() {
        assertDoesNotThrow( () -> RelToDocumentMappingRulesValidator.validate( List.of(
                copy( 10, "city" ), copy( 10, "address", "city" ),
                new DocumentConstantMappingRule( List.of( "status" ), PolyString.of( "active" ) ) ) ) );
        assertDoesNotThrow( () -> RelToDocumentMappingRulesValidator.validate( List.of() ) );
    }


    @Test
    void rejectsConflictsInEitherOrderIncludingConstants() {
        for ( var rules : List.of(
                List.<MappingRule>of( copy( 10, "address" ), copy( 11, "address", "city" ) ),
                List.<MappingRule>of( copy( 10, "address", "city" ), copy( 11, "address" ) ),
                List.<MappingRule>of( copy( 10, "city" ), new DocumentConstantMappingRule( List.of( "city" ), PolyNull.NULL ) ) ) ) {
            var failure = assertThrows( MappingValidationException.class, () -> RelToDocumentMappingRulesValidator.validate( rules ) );
            assertTrue( failure.fieldErrors.containsKey( "rules.1.targetPath" ) );
        }
    }


    @Test
    void rejectsInvalidPathsAndArrayExpansion() {
        for ( var path : List.of( List.<String>of(), List.of( "a.b" ), List.of( "a", "*" ), List.of( "a", "0" ), List.of( "" ) ) ) {
            assertThrows( MappingValidationException.class,
                    () -> RelToDocumentMappingRulesValidator.validate( List.of( new RelToDocumentCopyColumnMappingRule( 10, path, null ) ) ) );
        }
        assertThrows( MappingValidationException.class, () -> RelToDocumentMappingRulesValidator.validate(
                List.of( new DocumentUnwindFieldMappingRule( List.of( "a" ), List.of( "a" ) ) ) ) );
        assertThrows( MappingValidationException.class, () -> RelToDocumentMappingRulesValidator.validate(
                List.of( new DocumentCopyEntireMappingRule() ) ) );
    }


    @Test
    void validatesConversionParametersAndExclusiveErrorFallback() {
        for ( var conversion : List.of(
                convert( null, null, null, null, false ),
                convert( PolyType.INTEGER, 3, null, null, false ),
                convert( PolyType.DECIMAL, 3, 4, null, false ),
                convert( PolyType.VARCHAR, 0, null, null, false ),
                convert( PolyType.INTEGER, null, null, PolyNull.NULL, true ) ) ) {
            assertThrows( MappingValidationException.class, () -> RelToDocumentMappingRulesValidator.validate( List.of( conversion ) ) );
        }
        assertDoesNotThrow( () -> RelToDocumentMappingRulesValidator.validate( List.of(
                convert( PolyType.DECIMAL, 12, 2, PolyNull.NULL, false ) ) ) );
    }


    @Test
    void validatesSourceMembershipAndAllowsDefaultsOfDifferentTypes() {
        var factory = AlgDataTypeFactory.DEFAULT;
        var source = Map.of( 10L, factory.createPolyType( PolyType.VARCHAR, 20 ) );
        assertDoesNotThrow( () -> RelToDocumentMappingRulesValidator.validateSource(
                List.of( convert( PolyType.INTEGER, null, null, null, false ) ), source, factory ) );
        assertThrows( MappingValidationException.class, () -> RelToDocumentMappingRulesValidator.validateSource(
                List.of( copy( 11, "other" ) ), source, factory ) );
        assertDoesNotThrow( () -> RelToDocumentMappingRulesValidator.validateSource(
                List.of( convert( PolyType.BIGINT, null, null, PolyString.of( "failure" ), false ) ), source, factory ) );
    }


    @Test
    void validatesDocumentSourcesParametersAndFallbacks() {
        var factory = AlgDataTypeFactory.DEFAULT;
        var rule = convert( PolyType.DOCUMENT, null, null, PolyString.of( "{\"city\":\"unknown\"}" ), false );
        for ( var type : List.of( PolyType.CHAR, PolyType.VARCHAR, PolyType.TEXT, PolyType.JSON ) ) {
            var source = factory.createPolyType( type );
            assertTrue( RelToDocumentConversions.targetTypes( source ).contains( PolyType.DOCUMENT ) );
            assertDoesNotThrow( () -> RelToDocumentMappingRulesValidator.validateSource( List.of( rule ), Map.of( 10L, source ), factory ) );
        }
        for ( var source : List.of( factory.createPolyType( PolyType.INTEGER ), factory.createPolyType( PolyType.VARBINARY, 8 ),
                factory.createArrayType( factory.createPolyType( PolyType.VARCHAR, 20 ), -1 ) ) ) {
            assertTrue( !RelToDocumentConversions.targetTypes( source ).contains( PolyType.DOCUMENT ) );
            var error = assertThrows( MappingValidationException.class,
                    () -> RelToDocumentMappingRulesValidator.validateSource( List.of( rule ), Map.of( 10L, source ), factory ) );
            assertTrue( error.fieldErrors.containsKey( "rules.0.targetType" ) );
        }
        var sources = Map.of( 10L, factory.createPolyType( PolyType.VARCHAR, 100 ) );
        for ( var text : List.of( "bad", "[]", "null", "42", "{} {}" ) ) {
            var fallback = convert( PolyType.DOCUMENT, null, null, PolyString.of( text ), false );
            assertDoesNotThrow( () -> RelToDocumentMappingRulesValidator.validateSource( List.of( fallback ), sources, factory ) );
        }
        for ( var invalid : List.of( convert( PolyType.DOCUMENT, 10, null, null, false ), convert( PolyType.DOCUMENT, null, 2, null, false ) ) ) {
            assertThrows( MappingValidationException.class, () -> RelToDocumentMappingRulesValidator.validate( List.of( invalid ) ) );
        }
        assertDoesNotThrow( () -> RelToDocumentMappingRulesValidator.validateSource(
                List.of( convert( PolyType.DOCUMENT, null, null, PolyNull.NULL, false ) ), sources, factory ) );
    }


    @Test
    void validatesCopySourceTypes() {
        var factory = AlgDataTypeFactory.DEFAULT;
        var rules = List.<MappingRule>of( copy( 10, "value" ) );
        var nullableInteger = factory.createTypeWithNullability( factory.createPolyType( PolyType.INTEGER ), true );
        assertDoesNotThrow( () -> RelToDocumentMappingRulesValidator.validateSource( rules, Map.of( 10L, nullableInteger ), factory ) );
        var failure = assertThrows( MappingValidationException.class, () -> RelToDocumentMappingRulesValidator.validateSource(
                rules, Map.of( 10L, factory.createPolyType( PolyType.VARBINARY, 8 ) ), factory ) );
        assertTrue( failure.fieldErrors.containsKey( "rules.0.sourceColumnId" ) );
    }


    @Test
    void freezesPathsAndRoundTripsCrossModelRules() {
        var path = new ArrayList<>( List.of( "city" ) );
        var copy = new RelToDocumentCopyColumnMappingRule( 10, path, null );
        path.clear();
        assertEquals( List.of( "city" ), copy.targetPath() );
        assertThrows( UnsupportedOperationException.class, () -> copy.targetPath().clear() );
        var serializer = PolySerializable.buildSerializer( SchemaMapping.class );
        for ( var fallback : java.util.Arrays.asList( null, PolyNull.NULL, PolyString.of( "unknown" ) ) ) {
            var original = mapping( 1, List.of( new RelToDocumentCopyColumnMappingRule( 10, copy.targetPath(), fallback ), convert( PolyType.VARCHAR, 30, null, fallback, false ),
                    new DocumentConstantMappingRule( List.of( "status" ), PolyString.of( "active" ) ) ) );
            byte[] bytes = new byte[4096];
            serializer.encode( new BinaryOutput( bytes ), original );
            assertEquals( original, serializer.decode( new BinaryInput( bytes ) ) );
        }
    }


    @Test
    void indexesSourceReferencesIndependentlyOfTargets() {
        var first = mapping( 1, List.of( copy( 10, "city" ) ) );
        var second = mapping( 2, List.of() );
        var definitions = new ArrayList<>( List.of( first, second ) );
        var snapshot = new MappingSnapshotImpl( definitions );
        definitions.clear();
        assertEquals( List.of( first, second ), snapshot.getMappingsForSourceAllocation( 100 ) );
        assertEquals( List.of(), snapshot.getMappingsForSourceAllocation( 999 ) );
        assertThrows( UnsupportedOperationException.class, () -> snapshot.getMappingsForSourceAllocation( 100 ).clear() );
        assertEquals( List.of( first ), snapshot.getMappingsForLogicalEntity( 201 ) );
    }


    @Test
    void rejectsCrossModelRulesInSameModelMappings() {
        for ( var model : List.of( DataModel.RELATIONAL, DataModel.DOCUMENT ) ) {
            var invalid = new SchemaMapping( 1, "wrong family", MappingKind.PHYSICAL_TO_LOGICAL, null, 201,
                    model, model, List.of( copy( 10, "city" ) ), 100L, Map.of(), true );
            assertThrows( MappingException.class, () -> new MappingSnapshotImpl( List.of( invalid ) ) );
        }
    }


    @Test
    void resolvesColumnsByIdentityAfterInputReordering() {
        var factory = AlgDataTypeFactory.DEFAULT;
        var column = PhysicalColumn.builder().id( 10 ).name( "CITY" ).logicalName( "city" )
                .allocId( 100 ).logicalEntityId( 130 ).adapterId( 150 ).position( 0 )
                .type( PolyType.VARCHAR ).length( 20 ).nullable( true ).build();
        var binding = new RelToDocumentMappingBinding( 1, 100, 130, 150, 160, Map.of( 10L, column ) );
        var reordered = factory.builder().add( 11L, "other", "OTHER", factory.createPolyType( PolyType.INTEGER ) )
                .add( 10L, "city", "CITY", column.getAlgDataType( factory ) ).build();
        assertEquals( 1, RelToDocumentMappingExpressionBuilder.resolveSourceField( binding, 10, reordered, factory ).getIndex() );
        var stale = factory.builder().add( 10L, "city", "CITY", factory.createPolyType( PolyType.INTEGER ) ).build();
        assertThrows( MappingException.class, () -> RelToDocumentMappingExpressionBuilder.resolveSourceField( binding, 10, stale, factory ) );
    }


    @Test
    void requiresExplicitSourceAndPreservesRowCardinality() {
        var valid = mapping( 1, List.of() );
        for ( var invalid : List.of(
                new SchemaMapping( 1, "invalid", valid.kind(), null, 201, valid.sourceModel(), valid.targetModel(),
                        List.of(), null, Map.of(), true ),
                new SchemaMapping( 1, "invalid", valid.kind(), null, 201, valid.sourceModel(), valid.targetModel(),
                        List.of(), 100L, Map.of(), false ) ) ) {
            assertThrows( MappingException.class, () -> new MappingSnapshotImpl( List.of( invalid ) ) );
        }
    }


    @Test
    void bindsExistingRelationalAllocationToDifferentDocumentTarget() {
        var source = new AllocationTable( 100, 110, 120, 130, 140, 150 );
        var column = PhysicalColumn.builder().id( 10 ).name( "CITY" ).logicalName( "city" )
                .allocId( 100 ).logicalEntityId( 130 ).adapterId( 150 ).position( 0 )
                .type( PolyType.VARCHAR ).length( 20 ).nullable( true ).build();
        var physical = new PhysicalTable( 160, 100, 130, "customers", List.of( column ), 140, "public", List.of(), 150 );
        var catalog = new RelAdapterCatalog( 150 );
        catalog.addPhysical( source, physical );
        var binding = RelToDocumentMappingBinding.create( mapping( 1, List.of( copy( 10, "address", "city" ) ) ), source, catalog );
        assertEquals( 130, binding.logicalEntityId() );
        assertEquals( 0, RelToDocumentMappingExpressionBuilder.resolveSourceField( binding, 10, physical.getTupleType(), AlgDataTypeFactory.DEFAULT ).getIndex() );
        assertThrows( MappingException.class, () -> RelToDocumentMappingExpressionBuilder.resolveSourceField( binding, 99, physical.getTupleType(), AlgDataTypeFactory.DEFAULT ) );
        catalog.fields.clear();
        assertThrows( MappingException.class, () -> RelToDocumentMappingBinding.create( mapping( 1, List.of( copy( 10, "city" ) ) ), source, catalog ) );
    }


    private static RelToDocumentCopyColumnMappingRule copy( long source, String... path ) {
        return new RelToDocumentCopyColumnMappingRule( source, List.of( path ), null );
    }


    private static RelToDocumentConvertColumnMappingRule convert( PolyType type, Integer precision, Integer scale,
            org.polypheny.db.type.entity.PolyValue fallback, boolean error ) {
        return new RelToDocumentConvertColumnMappingRule( 10, List.of( "converted" ), type, precision, scale, fallback, error );
    }


    private static SchemaMapping mapping( long id, List<MappingRule> rules ) {
        return new SchemaMapping( id, "mapping_" + id, MappingKind.PHYSICAL_TO_LOGICAL, null, 200 + id,
                DataModel.RELATIONAL, DataModel.DOCUMENT, rules, 100L, Map.of(), true );
    }

}


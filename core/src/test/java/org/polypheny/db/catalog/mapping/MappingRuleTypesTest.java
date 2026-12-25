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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.ArrayList;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.mapping.validation.MappingValueValidator;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingValueType;
import org.polypheny.db.catalog.entity.mapping.rules.RelConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RuleDefinition;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.ddl.DocumentMappingUpdate;
import org.polypheny.db.nodes.IntervalQualifierImpl;
import org.polypheny.db.nodes.TimeUnitRange;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class MappingRuleTypesTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void validatesBackendValuesAgainstTheSuppliedTypes() {
        for ( PolyValue value : List.of( PolyString.of( "CRM" ), PolyInteger.of( 42 ), PolyBoolean.of( false ), PolyNull.NULL ) ) {
            var errors = new LinkedHashMap<String, String>();
            MappingValueValidator.validateValue( value, Set.of(), "constant", "Constant", "value", errors );
            assertTrue( errors.containsKey( "value" ) );
            errors.clear();
            var supported = DocumentConstantMappingRule.DEFINITION.supportedConstantTypes();
            MappingValueValidator.validateValue( value, supported, "constant", "Constant", "value", errors );
            assertTrue( errors.isEmpty() );
        }
    }

    @Test
    void rejectsInvalidNativeCommandValuesWithoutAnApiConverter() {
        var field = new DocumentMappingUpdate.Field( DocumentConstantMappingRule.DEFINITION.id(), List.of(), List.of( "target" ),
                null, null, null, org.polypheny.db.type.entity.document.PolyDocument.ofDocument( java.util.Map.of() ) );
        var failure = assertThrows( MappingValidationException.class, () -> field.toMappingRule( 0 ) );
        assertTrue( failure.fieldErrors.containsKey( "rules.0.value" ) );
        var constant = new org.polypheny.db.ddl.RelMappingUpdate.ConstantColumn( null, "amount",
                org.polypheny.db.type.entity.numerical.PolyDouble.of( Double.NaN ) );
        failure = assertThrows( MappingValidationException.class, () -> constant.validatedValue( "constants.0" ) );
        assertTrue( failure.fieldErrors.containsKey( "constants.0.value" ) );
    }


    @Test
    void validatesConversionTargetsFromTheRuleDeclaration() {
        var definition = DocumentConvertFieldMappingRule.DEFINITION;
        for ( PolyType type : PolyType.values() ) {
            var field = new DocumentMappingUpdate.Field( definition.id(), List.of( "source" ), List.of( "target" ), type, null, null );
            if ( definition.supportedTargetTypes().contains( type ) ) {
                assertEquals( type, ((DocumentConvertFieldMappingRule) field.toMappingRule( 0 )).targetType() );
            } else {
                assertThrows( MappingValidationException.class, () -> field.toMappingRule( 0 ), type.name() );
            }
        }
    }

    @Test
    void relationalConversionPreservesSupportedScalarPairs() {
        var factory = AlgDataTypeFactory.DEFAULT;
        for ( PolyType source : List.of( PolyType.BOOLEAN, PolyType.TINYINT, PolyType.SMALLINT, PolyType.INTEGER, PolyType.BIGINT,
                PolyType.DECIMAL, PolyType.FLOAT, PolyType.REAL, PolyType.DOUBLE, PolyType.DATE, PolyType.TIME, PolyType.TIMESTAMP,
                PolyType.CHAR, PolyType.VARCHAR, PolyType.TEXT, PolyType.BINARY, PolyType.VARBINARY,
                PolyType.JSON, PolyType.GEOMETRY, PolyType.FILE, PolyType.IMAGE, PolyType.VIDEO, PolyType.AUDIO ) ) {
            var sourceType = factory.createPolyType( source );
            for ( PolyType target : ScalarConversions.targetTypes( sourceType ) ) {
                assertTrue( RelConvertColumnMappingRule.supports( sourceType, factory.createPolyType( target ) ), source + " to " + target );
            }
        }
        var interval = factory.createIntervalType( new IntervalQualifierImpl( TimeUnitRange.DAY_TO_SECOND, 2, 3 ) );
        assertTrue( RelConvertColumnMappingRule.supports( interval, interval ) );
        assertFalse( RelConvertColumnMappingRule.supports( factory.createPolyType( PolyType.BOOLEAN ), factory.createPolyType( PolyType.DATE ) ) );
    }


    @Test
    void relationalConversionRejectsUndeclaredTargetsEvenForIdentityConversions() {
        var factory = AlgDataTypeFactory.DEFAULT;
        for ( PolyType type : List.of( PolyType.ANY, PolyType.NULL, PolyType.SYMBOL ) ) {
            var target = factory.createPolyType( type );
            assertTrue( ScalarConversions.supports( target, target ), type.name() );
            assertFalse( RelConvertColumnMappingRule.DEFINITION.supportedTargetTypes().contains( type ), type.name() );
            assertFalse( RelConvertColumnMappingRule.supports( target, target ), type.name() );
        }
        assertFalse( RelConvertColumnMappingRule.DEFINITION.supportedTargetTypes().contains( PolyType.ARRAY ) );
        assertFalse( RelConvertColumnMappingRule.DEFINITION.supportedTargetTypes().contains( PolyType.DOCUMENT ) );
        assertFalse( RelConvertColumnMappingRule.DEFINITION.supportedTargetTypes().contains( PolyType.GRAPH ) );
    }


    @Test
    void relationalDefaultsMustFitDecimalPrecisionAndScaleWithoutRounding() {
        var factory = AlgDataTypeFactory.DEFAULT;
        var value = PolyValue.fromJson( "123.45" );
        var valid = factory.createPolyType( PolyType.DECIMAL, 6, 2 );
        assertEquals( value.asNumber().bigDecimalValue(), MappingValueValidator.convertRelationalDefault( value, valid ).asNumber().bigDecimalValue() );
        assertEquals( value.asNumber().bigDecimalValue(), MappingValueValidator.convertRelationalDefault( PolyString.of( "123.4500" ), valid ).asNumber().bigDecimalValue() );
        for ( var target : List.of( factory.createPolyType( PolyType.DECIMAL, 4, 2 ), factory.createPolyType( PolyType.DECIMAL, 6, 1 ),
                factory.createPolyType( PolyType.DECIMAL, 6, 4 ) ) ) {
            var errors = new LinkedHashMap<String, String>();
            MappingValueValidator.validateRelationalDefault( value, target, RelConvertColumnMappingRule.DEFINITION.supportedDefaultTypes(), "Convert", "defaultValue", errors );
            assertTrue( errors.get( "defaultValue" ).contains( target.toString() ) );
        }
    }


    @Test
    void relationalDefaultsMustFitTextAndBinaryLengthsWithoutTruncation() {
        var factory = AlgDataTypeFactory.DEFAULT;
        assertEquals( PolyString.of( "hello" ), MappingValueValidator.convertRelationalDefault( PolyString.of( "hello" ), factory.createPolyType( PolyType.VARCHAR, 5 ) ) );
        assertThrows( IllegalArgumentException.class, () -> MappingValueValidator.convertRelationalDefault( PolyString.of( "hello" ), factory.createPolyType( PolyType.VARCHAR, 4 ) ) );
        for ( PolyType type : List.of( PolyType.BINARY, PolyType.VARBINARY ) ) {
            assertEquals( 3, MappingValueValidator.convertRelationalDefault( PolyString.of( "010203" ), factory.createPolyType( type, 3 ) ).asBinary().value.length );
            assertThrows( IllegalArgumentException.class, () -> MappingValueValidator.convertRelationalDefault( PolyString.of( "010203" ), factory.createPolyType( type, 2 ) ) );
        }
    }


    @Test
    void relationalDateDefaultsUseTheSqlCalendarAndReportInvalidDates() {
        var target = AlgDataTypeFactory.DEFAULT.createPolyType( PolyType.DATE );
        assertEquals( "1000-10-10", MappingValueValidator.convertRelationalDefault( PolyString.of( "1000-10-10" ), target ).toJson() );
        var errors = new LinkedHashMap<String, String>();
        MappingValueValidator.validateRelationalDefault( PolyString.of( "1582-10-10" ), target,
                RelConvertColumnMappingRule.DEFINITION.supportedDefaultTypes(), "Convert", "columns.101.defaultValue", errors );
        assertTrue( errors.get( "columns.101.defaultValue" ).contains( "Invalid DATE value" ) );
    }


    @Test
    void relationalDefaultsMustFitTemporalPrecisionWithoutTruncation() {
        var factory = AlgDataTypeFactory.DEFAULT;
        for ( PolyType type : List.of( PolyType.TIME, PolyType.TIMESTAMP ) ) {
            String prefix = type == PolyType.TIME ? "" : "2026-12-18 ";
            assertThrows( IllegalArgumentException.class, () -> MappingValueValidator.convertRelationalDefault( PolyString.of( prefix + "12:34:56.123" ), factory.createPolyType( type, 2 ) ) );
            assertEquals( MappingValueValidator.convertRelationalDefault( PolyString.of( prefix + "12:34:56.120" ), factory.createPolyType( type, 3 ) ),
                    MappingValueValidator.convertRelationalDefault( PolyString.of( prefix + "12:34:56.120" ), factory.createPolyType( type, 2 ) ) );
        }
    }


    @Test
    void typeCapabilitiesRetainSuppliedSetsAndDeclarationOrder() {
        var targets = RuleDefinition.orderedSet( PolyType.VARCHAR, PolyType.INTEGER, PolyType.VARCHAR );
        var defaults = RuleDefinition.orderedSet( MappingValueType.NULL, MappingValueType.STRING );
        Set<MappingValueType> constants = Set.of();
        var definition = new RuleDefinition<>( "test", "Test", DocumentCopyFieldMappingRule.class,
                targets, defaults, constants );
        assertSame( targets, definition.supportedTargetTypes() );
        assertSame( defaults, definition.supportedDefaultTypes() );
        assertSame( constants, definition.supportedConstantTypes() );
        assertEquals( List.of( PolyType.VARCHAR, PolyType.INTEGER ), new ArrayList<>( definition.supportedTargetTypes() ) );
        assertEquals( Set.of( MappingValueType.NULL, MappingValueType.STRING ), definition.supportedDefaultTypes() );
        assertTrue( definition.supportedConstantTypes().isEmpty() );
    }


    @Test
    void errorFallbackIsACapabilityOfTheDefaultTypeDeclaration() {
        assertTrue( DocumentConvertFieldMappingRule.DEFINITION.supportedDefaultTypes().contains( MappingValueType.ERROR ) );
        assertFalse( DocumentCopyFieldMappingRule.DEFINITION.supportedDefaultTypes().contains( MappingValueType.ERROR ) );
        var copy = new DocumentMappingUpdate.Field( DocumentCopyFieldMappingRule.DEFINITION.id(), List.of( "source" ), List.of( "target" ),
                null, null, null, null, null, true );
        assertThrows( MappingValidationException.class, () -> copy.toMappingRule( 0 ) );
        var convert = new DocumentMappingUpdate.Field( DocumentConvertFieldMappingRule.DEFINITION.id(), List.of( "source" ), List.of( "target" ),
                PolyType.INTEGER, null, null, null, null, true );
        assertTrue( ((DocumentConvertFieldMappingRule) convert.toMappingRule( 0 )).errorAsDefault() );
    }
}

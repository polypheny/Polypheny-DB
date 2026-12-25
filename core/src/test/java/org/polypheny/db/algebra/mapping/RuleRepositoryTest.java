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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.mapping.RelToDocumentFieldTransformer.FieldExpression;
import org.polypheny.db.algebra.mapping.RuleRepository.Registration;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RuleDefinition;
import org.polypheny.db.catalog.exceptions.MappingDuplicateException;
import org.polypheny.db.catalog.exceptions.MappingMissingException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.algebra.mapping.expression.DocumentMappingExpressionBuilder;

class RuleRepositoryTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        DocProjectionTestSupport.ensureCodegenLanguages();
    }


    @Test
    void dispatchesRelationalTransformerUsingTheDefinition() {
        var rule = new CustomRule( "Ada" );
        var expected = DocProjectionTestSupport.REX.makeLiteral( rule.value() );
        var target = DocProjectionTestSupport.TYPE_FACTORY.builder().add( 1L, "name", null, expected.getType() ).build().getFields().get( 0 );
        var registration = new Registration<>( CustomRule.DEFINITION, ( value, field, builder ) -> {
            assertSame( rule, value );
            return expected;
        }, null );
        var transformers = new RelColumnMappingTransformers( List.of( registration ) );
        assertSame( expected, transformers.transform( rule, target, null ) );
    }


    @Test
    void dispatchesDocumentTransformerUsingTheDefinition() {
        var rule = new CustomRule( "Ada" );
        var mapping = new SchemaMapping( 1, "Customers", MappingKind.PHYSICAL_TO_LOGICAL, null, 2, DataModel.DOCUMENT, DataModel.DOCUMENT,
                List.of(), 3L, Map.of(), true );
        var builder = new DocumentMappingExpressionBuilder( mapping, DocProjectionTestSupport.INPUT, DocProjectionTestSupport.REX );
        var expected = new DocumentFieldMappingTransformationResult(
                DocProjectionTestSupport.REX.makeArray( builder.getFieldType(), List.of( PolyString.of( rule.value() ) ) ), List.of( "name" ), List.of() );
        var registration = new Registration<>( CustomRule.DEFINITION, null, ( value, expressionBuilder ) -> {
            assertSame( rule, value );
            return expected;
        } );
        var transformers = new DocumentFieldMappingTransformers( List.of( registration ) );
        assertSame( expected, transformers.transform( rule, builder ) );
    }


    @Test
    void dispatchesRelationalToDocumentTransformerUsingTheDefinition() {
        var rule = new CustomRule( "Ada" );
        var registration = new Registration<>( CustomRule.DEFINITION, null, null, ( value, builder ) -> {
            assertSame( rule, value );
            return new FieldExpression( List.of( "name" ), DocProjectionTestSupport.REX.makeLiteral( value.value() ) );
        } );
        var transformers = new RelToDocumentFieldTransformers( List.of( registration ) );
        var result = transformers.transform( rule, null );
        assertEquals( List.of( "name" ), result.targetPath() );
        assertEquals( DocProjectionTestSupport.REX.makeLiteral( rule.value() ), result.value() );
    }


    @Test
    void relationalToDocumentRegistryRejectsDuplicateAndMissingDefinitions() {
        var registration = new Registration<>( CustomRule.DEFINITION, null, null, ( rule, builder ) ->
                new FieldExpression( List.of( "name" ), DocProjectionTestSupport.REX.makeLiteral( rule.value() ) ) );
        assertThrows( MappingDuplicateException.class, () -> new RelToDocumentFieldTransformers( List.of( registration, registration ) ) );
        var empty = new RelToDocumentFieldTransformers( List.of() );
        assertThrows( MappingMissingException.class, () -> empty.transform( new CustomRule( "Ada" ), null ) );
    }


    @Test
    void sharesConstantRegistrationBetweenDocumentTargetDirections() {
        var document = RuleRepository.docFieldRegistrations().stream()
                .filter( registration -> registration.definition() == DocumentConstantMappingRule.DEFINITION ).findFirst().orElseThrow();
        var relationalToDocument = RuleRepository.relToDocumentRegistrations().stream()
                .filter( registration -> registration.definition() == DocumentConstantMappingRule.DEFINITION ).findFirst().orElseThrow();
        assertSame( document, relationalToDocument );
    }


    private record CustomRule( String value ) implements MappingRule {

        private static final RuleDefinition<CustomRule> DEFINITION = new RuleDefinition<>( "custom", "Custom", CustomRule.class,
                Set.of(), Set.of(), Set.of() );
    }

}

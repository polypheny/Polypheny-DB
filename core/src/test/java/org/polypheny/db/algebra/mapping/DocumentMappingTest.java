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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.exceptions.MappingExecutionException;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.catalog.entity.mapping.rules.RuleDefinition;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class DocumentMappingTest {

    @BeforeAll
    static void initializeTestHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }

    @Test
    void copiesConvertsAndExcludesWithoutChangingThePhysicalDocument() {
        var source = document( "{\"_id\":\"a1\",\"name\":\"Ada\",\"amount\":\"42.50\",\"internal\":true,\"extra\":[1,2]}" );
        String original = source.toJson();
        List<MappingRule> rules = List.of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "name", "customer.name", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "name", "alias", null ), field( DocumentConvertFieldMappingRule.DEFINITION, "amount", "payment.total", PolyType.DECIMAL ),
                field( DocumentExcludeFieldMappingRule.DEFINITION, "internal", "", null ) );
        var output = projection( rules ).transform( source, null );
        assertEquals( document( "{\"_id\":\"a1\",\"customer\":{\"name\":\"Ada\"},\"alias\":\"Ada\",\"payment\":{\"total\":42.50},\"extra\":[1,2]}" ), output );
        var reversed = new ArrayList<>( rules );
        Collections.reverse( reversed );
        assertEquals( output, projection( reversed ).transform( source, null ) );
        assertEquals( original, source.toJson() );
    }


    @Test
    void selectedFieldsOmitUnselectedIdentityAndMissingFields() {
        var rules = List.<MappingRule>of( field( DocumentCopyFieldMappingRule.DEFINITION, "customer.name", "buyer.name", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "optional", "optional", null ), field( DocumentCopyFieldMappingRule.DEFINITION, "missing", "missing", null ) );
        var output = projection( rules ).transform( document( "{\"_id\":\"a1\",\"customer\":{\"name\":\"Ada\",\"secret\":true},\"optional\":null,\"newField\":42}" ), null );
        assertEquals( document( "{\"buyer\":{\"name\":\"Ada\"},\"optional\":null}" ), output );
        assertEquals( document( "{}" ), projection( List.of() ).transform( document( "{\"_id\":\"a1\",\"other\":1}" ), null ) );
    }


    @Test
    void selectedFieldsIncludeIdentityOnlyThroughExplicitRules() {
        var source = document( "{\"_id\":\"a1\",\"customerId\":42,\"name\":\"Ada\"}" );
        assertEquals( document( "{\"_id\":\"a1\"}" ), projection( List.of( field( DocumentCopyFieldMappingRule.DEFINITION, "_id", "_id", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"identifier\":\"a1\"}" ), projection( List.of( field( DocumentCopyFieldMappingRule.DEFINITION, "_id", "identifier", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"_id\":42}" ), projection( List.of( field( DocumentCopyFieldMappingRule.DEFINITION, "customerId", "_id", null ) ) ).transform( source, null ) );
    }


    @Test
    void entireDocumentAcceptsExplicitIdentityCopiesWithoutChangingTheDocument() {
        var rules = List.<MappingRule>of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "_id", "_id", null ) );
        var projection = projection( rules );
        for ( String json : List.of( "{\"_id\":\"a1\",\"name\":\"Ada\"}", "{\"_id\":42,\"name\":\"Ada\"}",
                "{\"_id\":{\"key\":1},\"name\":\"Ada\"}", "{\"_id\":null,\"name\":\"Ada\"}", "{\"name\":\"Ada\"}" ) ) {
            var source = document( json );
            String original = source.toJson();
            assertEquals( document( json ), projection.transform( source, null ) );
            assertEquals( original, source.toJson() );
        }
    }


    @Test
    void entireDocumentTreatsIdentityAsAnOrdinaryField() {
        var source = document( "{\"_id\":\"42\",\"customerId\":7,\"name\":\"Ada\"}" );
        assertEquals( source, projection( List.of( new DocumentCopyEntireMappingRule() ) ).transform( source, null ) );
        assertEquals( document( "{\"identifier\":\"42\",\"customerId\":7,\"name\":\"Ada\"}" ),
                projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "_id", "identifier", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"_id\":42,\"customerId\":7,\"name\":\"Ada\"}" ),
                projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentConvertFieldMappingRule.DEFINITION, "_id", "_id", PolyType.INTEGER ) ) ).transform( source, null ) );
        assertEquals( document( "{\"customerId\":7,\"name\":\"Ada\"}" ),
                projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentExcludeFieldMappingRule.DEFINITION, "_id", "", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"_id\":7,\"name\":\"Ada\"}" ), projection( List.of( new DocumentCopyEntireMappingRule(),
                field( DocumentExcludeFieldMappingRule.DEFINITION, "_id", "", null ), field( DocumentCopyFieldMappingRule.DEFINITION, "customerId", "_id", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"_id\":{\"other\":true},\"identifier\":\"a1\",\"name\":\"Ada\"}" ),
                projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "_id.key", "identifier", null ) ) )
                        .transform( document( "{\"_id\":{\"key\":\"a1\",\"other\":true},\"name\":\"Ada\"}" ), null ) );
        assertEquals( document( "{\"_id\":\"42\",\"customerId\":7,\"name\":\"Ada\"}" ), source );
    }


    @Test
    void identityRulesStillRejectOverlappingTargets() {
        var identityCopy = field( DocumentCopyFieldMappingRule.DEFINITION, "_id", "_id", null );
        var error = assertThrows( MappingValidationException.class,
                () -> DocumentMappingRulesValidator.validate( List.of( new DocumentCopyEntireMappingRule(), identityCopy, identityCopy ) ) );
        assertTrue( error.fieldErrors.containsKey( "rules.2.targetPath" ) );
    }


    @Test
    void preservesNullsAndSkipsAbsentSourcesWithoutCreatingParentObjects() {
        var projection = projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "missing", "new.parent", null ),
                field( DocumentConvertFieldMappingRule.DEFINITION, "optional", "optional", PolyType.INTEGER ) ) );
        assertEquals( document( "{\"optional\":null}" ), projection.transform( document( "{\"optional\":null}" ), null ) );
        var values = projection( List.of( field( DocumentCopyFieldMappingRule.DEFINITION, "empty", "empty", null ), field( DocumentCopyFieldMappingRule.DEFINITION, "object", "object", null ) ) );
        assertEquals( document( "{\"empty\":[],\"object\":{}}" ), values.transform( document( "{\"empty\":[],\"object\":{}}" ), null ) );
    }


    @Test
    void reportsDestinationConflictsAndInvalidConversionsWithContext() {
        var copy = projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "name", "buyer.name", null ) ) );
        var conflict = assertThrows( MappingExecutionException.class,
                () -> copy.transform( document( "{\"name\":\"Ada\",\"buyer\":{\"name\":\"Existing\"}}" ), null ) );
        assertTrue( conflict.getMessage().contains( "buyer.name" ) );
        assertThrows( MappingExecutionException.class, () -> copy.transform( document( "{\"name\":\"Ada\",\"buyer\":null}" ), null ) );
        var conversion = projection( List.of( field( DocumentConvertFieldMappingRule.DEFINITION, "amount", "amount", PolyType.INTEGER ) ) );
        assertTrue( assertThrows( MappingExecutionException.class, () -> conversion.transform( document( "{\"amount\":\"bad\"}" ), null ) )
                .getMessage().contains( "amount" ) );
    }


    @Test
    void treatsNestedPathsThroughNonObjectsAsMissingInBothModes() {
        var fields = List.<MappingRule>of( field( DocumentCopyFieldMappingRule.DEFINITION, "values.name", "extracted.name", null ),
                field( DocumentConvertFieldMappingRule.DEFINITION, "values.age", "extracted.age", PolyType.INTEGER ) );
        var selected = projection( fields );
        var entireRules = new ArrayList<MappingRule>( fields );
        entireRules.add( new DocumentCopyEntireMappingRule() );
        var entire = projection( entireRules );
        for ( String value : List.of( "\"red\"", "42", "true", "null", "[]", "[{\"name\":\"Alice\"}]" ) ) {
            var source = document( "{\"values\":%s,\"other\":true}".formatted( value ) );
            String original = source.toJson();
            assertEquals( document( "{}" ), selected.transform( source, null ) );
            assertEquals( document( original ), entire.transform( source, null ) );
            assertEquals( original, source.toJson() );
        }
    }


    @Test
    void distinguishesMissingNestedFieldsFromExplicitNullValues() {
        var selected = projection( List.of( field( DocumentCopyFieldMappingRule.DEFINITION, "values.name", "name", null ) ) );
        assertEquals( document( "{}" ), selected.transform( document( "{\"values\":{}}" ), null ) );
        assertEquals( document( "{\"name\":null}" ), selected.transform( document( "{\"values\":{\"name\":null}}" ), null ) );
        assertEquals( document( "{\"name\":\"Alice\"}" ), selected.transform( document( "{\"values\":{\"name\":\"Alice\"}}" ), null ) );
    }


    @Test
    void rejectsOverlappingTargetsAndIncompatibleModes() {
        for ( var rules : List.<List<MappingRule>>of(
                List.of( field( DocumentCopyFieldMappingRule.DEFINITION, "a", "buyer", null ), field( DocumentCopyFieldMappingRule.DEFINITION, "b", "buyer.name", null ) ),
                List.of( field( DocumentExcludeFieldMappingRule.DEFINITION, "a", "", null ) ),
                List.of( field( DocumentConvertFieldMappingRule.DEFINITION, "a", "b", null ) ),
                List.of( field( DocumentConvertFieldMappingRule.DEFINITION, "a", "b", PolyType.ARRAY ) ) ) ) {
            assertFalse( assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( rules ) ).fieldErrors.isEmpty() );
        }
    }


    @Test
    void requiresDestinationsForTargetSupportingRulesEvenWhenTheirTargetPathIsEmpty() {
        for ( var field : List.<DocumentFieldMappingRule>of(
                new DocumentCopyFieldMappingRule( List.of( "source" ), List.of() ),
                new DocumentConvertFieldMappingRule( List.of( "source" ), List.of(), PolyType.INTEGER, null, null ),
                new DocumentUnwindFieldMappingRule( List.of( "source" ), List.of() ) ) ) {
            assertTrue( field.supportsTargetPath() );
            var error = assertThrows( MappingValidationException.class,
                    () -> DocumentMappingRulesValidator.validate( List.of( new DocumentCopyEntireMappingRule(), field ) ) );
            assertTrue( error.fieldErrors.containsKey( "rules.1.targetPath" ) );
        }
        DocumentFieldMappingRule exclude = new DocumentExcludeFieldMappingRule( List.of( "internal" ) );
        assertFalse( exclude.supportsTargetPath() );
        assertTrue( exclude.targetPath().isEmpty() );
        DocumentMappingRulesValidator.validate( List.of( new DocumentCopyEntireMappingRule(), exclude ) );
    }


    @Test
    void handlesLiteralDotsInFieldNamesAndCopiesWholeObjectsIndependently() {
        var literal = new DocumentCopyFieldMappingRule( List.of( "a.b" ), List.of( "literal.dot" ) );
        var source = document( "{\"a.b\":{\"x\":1}}" );
        var output = projection( List.of( literal ) ).transform( source, null );
        assertEquals( document( "{\"literal.dot\":{\"x\":1}}" ), output );
        output.get( PolyString.of( "literal.dot" ) ).asDocument().clear();
        assertEquals( document( "{\"a.b\":{\"x\":1}}" ), source );
        output.clear();
        assertEquals( document( "{\"a.b\":{\"x\":1}}" ), source );
    }


    @Test
    void copiesAndConvertsInBothModesWithExplicitDuplicationAndSubtrees() {
        var source = document( "{\"_id\":\"one\",\"name\":\"Ada\",\"amount\":\"42.50\",\"address\":{\"city\":\"Basel\",\"postcode\":4051},\"items\":[{\"x\":1}],\"other\":true}" );
        var configured = List.<MappingRule>of( field( DocumentCopyFieldMappingRule.DEFINITION, "name", "customer.name", null ), field( DocumentCopyFieldMappingRule.DEFINITION, "name", "displayName", null ),
                field( DocumentConvertFieldMappingRule.DEFINITION, "amount", "payment.total", PolyType.DECIMAL ), field( DocumentCopyFieldMappingRule.DEFINITION, "address", "customer.address", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "items", "customer.items", null ) );
        var expected = document( "{\"_id\":\"one\",\"customer\":{\"name\":\"Ada\",\"address\":{\"city\":\"Basel\",\"postcode\":4051},\"items\":[{\"x\":1}]},\"displayName\":\"Ada\",\"payment\":{\"total\":42.50}}" );
        var selected = document( expected.toJson() );
        selected.remove( PolyString.of( "_id" ) );
        assertEquals( selected, projection( configured ).transform( source, null ) );
        var entire = new ArrayList<>( configured );
        entire.add( new DocumentCopyEntireMappingRule() );
        var output = projection( entire ).transform( source, null );
        assertEquals( source.get( PolyString.of( "other" ) ), output.remove( PolyString.of( "other" ) ) );
        assertEquals( expected, output );
    }


    @Test
    void nestedConfigurationPreservesUnconfiguredSiblingsAndSamePathCopies() {
        var rules = List.<MappingRule>of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "address.city", "city", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "items", "items", null ) );
        assertEquals( document( "{\"address\":{\"postcode\":4051},\"city\":\"Basel\",\"items\":[1,2]}" ),
                projection( rules ).transform( document( "{\"address\":{\"city\":\"Basel\",\"postcode\":4051},\"items\":[1,2]}" ), null ) );
    }


    @Test
    void exclusionsOnlyAffectPassthroughAndOverlappingSourcesAreOrderIndependent() {
        var source = document( "{\"address\":{\"city\":\"Basel\",\"secret\":true},\"other\":1}" );
        var rules = new ArrayList<MappingRule>( List.of( new DocumentCopyEntireMappingRule(), field( DocumentExcludeFieldMappingRule.DEFINITION, "address", "", null ),
                field( DocumentExcludeFieldMappingRule.DEFINITION, "address.secret", "", null ), field( DocumentCopyFieldMappingRule.DEFINITION, "address", "profile", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "address.city", "city", null ) ) );
        var expected = document( "{\"profile\":{\"city\":\"Basel\",\"secret\":true},\"city\":\"Basel\",\"other\":1}" );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        Collections.reverse( rules );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        assertEquals( document( "{}" ), projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentExcludeFieldMappingRule.DEFINITION, "a.b", "", null ),
                field( DocumentExcludeFieldMappingRule.DEFINITION, "a", "", null ) ) ).transform( document( "{\"a\":1}" ), null ) );
    }


    @Test
    void explicitDestinationsCanReuseConfiguredSourcePathsWithoutChainingRules() {
        var rules = List.<MappingRule>of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "a", "b", null ), field( DocumentCopyFieldMappingRule.DEFINITION, "b", "a", null ) );
        assertEquals( document( "{\"a\":2,\"b\":1}" ), projection( rules ).transform( document( "{\"a\":1,\"b\":2}" ), null ) );
        assertEquals( document( "{\"a\":{\"nested\":1}}" ), projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "a", "a.nested", null ) ) )
                .transform( document( "{\"a\":1}" ), null ) );
    }


    private static DocProjectionTestSupport.Projection projection( List<MappingRule> rules ) {
        return DocProjectionTestSupport.compile( new SchemaMapping( 1, "Customers", MappingKind.PHYSICAL_TO_LOGICAL, null, 2,
                DataModel.DOCUMENT, DataModel.DOCUMENT, rules, 3L ) );
    }


    private static MappingRule field( RuleDefinition<?> definition, String source, String target, PolyType type ) {
        var sourcePath = List.of( source.split( "\\." ) );
        var targetPath = target.isEmpty() ? List.<String>of() : List.of( target.split( "\\." ) );
        if ( definition.equals( DocumentCopyFieldMappingRule.DEFINITION ) ) {
            return new DocumentCopyFieldMappingRule( sourcePath, targetPath );
        }
        if ( definition.equals( DocumentConvertFieldMappingRule.DEFINITION ) ) {
            return new DocumentConvertFieldMappingRule( sourcePath, targetPath, type,
                    type == PolyType.DECIMAL ? 10 : null, type == PolyType.DECIMAL ? 2 : null );
        }
        if ( definition.equals( DocumentUnwindFieldMappingRule.DEFINITION ) ) {
            return new DocumentUnwindFieldMappingRule( sourcePath, targetPath );
        }
        return new DocumentExcludeFieldMappingRule( sourcePath );
    }


    private static PolyDocument document( String json ) {
        return PolyDocument.fromJson( json ).asDocument();
    }

}

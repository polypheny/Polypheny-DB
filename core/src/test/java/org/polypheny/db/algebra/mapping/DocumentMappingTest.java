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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.exceptions.MappingExecutionException;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.catalog.entity.mapping.rules.RuleDefinition;
import org.polypheny.db.ddl.DocumentMappingUpdate;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyFloat;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.catalog.mapping.validation.DocumentMappingRulesValidator;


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
        assertEquals( document( "{\"_id\":\"a1\",\"name\":\"Ada\",\"amount\":\"42.50\",\"customer\":{\"name\":\"Ada\"},\"alias\":\"Ada\",\"payment\":{\"total\":42.50},\"extra\":[1,2]}" ), output );
        var reversed = new ArrayList<>( rules );
        Collections.reverse( reversed );
        assertEquals( output, projection( reversed ).transform( source, null ) );
        assertEquals( original, source.toJson() );
    }


    @Test
    void retainsSourceFieldsAndReplacesExistingTargetsWithoutChainingRules() {
        var source = document( """
                {"name":"Ada","alias":"Old","amount":"42","converted":0,"system":"ERP",
                 "profile":{"name":"Existing","keep":true},"numbers":[1,2],"target":[9],"nullable":7}
                """ );
        String original = source.toJson();
        var rules = new ArrayList<MappingRule>( List.of( new DocumentCopyEntireMappingRule(),
                field( DocumentCopyFieldMappingRule.DEFINITION, "name", "alias", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "alias", "originalAlias", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "name", "profile.name", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "numbers", "target", null ),
                field( DocumentConvertFieldMappingRule.DEFINITION, "amount", "converted", PolyType.INTEGER ),
                new DocumentConstantMappingRule( List.of( "system" ), PolyString.of( "CRM" ) ),
                new DocumentConstantMappingRule( List.of( "nullable" ), org.polypheny.db.type.entity.PolyNull.NULL ) ) );
        var expected = document( """
                {"name":"Ada","alias":"Ada","originalAlias":"Old","amount":"42","converted":42,"system":"CRM",
                 "profile":{"name":"Ada","keep":true},"numbers":[1,2],"target":[1,2],"nullable":null}
                """ );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        Collections.reverse( rules );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        assertEquals( original, source.toJson() );
    }


    @Test
    void replacesWholeValuesAndExistingArrayElementFieldsWithoutChangingInputs() {
        var source = document( """
                {"name":"Ada","profile":{"active":true},"documentTarget":7,"scalarTarget":{"old":true},
                 "addresses":[{"city":"Basel","name":"Old","keep":true},{"city":"Bern","name":null}],"numbers":["1","2"]}
                """ );
        String original = source.toJson();
        var rules = new ArrayList<MappingRule>( List.of( new DocumentCopyEntireMappingRule(),
                field( DocumentCopyFieldMappingRule.DEFINITION, "profile", "documentTarget", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "name", "scalarTarget", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "addresses.*.city", "addresses.*.name", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "addresses.*.name", "originalNames", null ),
                field( DocumentConvertFieldMappingRule.DEFINITION, "numbers.*", "numbers.*", PolyType.INTEGER ) ) );
        var expected = document( """
                {"name":"Ada","profile":{"active":true},"documentTarget":{"active":true},"scalarTarget":"Ada",
                 "addresses":[{"city":"Basel","name":"Basel","keep":true},{"city":"Bern","name":"Bern"}],"numbers":[1,2],"originalNames":["Old",null]}
                """ );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        Collections.reverse( rules );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        assertEquals( original, source.toJson() );
    }


    @Test
    void exclusionsWinOverWritesAndRemoveNestedArrayFieldsWithoutChangingInputs() {
        var source = document( """
                {"name":"Ada","profile":{"secret":"old","keep":true},
                 "people":[{"name":"Alice","addresses":[{"city":"Basel"}]},{"addresses":[]}]}
                """ );
        String original = source.toJson();
        var rules = new ArrayList<MappingRule>( List.of( new DocumentCopyEntireMappingRule(),
                field( DocumentCopyFieldMappingRule.DEFINITION, "name", "alias", null ),
                new DocumentConstantMappingRule( List.of( "profile", "secret" ), PolyString.of( "new" ) ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "people.*.addresses", "addresses", null ),
                new DocumentExcludeFieldMappingRule( List.of( "name" ) ),
                new DocumentExcludeFieldMappingRule( List.of( "profile", "secret" ) ),
                new DocumentExcludeFieldMappingRule( List.of( "people", "*", "addresses" ) ) ) );
        var expected = document( "{\"alias\":\"Ada\",\"profile\":{\"keep\":true},\"people\":[{\"name\":\"Alice\"},{}],\"addresses\":[[{\"city\":\"Basel\"}],[]]}" );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        Collections.reverse( rules );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        assertEquals( original, source.toJson() );
    }


    @Test
    void setsConstantsOnEmptyDocumentsAndPreservesScalarValues() {
        for ( String json : List.of( "\"CRM\"", "\"\"", "\"null\"", "\"{}\"", "\"[]\"", "42", "42.50", "0", "true", "false", "null" ) ) {
            var constant = new DocumentConstantMappingRule( List.of( "metadata", "system" ), PolyValue.fromJson( json ) );
            var projection = projection( List.of( constant ) );
            assertEquals( document( "{\"metadata\":{\"system\":" + json + "}}" ), projection.transform( document( "{}" ), null ) );
            assertEquals( document( "{\"metadata\":{\"system\":" + json + "}}" ), projection.transform( document( "{\"other\":1}" ), null ) );
        }
    }


    @Test
    void constantsReplaceCopiedTargetsWithoutChangingSourcesOrDependingOnRuleOrder() {
        var source = document( "{\"system\":\"ERP\",\"metadata\":{\"system\":null,\"other\":1},\"name\":\"Ada\"}" );
        String original = source.toJson();
        var constant = new DocumentConstantMappingRule( List.of( "system" ), PolyString.of( "CRM" ) );
        var nested = new DocumentConstantMappingRule( List.of( "metadata", "system" ), PolyString.of( "CRM" ) );
        var rules = new ArrayList<MappingRule>( List.of( new DocumentCopyEntireMappingRule(), constant, nested,
                new DocumentCopyFieldMappingRule( List.of( "system" ), List.of( "originalSystem" ), null ) ) );
        var expected = document( "{\"system\":\"CRM\",\"originalSystem\":\"ERP\",\"metadata\":{\"system\":\"CRM\",\"other\":1},\"name\":\"Ada\"}" );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        Collections.reverse( rules );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        assertEquals( original, source.toJson() );
        var identity = document( "{\"system\":\"CRM\"}" );
        assertEquals( identity, projection( List.of( new DocumentCopyEntireMappingRule(), constant ) ).transform( identity, null ) );
    }


    @Test
    void rejectsObjectAndArrayConstantsBeforeExecutingTheProjection() {
        for ( String json : List.of( "{}", "[]", "{\"items\":[1]}", "[1,null]" ) ) {
            var constant = new DocumentConstantMappingRule( List.of( "metadata" ), PolyValue.fromJson( json ) );
            var error = assertThrows( MappingValidationException.class, () -> projection( List.of( constant ) ) );
            assertTrue( error.fieldErrors.containsKey( "rules.0.value" ) );
        }
    }


    @Test
    void rejectsNonFiniteConstantNumbersBeforeExecutingTheProjection() {
        for ( var value : List.of( PolyDouble.of( Double.NaN ), PolyDouble.of( Double.POSITIVE_INFINITY ), PolyDouble.of( Double.NEGATIVE_INFINITY ),
                PolyFloat.of( Float.NaN ), PolyFloat.of( Float.POSITIVE_INFINITY ), PolyFloat.of( Float.NEGATIVE_INFINITY ) ) ) {
            var constant = new DocumentConstantMappingRule( List.of( "number" ), value );
            var error = assertThrows( MappingValidationException.class, () -> projection( List.of( constant ) ) );
            assertTrue( error.fieldErrors.containsKey( "rules.0.value" ) );
        }
    }


    @Test
    void defaultsOnlyMissingSourcesAndPreservesExistingValuesInBothModes() {
        for ( boolean entire : List.of( false, true ) ) {
            var rules = new ArrayList<MappingRule>();
            if ( entire ) {
                rules.add( new DocumentCopyEntireMappingRule() );
            }
            rules.add( new DocumentCopyFieldMappingRule( List.of( "status" ), List.of( "result" ), PolyString.of( "unknown" ) ) );
            var projection = projection( rules );
            assertEquals( document( "{\"result\":\"unknown\"}" ), projection.transform( document( "{}" ), null ) );
            for ( String value : List.of( "null", "\"ready\"", "\"\"", "0", "42.5", "false", "true", "[]", "{}", "[1,null]" ) ) {
                var source = document( "{\"status\":" + value + ",\"other\":true}" );
                String original = source.toJson();
                assertEquals( document( "{\"result\":" + value + (entire ? ",\"status\":" + value + ",\"other\":true}" : "}") ), projection.transform( source, null ) );
                assertEquals( original, source.toJson() );
            }
        }
    }


    @Test
    void defaultsNestedAndSamePathsWithAllScalarDefaultTypes() {
        for ( String value : List.of( "\"unknown\"", "\"\"", "null", "0", "42.5", "false", "true" ) ) {
            for ( boolean entire : List.of( false, true ) ) {
                var rule = new DocumentCopyFieldMappingRule( List.of( "profile", "name" ), List.of( "profile", "name" ), PolyValue.fromJson( value ) );
                var rules = entire ? List.<MappingRule>of( new DocumentCopyEntireMappingRule(), rule ) : List.<MappingRule>of( rule );
                var projection = projection( rules );
                assertEquals( document( "{\"profile\":{\"name\":" + value + "}}" ), projection.transform( document( "{}" ), null ) );
                assertEquals( document( "{\"profile\":{\"name\":null}}" ), projection.transform( document( "{\"profile\":{\"name\":null}}" ), null ) );
            }
        }
        var nested = new DocumentCopyFieldMappingRule( List.of( "profile", "name" ), List.of( "name" ), PolyString.of( "unknown" ) );
        assertEquals( document( "{\"name\":\"unknown\"}" ), projection( List.of( nested ) ).transform( document( "{\"profile\":null}" ), null ) );
    }


    @Test
    void skipsDefaultsForArrayBlockedSourcesInBothModes() {
        for ( boolean entire : List.of( false, true ) ) {
            for ( var path : List.of( List.of( "values", "name" ), List.of( "wrapper", "values", "name" ) ) ) {
                for ( var target : List.of( path, List.of( "result" ) ) ) {
                    var rule = new DocumentCopyFieldMappingRule( path, target, PolyString.of( "unknown" ) );
                    var rules = entire ? List.<MappingRule>of( new DocumentCopyEntireMappingRule(), rule ) : List.<MappingRule>of( rule );
                    var projection = projection( rules );
                    for ( String array : List.of( "[]", "[1]", "[null]", "[\"red\",10,null]", "[{\"name\":\"Alice\"}]", "[{}, {\"name\":null}]", "[[]]" ) ) {
                        String values = "{\"values\":" + array + "}";
                        var source = document( path.size() == 2 ? values : "{\"wrapper\":" + values + "}" );
                        String original = source.toJson();
                        assertEquals( entire ? document( original ) : document( "{}" ), projection.transform( source, null ) );
                        assertEquals( original, source.toJson() );
                    }
                }
            }
        }
    }


    @Test
    void validatesDefaultValuesPathsAndTargetConflicts() {
        for ( var value : List.of( PolyValue.fromJson( "{}" ), PolyValue.fromJson( "[]" ), PolyDouble.of( Double.NaN ), PolyDouble.of( Double.POSITIVE_INFINITY ) ) ) {
            var error = assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate(
                    List.of( new DocumentCopyFieldMappingRule( List.of( "source" ), List.of( "target" ), value ) ) ) );
            assertTrue( error.fieldErrors.containsKey( "rules.0.defaultValue" ) );
        }
        var rule = new DocumentCopyFieldMappingRule( List.of( "source" ), List.of( "target" ), PolyString.of( "unknown" ) );
        assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( List.of( rule, rule ) ) );
        var missingPaths = assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate(
                List.of( new DocumentCopyFieldMappingRule( List.of(), List.of(), PolyValue.fromJson( "null" ) ) ) ) );
        assertTrue( missingPaths.fieldErrors.containsKey( "rules.0.sourcePath" ) );
        assertTrue( missingPaths.fieldErrors.containsKey( "rules.0.targetPath" ) );
    }


    @Test
    void convertsWithDefaultsOnlyOnFailureInBothModes() {
        for ( boolean entire : List.of( false, true ) ) {
            var rule = new DocumentConvertFieldMappingRule( List.of( "count" ), List.of( "result" ), PolyType.INTEGER, null, null, PolyString.of( "unknown" ), false );
            var rules = entire ? List.<MappingRule>of( new DocumentCopyEntireMappingRule(), rule ) : List.<MappingRule>of( rule );
            var projection = projection( rules );
            assertEquals( document( "{}" ), projection.transform( document( "{}" ), null ) );
            assertEquals( document( entire ? "{\"count\":null,\"result\":null}" : "{\"result\":null}" ), projection.transform( document( "{\"count\":null}" ), null ) );
            assertEquals( document( entire ? "{\"count\":\"12\",\"result\":12}" : "{\"result\":12}" ), projection.transform( document( "{\"count\":\"12\"}" ), null ) );
            for ( String value : List.of( "\"bad\"", "\"\"", "2147483648", "{}", "[]" ) ) {
                var source = document( "{\"count\":" + value + "}" );
                String original = source.toJson();
                assertEquals( document( "{\"result\":\"unknown\"" + (entire ? ",\"count\":" + value : "") + "}" ), projection.transform( source, null ) );
                assertEquals( original, source.toJson() );
            }
            var blocked = new DocumentConvertFieldMappingRule( List.of( "values", "count" ), List.of( "result" ), PolyType.INTEGER, null, null, PolyValue.fromJson( "0" ), false );
            var blockedRules = entire ? List.<MappingRule>of( new DocumentCopyEntireMappingRule(), blocked ) : List.<MappingRule>of( blocked );
            assertEquals( document( entire ? "{\"values\":[{}]}" : "{}" ), projection( blockedRules ).transform( document( "{\"values\":[{}]}" ), null ) );
        }
        for ( String value : List.of( "null", "0", "false", "\"\"" ) ) {
            var rule = new DocumentConvertFieldMappingRule( List.of( "source" ), List.of( "target" ), PolyType.VARCHAR, 10, null, PolyValue.fromJson( value ), false );
            assertEquals( document( "{\"target\":" + value + "}" ), projection( List.of( rule ) ).transform( document( "{\"source\":[]}" ), null ) );
        }
    }


    @Test
    void preservesConversionDefaultsWithoutApplyingTargetTypesAndParameters() {
        for ( var rule : List.of(
                new DocumentConvertFieldMappingRule( List.of( "a" ), List.of( "b" ), PolyType.INTEGER, null, null, PolyString.of( "bad" ), false ),
                new DocumentConvertFieldMappingRule( List.of( "a" ), List.of( "b" ), PolyType.INTEGER, null, null, PolyValue.fromJson( "2147483648" ), false ),
                new DocumentConvertFieldMappingRule( List.of( "a" ), List.of( "b" ), PolyType.VARCHAR, 2, null, PolyString.of( "long" ), false ),
                new DocumentConvertFieldMappingRule( List.of( "a" ), List.of( "b" ), PolyType.DECIMAL, 2, 1, PolyValue.fromJson( "99.999" ), false ),
                new DocumentConvertFieldMappingRule( List.of( "a" ), List.of( "b" ), PolyType.DATE, null, null, PolyString.of( "bad" ), false ) ) ) {
            for ( boolean entire : List.of( false, true ) ) {
                var rules = entire ? List.<MappingRule>of( new DocumentCopyEntireMappingRule(), rule ) : List.<MappingRule>of( rule );
                var actual = projection( rules ).transform( document( "{\"a\":[]}" ), null ).get( PolyString.of( "b" ) );
                assertEquals( rule.defaultValue(), actual );
                assertEquals( rule.defaultValue().type, actual.type );
            }
        }
    }


    @Test
    void returnsConversionErrorsOnlyWhenConfiguredAndPreservesMissingAndNullValues() {
        var strictRule = new DocumentConvertFieldMappingRule( List.of( "amount" ), List.of( "result", "amount" ), PolyType.INTEGER, null, null, null, false );
        var errorRule = new DocumentConvertFieldMappingRule( strictRule.sourcePath(), strictRule.targetPath(), strictRule.targetType(), null, null, null, true );
        var invalid = document( "{\"amount\":\"bad\",\"other\":true}" );
        var failure = assertThrows( MappingExecutionException.class, () -> projection( List.of( strictRule ) ).transform( invalid, null ) );
        for ( boolean entire : List.of( false, true ) ) {
            var rules = entire ? List.<MappingRule>of( new DocumentCopyEntireMappingRule(), errorRule ) : List.<MappingRule>of( errorRule );
            var convert = projection( rules );
            var output = convert.transform( invalid, null );
            assertEquals( failure.getMessage(), output.get( PolyString.of( "result" ) ).asDocument().get( PolyString.of( "amount" ) )
                    .asDocument().get( PolyString.of( "$conversionError" ) ).asString().value );
            assertEquals( entire, output.containsKey( PolyString.of( "other" ) ) );
            assertEquals( document( entire ? "{\"amount\":\"12\",\"result\":{\"amount\":12}}" : "{\"result\":{\"amount\":12}}" ), convert.transform( document( "{\"amount\":\"12\"}" ), null ) );
            assertEquals( document( entire ? "{\"amount\":null,\"result\":{\"amount\":null}}" : "{\"result\":{\"amount\":null}}" ), convert.transform( document( "{\"amount\":null}" ), null ) );
            assertEquals( document( "{}" ), convert.transform( document( "{}" ), null ) );
            assertEquals( document( "{\"amount\":\"bad\",\"other\":true}" ), invalid );
        }
    }


    @Test
    void validatesAndRoundTripsErrorDefaultsWithoutAcceptingThemForOtherRules() {
        var rule = new DocumentConvertFieldMappingRule( List.of( "amount" ), List.of( "amount" ), PolyType.INTEGER, null, null, null, true );
        var field = DocumentMappingUpdate.Field.from( rule );
        assertTrue( field.errorAsDefault() );
        assertNull( field.defaultValue() );
        assertEquals( rule, field.toMappingRule( 0 ) );
        DocumentMappingRulesValidator.validate( List.of( rule ) );
        var conflicting = new DocumentConvertFieldMappingRule( rule.sourcePath(), rule.targetPath(), rule.targetType(), null, null, PolyString.of( "fallback" ), true );
        assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( List.of( conflicting ) ) );
        assertThrows( MappingValidationException.class, () -> DocumentMappingUpdate.Field.from( conflicting ).toMappingRule( 0 ) );
        for ( String type : List.of( "DOCUMENT_COPY_FIELD", "DOCUMENT_CONSTANT", "DOCUMENT_UNWIND_FIELD", "DOCUMENT_EXCLUDE_FIELD" ) ) {
            var other = new DocumentMappingUpdate.Field( type, List.of( "amount" ), List.of( "amount" ), null, null, null, null, null, true );
            assertThrows( MappingValidationException.class, () -> other.toMappingRule( 0 ) );
        }
    }


    @Test
    void rejectsNonScalarAndNonFiniteConversionDefaults() {
        for ( var value : List.of( PolyValue.fromJson( "{}" ), PolyValue.fromJson( "[]" ), PolyDouble.of( Double.NaN ),
                PolyDouble.of( Double.POSITIVE_INFINITY ), PolyDouble.of( Double.NEGATIVE_INFINITY ), PolyFloat.of( Float.NaN ) ) ) {
            var rule = new DocumentConvertFieldMappingRule( List.of( "a" ), List.of( "b" ), PolyType.INTEGER, null, null, value, false );
            var error = assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( List.of( rule ) ) );
            assertTrue( error.fieldErrors.containsKey( "rules.0.defaultValue" ) );
        }
    }


    @Test
    void validatesConstantValuesTargetsAndConflictsWithOtherRules() {
        var constant = new DocumentConstantMappingRule( List.of( "metadata" ), PolyString.of( "CRM" ) );
        DocumentMappingRulesValidator.validate( List.of( constant ) );
        assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate(
                List.of( new DocumentConstantMappingRule( List.of( "system" ), null ) ) ) );
        assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate(
                List.of( new DocumentConstantMappingRule( List.of(), PolyString.of( "CRM" ) ) ) ) );
        assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( List.of( constant,
                new DocumentCopyFieldMappingRule( List.of( "name" ), List.of( "metadata", "name" ), null ) ) ) );
        assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( List.of( constant, constant ) ) );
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
        assertEquals( document( "{\"_id\":\"42\",\"identifier\":\"42\",\"customerId\":7,\"name\":\"Ada\"}" ),
                projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "_id", "identifier", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"_id\":42,\"customerId\":7,\"name\":\"Ada\"}" ),
                projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentConvertFieldMappingRule.DEFINITION, "_id", "_id", PolyType.INTEGER ) ) ).transform( source, null ) );
        assertEquals( document( "{\"customerId\":7,\"name\":\"Ada\"}" ),
                projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentExcludeFieldMappingRule.DEFINITION, "_id", "", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"customerId\":7,\"name\":\"Ada\"}" ), projection( List.of( new DocumentCopyEntireMappingRule(),
                field( DocumentExcludeFieldMappingRule.DEFINITION, "_id", "", null ), field( DocumentCopyFieldMappingRule.DEFINITION, "customerId", "_id", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"_id\":{\"key\":\"a1\",\"other\":true},\"identifier\":\"a1\",\"name\":\"Ada\"}" ),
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
    void replacesExistingTargetsAndReportsInvalidParentsAndConversionsWithContext() {
        var copy = projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "name", "buyer.name", null ) ) );
        assertEquals( document( "{\"name\":\"Ada\",\"buyer\":{\"name\":\"Ada\"}}" ),
                copy.transform( document( "{\"name\":\"Ada\",\"buyer\":{\"name\":\"Existing\"}}" ), null ) );
        var conflict = assertThrows( MappingExecutionException.class,
                () -> copy.transform( document( "{\"name\":\"Ada\",\"buyer\":42}" ), null ) );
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
                List.of( field( DocumentCopyFieldMappingRule.DEFINITION, "a", "buyer.name", null ), field( DocumentCopyFieldMappingRule.DEFINITION, "b", "buyer.name", null ) ),
                List.of( field( DocumentExcludeFieldMappingRule.DEFINITION, "a", "", null ) ),
                List.of( field( DocumentConvertFieldMappingRule.DEFINITION, "a", "b", null ) ),
                List.of( field( DocumentConvertFieldMappingRule.DEFINITION, "a", "b", PolyType.ARRAY ) ) ) ) {
            assertFalse( assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( rules ) ).fieldErrors.isEmpty() );
        }
    }


    @Test
    void requiresDestinationsForTargetSupportingRulesEvenWhenTheirTargetPathIsEmpty() {
        for ( var field : List.<DocumentFieldMappingRule>of(
                new DocumentCopyFieldMappingRule( List.of( "source" ), List.of(), null ),
                new DocumentConvertFieldMappingRule( List.of( "source" ), List.of(), PolyType.INTEGER, null, null, null, false ) ) ) {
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
    void rejectsLiteralDotsInsideMappingPathSegments() {
        assertThrows( MappingValidationException.class, () -> projection( List.of(
                new DocumentCopyFieldMappingRule( List.of( "a.b" ), List.of( "target" ), null ) ) ) );
        assertThrows( MappingValidationException.class, () -> projection( List.of(
                new DocumentCopyFieldMappingRule( List.of( "source" ), List.of( "literal.dot" ), null ) ) ) );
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
        assertEquals( document( """
                {"_id":"one","name":"Ada","amount":"42.50","address":{"city":"Basel","postcode":4051},"items":[{"x":1}],"other":true,
                 "customer":{"name":"Ada","address":{"city":"Basel","postcode":4051},"items":[{"x":1}]},"displayName":"Ada","payment":{"total":42.50}}
                """ ), output );
    }


    @Test
    void nestedConfigurationPreservesUnconfiguredSiblingsAndSamePathCopies() {
        var rules = List.<MappingRule>of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "address.city", "city", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "items", "items", null ) );
        assertEquals( document( "{\"address\":{\"city\":\"Basel\",\"postcode\":4051},\"city\":\"Basel\",\"items\":[1,2]}" ),
                projection( rules ).transform( document( "{\"address\":{\"city\":\"Basel\",\"postcode\":4051},\"items\":[1,2]}" ), null ) );
    }


    @Test
    void exclusionsLeaveOriginalRuleInputsAvailableAndOverlappingSourcesAreOrderIndependent() {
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
        assertThrows( MappingExecutionException.class, () -> projection( List.of( new DocumentCopyEntireMappingRule(), field( DocumentCopyFieldMappingRule.DEFINITION, "a", "a.nested", null ) ) )
                .transform( document( "{\"a\":1}" ), null ) );
    }


    @Test
    void extractsArrayFieldsInBothModesWithoutMutatingTheSource() {
        var source = document( "{\"addresses\":[{\"city\":\"Zurich\",\"street\":\"Main\",\"number\":10},{\"city\":\"Bern\",\"street\":\"Park\",\"number\":5}]}" );
        String original = source.toJson();
        var cities = field( DocumentCopyFieldMappingRule.DEFINITION, "addresses.*.city", "cities", null );
        assertEquals( document( "{\"cities\":[\"Zurich\",\"Bern\"]}" ), projection( List.of( cities ) ).transform( source, null ) );
        assertEquals( document( "{\"addresses\":[{\"city\":\"Zurich\",\"street\":\"Main\",\"number\":10},{\"city\":\"Bern\",\"street\":\"Park\",\"number\":5}],\"cities\":[\"Zurich\",\"Bern\"]}" ),
                projection( List.of( new DocumentCopyEntireMappingRule(), cities ) ).transform( source, null ) );
        assertEquals( original, source.toJson() );
    }


    @Test
    void restoresArrayFieldsAndExcludesArraysIndependentlyOfRuleOrder() {
        var source = document( "{\"addresses\":[{\"city\":\"Zurich\",\"street\":\"Main\"},{\"city\":\"Bern\",\"street\":\"Park\"}],\"other\":true}" );
        var cities = field( DocumentCopyFieldMappingRule.DEFINITION, "addresses.*.city", "cities", null );
        var restore = field( DocumentCopyFieldMappingRule.DEFINITION, "addresses.*.city", "addresses.*.city", null );
        var exclude = field( DocumentExcludeFieldMappingRule.DEFINITION, "addresses", "", null );
        for ( var rules : List.of( List.of( cities, restore ), List.of( restore, cities ) ) ) {
            var configured = new ArrayList<MappingRule>( rules );
            configured.add( new DocumentCopyEntireMappingRule() );
            assertEquals( document( "{\"addresses\":[{\"city\":\"Zurich\",\"street\":\"Main\"},{\"city\":\"Bern\",\"street\":\"Park\"}],\"other\":true,\"cities\":[\"Zurich\",\"Bern\"]}" ),
                    projection( configured ).transform( source, null ) );
        }
        for ( var rules : List.of( List.of( cities, exclude ), List.of( exclude, cities ) ) ) {
            var configured = new ArrayList<MappingRule>( rules );
            configured.add( new DocumentCopyEntireMappingRule() );
            assertEquals( document( "{\"other\":true,\"cities\":[\"Zurich\",\"Bern\"]}" ), projection( configured ).transform( source, null ) );
        }
    }


    @Test
    void mergesProjectedFieldsIntoCorrespondingTargetElements() {
        var rules = List.<MappingRule>of( field( DocumentCopyFieldMappingRule.DEFINITION, "addresses.*.city", "locations.*.name", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "addresses.*.number", "locations.*.number", null ) );
        var source = document( "{\"addresses\":[{\"city\":\"Zurich\",\"number\":10},{\"city\":\"Bern\",\"number\":5}]}" );
        var expected = document( "{\"locations\":[{\"name\":\"Zurich\",\"number\":10},{\"name\":\"Bern\",\"number\":5}]}" );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        var reversed = new ArrayList<>( rules );
        Collections.reverse( reversed );
        assertEquals( expected, projection( reversed ).transform( source, null ) );
        var missing = document( "{\"addresses\":[{\"number\":10},{\"city\":null,\"number\":5}]}" );
        assertEquals( projection( rules ).transform( missing, null ), projection( reversed ).transform( missing, null ) );
        assertEquals( document( "{\"locations\":[{\"number\":10},{\"name\":null,\"number\":5}]}" ), projection( rules ).transform( missing, null ) );
        var restore = field( DocumentCopyFieldMappingRule.DEFINITION, "addresses.*.city", "addresses.*.city", null );
        var heterogeneous = document( "{\"addresses\":[{},null,{\"city\":null},{\"city\":\"Bern\"}]}" );
        assertEquals( heterogeneous, projection( List.of( new DocumentCopyEntireMappingRule(), restore ) ).transform( heterogeneous, null ) );
    }


    @Test
    void preservesNestedArrayShapeEmptyArraysNullsMissingValuesAndDuplicates() {
        var copy = field( DocumentCopyFieldMappingRule.DEFINITION, "groups.*.addresses.*.city", "cities", null );
        var source = document( "{\"groups\":[{\"addresses\":[{\"city\":\"Bern\"},{},{\"city\":null},{\"city\":\"Bern\"}]},{\"addresses\":[]},{\"addresses\":null}]}" );
        assertEquals( document( "{\"cities\":[[\"Bern\",null,null,\"Bern\"],[],null]}" ), projection( List.of( copy ) ).transform( source, null ) );
        assertEquals( document( "{}" ), projection( List.of( copy ) ).transform( document( "{}" ), null ) );
        assertEquals( document( "{\"cities\":[]}" ), projection( List.of( copy ) ).transform( document( "{\"groups\":[]}" ), null ) );
        var defaults = new DocumentCopyFieldMappingRule( List.of( "addresses", "*", "city" ), List.of( "cities" ), PolyString.of( "unknown" ) );
        assertEquals( document( "{\"cities\":[\"unknown\",null,\"Bern\"]}" ), projection( List.of( defaults ) )
                .transform( document( "{\"addresses\":[{},{\"city\":null},{\"city\":\"Bern\"}]}" ), null ) );
    }


    @Test
    void appliesArrayCopyDefaultsOnlyToMissingFieldsWithinExistingElements() {
        for ( boolean entire : List.of( false, true ) ) {
            var copy = new DocumentCopyFieldMappingRule( List.of( "people", "*", "email" ), List.of( "emails" ), PolyString.of( "not provided" ) );
            var rules = entire ? List.<MappingRule>of( new DocumentCopyEntireMappingRule(), copy, new DocumentExcludeFieldMappingRule( List.of( "people" ) ) )
                    : List.<MappingRule>of( copy );
            var projection = projection( rules );
            assertEquals( document( "{}" ), projection.transform( document( "{}" ), null ) );
            assertEquals( document( "{\"emails\":[]}" ), projection.transform( document( "{\"people\":[]}" ), null ) );
            assertEquals( document( "{\"emails\":[\"not provided\"]}" ), projection.transform( document( "{\"people\":[{}]}" ), null ) );
            assertEquals( document( "{\"emails\":[\"not provided\",null,\"bob@example.com\"]}" ),
                    projection.transform( document( "{\"people\":[{},{\"email\":null},{\"email\":\"bob@example.com\"}]}" ), null ) );
            assertEquals( document( "{\"emails\":null}" ), projection.transform( document( "{\"people\":null}" ), null ) );
            for ( String invalidArray : List.of( "{}", "\"not an array\"", "7", "false" ) ) {
                assertEquals( document( "{}" ), projection.transform( document( "{\"people\":" + invalidArray + "}" ), null ) );
            }
        }
    }


    @Test
    void doesNotDefaultMissingArrayParentsOrNestedArrays() {
        var copy = new DocumentCopyFieldMappingRule( List.of( "wrapper", "groups", "*", "people", "*", "email" ), List.of( "emails" ), PolyString.of( "not provided" ) );
        var projection = projection( List.of( copy ) );
        for ( String source : List.of( "{}", "{\"wrapper\":null}", "{\"wrapper\":{}}", "{\"wrapper\":{\"groups\":{}}}" ) ) {
            assertEquals( document( "{}" ), projection.transform( document( source ), null ) );
        }
        assertEquals( document( "{\"emails\":[]}" ), projection.transform( document( "{\"wrapper\":{\"groups\":[]}}" ), null ) );
        assertEquals( document( "{\"emails\":[null,[],null,[\"not provided\",\"bob@example.com\"]]}" ), projection.transform(
                document( "{\"wrapper\":{\"groups\":[{},{\"people\":[]},{\"people\":null},{\"people\":[{},{\"email\":\"bob@example.com\"}]}]}}" ), null ) );
    }


    @Test
    void convertsTraversedValuesWithPerElementDefaultsAndIndexedErrors() {
        var conversion = new DocumentConvertFieldMappingRule( List.of( "addresses", "*", "number" ), List.of( "numbers" ), PolyType.INTEGER, null, null, null, false );
        var source = document( "{\"addresses\":[{\"number\":\"10\"},{\"number\":null},{\"number\":\"bad\"}]}" );
        var failure = assertThrows( MappingExecutionException.class, () -> projection( List.of( conversion ) ).transform( source, null ) );
        assertTrue( failure.getMessage().contains( "addresses[2].number" ) );
        var fallback = new DocumentConvertFieldMappingRule( conversion.sourcePath(), conversion.targetPath(), PolyType.INTEGER, null, null,
                org.polypheny.db.type.entity.numerical.PolyInteger.of( -1 ), false );
        assertEquals( document( "{\"numbers\":[10,null,-1]}" ), projection( List.of( fallback ) ).transform( source, null ) );
        var errorDefault = new DocumentConvertFieldMappingRule( conversion.sourcePath(), conversion.targetPath(), PolyType.INTEGER, null, null, null, true );
        var errors = projection( List.of( errorDefault ) ).transform( source, null ).get( PolyString.of( "numbers" ) ).asList();
        assertTrue( errors.get( 2 ).asDocument().get( PolyString.of( "$conversionError" ) ).asString().value.contains( "addresses[2].number" ) );
        var samePath = field( DocumentConvertFieldMappingRule.DEFINITION, "addresses.*.number", "addresses.*.number", PolyType.INTEGER );
        assertEquals( document( "{\"addresses\":[{\"city\":\"Bern\",\"number\":5}]}" ), projection( List.of( new DocumentCopyEntireMappingRule(), samePath ) )
                .transform( document( "{\"addresses\":[{\"city\":\"Bern\",\"number\":\"5\"}]}" ), null ) );
        var nested = field( DocumentConvertFieldMappingRule.DEFINITION, "groups.*.values.*", "numbers", PolyType.INTEGER );
        assertEquals( document( "{\"numbers\":[[1,2],[],null]}" ), projection( List.of( nested ) )
                .transform( document( "{\"groups\":[{\"values\":[\"1\",\"2\"]},{\"values\":[]},{\"values\":null}]}" ), null ) );
    }


    @Test
    void excludesFieldsInsideArraysAndRetainsConvertedSourceArrays() {
        var exclude = field( DocumentExcludeFieldMappingRule.DEFINITION, "addresses.*.city", "", null );
        assertEquals( document( "{\"addresses\":[{},null,{\"street\":\"Main\"}]}" ), projection( List.of( new DocumentCopyEntireMappingRule(), exclude ) )
                .transform( document( "{\"addresses\":[{\"city\":\"Bern\"},null,{\"street\":\"Main\"}]}" ), null ) );
        var conversion = field( DocumentConvertFieldMappingRule.DEFINITION, "values.*", "numbers", PolyType.INTEGER );
        assertEquals( document( "{\"values\":[\"1\",\"2\"],\"numbers\":[1,2]}" ), projection( List.of( new DocumentCopyEntireMappingRule(), conversion ) )
                .transform( document( "{\"values\":[\"1\",\"2\"]}" ), null ) );
    }


    @Test
    void validatesArrayTraversalShapesAndRejectsMismatchedTargetLengths() {
        assertThrows( MappingValidationException.class, () -> projection( List.of(
                field( DocumentCopyFieldMappingRule.DEFINITION, "city", "cities.*.name", null ) ) ) );
        assertEquals( document( "{\"city\":[\"Basel\",\"Bern\"]}" ), projection( List.of(
                field( DocumentUnwindFieldMappingRule.DEFINITION, "addresses.*.city", "city", null ) ) )
                .transform( document( "{\"addresses\":[{\"city\":\"Basel\"},{\"city\":\"Bern\"}]}" ), null ) );
        DocumentMappingRulesValidator.validate( List.of(
                field( DocumentUnwindFieldMappingRule.DEFINITION, "addresses.*.city", "addresses.*.city", null ) ) );
        assertThrows( MappingValidationException.class, () -> projection( List.of(
                field( DocumentCopyFieldMappingRule.DEFINITION, "addresses.*.city", "locations.*.city", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "other", "locations.name", null ) ) ) );
        var rules = List.<MappingRule>of( field( DocumentCopyFieldMappingRule.DEFINITION, "cities.*", "locations.*.city", null ),
                field( DocumentCopyFieldMappingRule.DEFINITION, "numbers.*", "locations.*.number", null ) );
        assertThrows( MappingExecutionException.class, () -> projection( rules ).transform( document( "{\"cities\":[\"Bern\"],\"numbers\":[1,2]}" ), null ) );
    }


    private static DocProjectionTestSupport.Projection projection( List<MappingRule> rules ) {
        return DocProjectionTestSupport.compile( new SchemaMapping( 1, "Customers", MappingKind.PHYSICAL_TO_LOGICAL, null, 2,
                DataModel.DOCUMENT, DataModel.DOCUMENT, rules, 3L, Map.of(), true ) );
    }


    private static MappingRule field( RuleDefinition<?> definition, String source, String target, PolyType type ) {
        var sourcePath = List.of( source.split( "\\." ) );
        var targetPath = target.isEmpty() ? List.<String>of() : List.of( target.split( "\\." ) );
        if ( definition.equals( DocumentCopyFieldMappingRule.DEFINITION ) ) {
            return new DocumentCopyFieldMappingRule( sourcePath, targetPath, null );
        }
        if ( definition.equals( DocumentConvertFieldMappingRule.DEFINITION ) ) {
            return new DocumentConvertFieldMappingRule( sourcePath, targetPath, type,
                    type == PolyType.DECIMAL ? 10 : null, type == PolyType.DECIMAL ? 2 : null, null, false );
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

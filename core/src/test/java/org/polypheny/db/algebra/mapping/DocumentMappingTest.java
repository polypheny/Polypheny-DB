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
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.exceptions.MappingExecutionException;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.ddl.DocumentMappingUpdate.Action;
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
        List<MappingRule> rules = List.of( new DocumentCopyEntireMappingRule(), field( Action.COPY, "name", "customer.name", null ),
                field( Action.COPY, "name", "alias", null ), field( Action.CONVERT, "amount", "payment.total", PolyType.DECIMAL ),
                field( Action.EXCLUDE, "internal", "", null ) );
        var output = projection( rules ).transform( source, null );
        assertEquals( document( "{\"_id\":\"a1\",\"customer\":{\"name\":\"Ada\"},\"alias\":\"Ada\",\"payment\":{\"total\":42.50},\"extra\":[1,2]}" ), output );
        var reversed = new ArrayList<>( rules );
        Collections.reverse( reversed );
        assertEquals( output, projection( reversed ).transform( source, null ) );
        assertEquals( original, source.toJson() );
    }


    @Test
    void selectedFieldsOmitUnselectedIdentityAndMissingFields() {
        var rules = List.<MappingRule>of( field( Action.COPY, "customer.name", "buyer.name", null ),
                field( Action.COPY, "optional", "optional", null ), field( Action.COPY, "missing", "missing", null ) );
        var output = projection( rules ).transform( document( "{\"_id\":\"a1\",\"customer\":{\"name\":\"Ada\",\"secret\":true},\"optional\":null,\"newField\":42}" ), null );
        assertEquals( document( "{\"buyer\":{\"name\":\"Ada\"},\"optional\":null}" ), output );
        assertEquals( document( "{}" ), projection( List.of() ).transform( document( "{\"_id\":\"a1\",\"other\":1}" ), null ) );
    }


    @Test
    void selectedFieldsIncludeIdentityOnlyThroughExplicitRules() {
        var source = document( "{\"_id\":\"a1\",\"customerId\":42,\"name\":\"Ada\"}" );
        assertEquals( document( "{\"_id\":\"a1\"}" ), projection( List.of( field( Action.COPY, "_id", "_id", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"identifier\":\"a1\"}" ), projection( List.of( field( Action.COPY, "_id", "identifier", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"_id\":42}" ), projection( List.of( field( Action.COPY, "customerId", "_id", null ) ) ).transform( source, null ) );
    }


    @Test
    void entireDocumentAcceptsExplicitIdentityCopiesWithoutChangingTheDocument() {
        var rules = List.<MappingRule>of( new DocumentCopyEntireMappingRule(), field( Action.COPY, "_id", "_id", null ) );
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
                projection( List.of( new DocumentCopyEntireMappingRule(), field( Action.COPY, "_id", "identifier", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"_id\":42,\"customerId\":7,\"name\":\"Ada\"}" ),
                projection( List.of( new DocumentCopyEntireMappingRule(), field( Action.CONVERT, "_id", "_id", PolyType.INTEGER ) ) ).transform( source, null ) );
        assertEquals( document( "{\"customerId\":7,\"name\":\"Ada\"}" ),
                projection( List.of( new DocumentCopyEntireMappingRule(), field( Action.EXCLUDE, "_id", "", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"_id\":7,\"name\":\"Ada\"}" ), projection( List.of( new DocumentCopyEntireMappingRule(),
                field( Action.EXCLUDE, "_id", "", null ), field( Action.COPY, "customerId", "_id", null ) ) ).transform( source, null ) );
        assertEquals( document( "{\"_id\":{\"other\":true},\"identifier\":\"a1\",\"name\":\"Ada\"}" ),
                projection( List.of( new DocumentCopyEntireMappingRule(), field( Action.COPY, "_id.key", "identifier", null ) ) )
                        .transform( document( "{\"_id\":{\"key\":\"a1\",\"other\":true},\"name\":\"Ada\"}" ), null ) );
        assertEquals( document( "{\"_id\":\"42\",\"customerId\":7,\"name\":\"Ada\"}" ), source );
    }


    @Test
    void identityRulesStillRejectOverlappingTargets() {
        var identityCopy = field( Action.COPY, "_id", "_id", null );
        var error = assertThrows( MappingValidationException.class,
                () -> DocumentMappingRulesValidator.validate( List.of( new DocumentCopyEntireMappingRule(), identityCopy, identityCopy ) ) );
        assertTrue( error.fieldErrors.containsKey( "rules.2.targetPath" ) );
    }


    @Test
    void preservesNullsAndSkipsAbsentSourcesWithoutCreatingParentObjects() {
        var projection = projection( List.of( new DocumentCopyEntireMappingRule(), field( Action.COPY, "missing", "new.parent", null ),
                field( Action.CONVERT, "optional", "optional", PolyType.INTEGER ) ) );
        assertEquals( document( "{\"optional\":null}" ), projection.transform( document( "{\"optional\":null}" ), null ) );
        var values = projection( List.of( field( Action.COPY, "empty", "empty", null ), field( Action.COPY, "object", "object", null ) ) );
        assertEquals( document( "{\"empty\":[],\"object\":{}}" ), values.transform( document( "{\"empty\":[],\"object\":{}}" ), null ) );
    }


    @Test
    void reportsDestinationConflictsInvalidConversionsAndArrayTraversalWithContext() {
        var copy = projection( List.of( new DocumentCopyEntireMappingRule(), field( Action.COPY, "name", "buyer.name", null ) ) );
        var conflict = assertThrows( MappingExecutionException.class,
                () -> copy.transform( document( "{\"name\":\"Ada\",\"buyer\":{\"name\":\"Existing\"}}" ), null ) );
        assertTrue( conflict.getMessage().contains( "buyer.name" ) );
        assertThrows( MappingExecutionException.class, () -> copy.transform( document( "{\"name\":\"Ada\",\"buyer\":null}" ), null ) );
        var conversion = projection( List.of( field( Action.CONVERT, "amount", "amount", PolyType.INTEGER ) ) );
        assertTrue( assertThrows( MappingExecutionException.class, () -> conversion.transform( document( "{\"amount\":\"bad\"}" ), null ) )
                .getMessage().contains( "amount" ) );
        var array = projection( List.of( field( Action.COPY, "items.name", "name", null ) ) );
        assertThrows( MappingExecutionException.class, () -> array.transform( document( "{\"items\":[{\"name\":\"Ada\"}]}" ), null ) );
    }


    @Test
    void rejectsOverlappingTargetsAndIncompatibleModes() {
        for ( var rules : List.<List<MappingRule>>of(
                List.of( field( Action.COPY, "a", "buyer", null ), field( Action.COPY, "b", "buyer.name", null ) ),
                List.of( field( Action.EXCLUDE, "a", "", null ) ),
                List.of( field( Action.CONVERT, "a", "b", null ) ),
                List.of( field( Action.CONVERT, "a", "b", PolyType.ARRAY ) ) ) ) {
            assertFalse( assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( rules ) ).fieldErrors.isEmpty() );
        }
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
        var configured = List.<MappingRule>of( field( Action.COPY, "name", "customer.name", null ), field( Action.COPY, "name", "displayName", null ),
                field( Action.CONVERT, "amount", "payment.total", PolyType.DECIMAL ), field( Action.COPY, "address", "customer.address", null ),
                field( Action.COPY, "items", "customer.items", null ) );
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
        var rules = List.<MappingRule>of( new DocumentCopyEntireMappingRule(), field( Action.COPY, "address.city", "city", null ),
                field( Action.COPY, "items", "items", null ) );
        assertEquals( document( "{\"address\":{\"postcode\":4051},\"city\":\"Basel\",\"items\":[1,2]}" ),
                projection( rules ).transform( document( "{\"address\":{\"city\":\"Basel\",\"postcode\":4051},\"items\":[1,2]}" ), null ) );
    }


    @Test
    void exclusionsOnlyAffectPassthroughAndOverlappingSourcesAreOrderIndependent() {
        var source = document( "{\"address\":{\"city\":\"Basel\",\"secret\":true},\"other\":1}" );
        var rules = new ArrayList<MappingRule>( List.of( new DocumentCopyEntireMappingRule(), field( Action.EXCLUDE, "address", "", null ),
                field( Action.EXCLUDE, "address.secret", "", null ), field( Action.COPY, "address", "profile", null ),
                field( Action.COPY, "address.city", "city", null ) ) );
        var expected = document( "{\"profile\":{\"city\":\"Basel\",\"secret\":true},\"city\":\"Basel\",\"other\":1}" );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        Collections.reverse( rules );
        assertEquals( expected, projection( rules ).transform( source, null ) );
        assertEquals( document( "{}" ), projection( List.of( new DocumentCopyEntireMappingRule(), field( Action.EXCLUDE, "a.b", "", null ),
                field( Action.EXCLUDE, "a", "", null ) ) ).transform( document( "{\"a\":1}" ), null ) );
    }


    @Test
    void explicitDestinationsCanReuseConfiguredSourcePathsWithoutChainingRules() {
        var rules = List.<MappingRule>of( new DocumentCopyEntireMappingRule(), field( Action.COPY, "a", "b", null ), field( Action.COPY, "b", "a", null ) );
        assertEquals( document( "{\"a\":2,\"b\":1}" ), projection( rules ).transform( document( "{\"a\":1,\"b\":2}" ), null ) );
        assertEquals( document( "{\"a\":{\"nested\":1}}" ), projection( List.of( new DocumentCopyEntireMappingRule(), field( Action.COPY, "a", "a.nested", null ) ) )
                .transform( document( "{\"a\":1}" ), null ) );
    }


    private static DocProjectionTestSupport.Projection projection( List<MappingRule> rules ) {
        return DocProjectionTestSupport.compile( new SchemaMapping( 1, "Customers", MappingKind.PHYSICAL_TO_LOGICAL, null, 2,
                DataModel.DOCUMENT, DataModel.DOCUMENT, rules, 3L ) );
    }


    private static MappingRule field( Action action, String source, String target, PolyType type ) {
        var sourcePath = List.of( source.split( "\\." ) );
        var targetPath = target.isEmpty() ? List.<String>of() : List.of( target.split( "\\." ) );
        return switch ( action ) {
            case COPY -> new DocumentCopyFieldMappingRule( sourcePath, targetPath );
            case CONVERT -> new DocumentConvertFieldMappingRule( sourcePath, targetPath, type,
                    type == PolyType.DECIMAL ? 10 : null, type == PolyType.DECIMAL ? 2 : null );
            case EXCLUDE -> new DocumentExcludeFieldMappingRule( sourcePath );
        };
    }


    private static PolyDocument document( String json ) {
        return PolyDocument.fromJson( json ).asDocument();
    }

}

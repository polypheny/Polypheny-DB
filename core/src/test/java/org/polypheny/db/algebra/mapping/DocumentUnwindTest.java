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

import java.util.List;
import java.util.Map;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.functions.DocumentUnwindFunctions;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.catalog.mapping.validation.DocumentMappingRulesValidator;

class DocumentUnwindTest {

    @BeforeAll
    static void initializeHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void expandsOnlyOneLevelAndPreservesNullArrayElements() {
        var source = doc( "{\"id\":1,\"items\":[[1,2],[],[3,[4]],null]}" );
        assertEquals( List.of( doc( "{\"id\":1,\"items\":[1,2]}" ), doc( "{\"id\":1,\"items\":[]}" ),
                doc( "{\"id\":1,\"items\":[3,[4]]}" ), doc( "{\"id\":1,\"items\":null}" ) ),
                documents( DocumentUnwindFunctions.unwind( rows( source ), "items" ) ) );
        assertEquals( doc( "{\"id\":1,\"items\":[[1,2],[],[3,[4]],null]}" ), source );
    }


    @Test
    void skipsEmptyMissingAndNullBetweenNonemptyDocuments() {
        assertTrue( DocumentUnwindFunctions.unwind( rows(), "items" ).toList().isEmpty() );
        var result = DocumentUnwindFunctions.unwind( rows( doc( "{\"items\":[]}" ), doc( "{\"items\":[1,2]}" ),
                doc( "{}" ), doc( "{\"items\":null}" ), doc( "{\"items\":[]}" ), doc( "{\"items\":3}" ),
                doc( "{\"items\":{\"x\":4}}" ) ), "items" );
        assertEquals( List.of( doc( "{\"items\":1}" ), doc( "{\"items\":2}" ), doc( "{\"items\":3}" ), doc( "{\"items\":{\"x\":4}}" ) ), documents( result ) );
    }


    @Test
    void preservesMissingPathsOnceWhenRequestedWithoutChangingNullOrEmptyArrays() {
        var missing = doc( "{\"customer\":\"Alice\"}" );
        var nestedMissing = doc( "{\"orders\":{\"other\":1}}" );
        var source = rows( missing, doc( "{\"orders\":{\"items\":[1,2]}}" ), nestedMissing,
                doc( "{\"orders\":{\"items\":null}}" ), doc( "{\"orders\":{\"items\":[]}}" ) );
        var expected = List.of( missing, doc( "{\"orders\":{\"items\":1}}" ), doc( "{\"orders\":{\"items\":2}}" ), nestedMissing );
        var preserved = DocumentUnwindFunctions.unwind( source, "orders.items", true );
        assertEquals( expected, documents( preserved ) );
        assertEquals( expected, documents( preserved ) );
        try ( var iterator = preserved.enumerator() ) {
            assertTrue( iterator.moveNext() );
            assertEquals( missing, iterator.current()[0] );
            iterator.reset();
            assertTrue( iterator.moveNext() );
            assertEquals( missing, iterator.current()[0] );
        }
        assertEquals( List.of( doc( "{\"orders\":{\"items\":1}}" ), doc( "{\"orders\":{\"items\":2}}" ) ),
                documents( DocumentUnwindFunctions.unwind( source, "orders.items" ) ) );
    }


    @Test
    void replacesTheNestedArrayWithoutAddingADottedKeyOrMutatingSource() {
        var source = doc( "{\"person\":{\"name\":\"Alice\",\"items\":[1,2]},\"keep\":true}" );
        assertEquals( List.of( doc( "{\"person\":{\"name\":\"Alice\",\"items\":1},\"keep\":true}" ),
                doc( "{\"person\":{\"name\":\"Alice\",\"items\":2},\"keep\":true}" ) ),
                documents( DocumentUnwindFunctions.unwind( rows( source ), "person.items" ) ) );
        assertEquals( doc( "{\"person\":{\"name\":\"Alice\",\"items\":[1,2]},\"keep\":true}" ), source );
    }


    @Test
    void sequentialUnwindsProduceCombinationsAndCanExplicitlyExpandAnotherLevel() {
        var first = DocumentUnwindFunctions.unwind( rows( doc( "{\"a\":[1,2],\"b\":[\"x\",\"y\"]}" ) ), "a" );
        assertEquals( List.of( doc( "{\"a\":1,\"b\":\"x\"}" ), doc( "{\"a\":1,\"b\":\"y\"}" ),
                doc( "{\"a\":2,\"b\":\"x\"}" ), doc( "{\"a\":2,\"b\":\"y\"}" ) ),
                documents( DocumentUnwindFunctions.unwind( first, "b" ) ) );
        var nested = DocumentUnwindFunctions.unwind( rows( doc( "{\"a\":[[1,2],[3]]}" ) ), "a" );
        assertEquals( List.of( doc( "{\"a\":1}" ), doc( "{\"a\":2}" ), doc( "{\"a\":3}" ) ),
                documents( DocumentUnwindFunctions.unwind( nested, "a" ) ) );
    }


    @Test
    void iteratorCanResetPartwayThroughAnArrayAndAfterExhaustion() {
        try ( var iterator = DocumentUnwindFunctions.unwind( rows( doc( "{\"a\":[1,2]}" ) ), "a" ).enumerator() ) {
            assertTrue( iterator.moveNext() );
            assertEquals( doc( "{\"a\":1}" ), iterator.current()[0] );
            iterator.reset();
            assertTrue( iterator.moveNext() );
            assertEquals( doc( "{\"a\":1}" ), iterator.current()[0] );
            assertTrue( iterator.moveNext() );
            assertEquals( doc( "{\"a\":2}" ), iterator.current()[0] );
            assertFalse( iterator.moveNext() );
            assertFalse( iterator.moveNext() );
            iterator.reset();
            assertTrue( iterator.moveNext() );
            assertEquals( doc( "{\"a\":1}" ), iterator.current()[0] );
        }
    }


    @Test
    void mapsAndConvertsAddressChildrenBeforeUnwindRegardlessOfFieldRuleOrder() {
        var source = doc( "{\"name\":\"Alice\",\"addresses\":[{\"city\":\"Basel\",\"postcode\":\"4000\"},{\"city\":\"Berlin\",\"postcode\":\"10115\"}]}" );
        var unwind = new DocumentUnwindFieldMappingRule( List.of( "addresses" ), List.of( "address" ) );
        var convert = new DocumentConvertFieldMappingRule( List.of( "addresses", "*", "postcode" ), List.of( "address", "*", "postcode" ), PolyType.INTEGER, null, null, null, false );
        var copy = new DocumentCopyFieldMappingRule( List.of( "name" ), List.of( "customerName" ), null );
        for ( var rules : List.of( List.<MappingRule>of( unwind, convert, copy ), List.<MappingRule>of( convert, copy, unwind ) ) ) {
            DocumentMappingRulesValidator.validate( rules );
            var mapping = new SchemaMapping( 1, "addresses", MappingKind.PHYSICAL_TO_LOGICAL, null, 2, DataModel.DOCUMENT, DataModel.DOCUMENT, rules, 3L, Map.of(), true );
            var mapped = DocProjectionTestSupport.compile( mapping ).transform( source, null );
            assertEquals( doc( "{\"customerName\":\"Alice\",\"address\":[{\"city\":\"Basel\",\"postcode\":4000},{\"city\":\"Berlin\",\"postcode\":10115}]}" ), mapped );
            assertEquals( List.of( doc( "{\"customerName\":\"Alice\",\"address\":{\"city\":\"Basel\",\"postcode\":4000}}" ),
                    doc( "{\"customerName\":\"Alice\",\"address\":{\"city\":\"Berlin\",\"postcode\":10115}}" ) ),
                    documents( DocumentUnwindFunctions.unwind( rows( mapped ), "address" ) ) );
        }
        assertEquals( doc( "{\"name\":\"Alice\",\"addresses\":[{\"city\":\"Basel\",\"postcode\":\"4000\"},{\"city\":\"Berlin\",\"postcode\":\"10115\"}]}" ), source );
    }


    @Test
    void validatesOptionalRootsDottedNamesAndConflictingAssignments() {
        DocumentMappingRulesValidator.validate( List.of( new DocumentUnwindFieldMappingRule( List.of( "addresses" ), List.of() ) ) );
        var rootError = assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( List.of(
                new DocumentUnwindFieldMappingRule( List.of( "a" ), List.of() ), new DocumentUnwindFieldMappingRule( List.of( "b" ), List.of() ) ) ) );
        assertEquals( "Only one empty Unwind target is allowed.", rootError.fieldErrors.get( "rules.1.targetPath" ) );
        assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( List.of(
                new DocumentUnwindFieldMappingRule( List.of( "a.b" ), List.of( "target" ) ) ) ) );
        assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( List.of(
                new DocumentCopyFieldMappingRule( List.of( "a" ), List.of( "x" ), null ), new DocumentCopyFieldMappingRule( List.of( "b" ), List.of( "x" ), null ) ) ) );
    }


    private static PolyDocument doc( String json ) {
        return PolyDocument.fromJson( json ).asDocument();
    }


    private static Enumerable<PolyValue[]> rows( PolyDocument... documents ) {
        return Linq4j.asEnumerable( java.util.Arrays.stream( documents ).map( document -> new PolyValue[]{ document } ).toList() );
    }


    private static List<PolyValue> documents( Enumerable<PolyValue[]> rows ) {
        return rows.select( row -> row[0] ).toList();
    }
}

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
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class DocumentUnwindTest {

    @BeforeAll
    static void initializeHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void emitsOneDocumentPerElementUsingTheElementValue() {
        var source = doc( "{\"order_id\":1,\"items\":[\"red\",\"blue\"]}" );
        var output = expand( rows( source ), "items" ).toList();
        assertEquals( List.of( doc( "{\"order_id\":1,\"items\":\"red\"}" ), doc( "{\"order_id\":1,\"items\":\"blue\"}" ) ), documents( output ) );
        assertEquals( doc( "{\"order_id\":1,\"items\":[\"red\",\"blue\"]}" ), source );
    }


    @Test
    void treatsNonListValuesAsSingleElementsAndSkipsAbsentNullAndEmptyLists() {
        var output = expand( rows( doc( "{\"items\":[]}" ), doc( "{}" ), doc( "{\"items\":null}" ),
                doc( "{\"items\":\"red\"}" ), doc( "{\"items\":42}" ), doc( "{\"items\":{\"color\":\"blue\"}}" ), doc( "{\"items\":[null]}" ) ), "items" ).toList();
        assertEquals( List.of( doc( "{\"items\":\"red\"}" ), doc( "{\"items\":42}" ), doc( "{\"items\":{\"color\":\"blue\"}}" ), doc( "{\"items\":null}" ) ), documents( output ) );
        assertTrue( expand( rows(), "items" ).toList().isEmpty() );
    }


    @Test
    void preservesExactPathSegmentsAndIndependentNestedValues() {
        var source = doc( "{\"a.b\":{\"items\":[{\"color\":\"red\"},[1,2]]},\"other\":{\"x\":1}}" );
        var output = expand( rows( source ), "a.b", "items" ).toList();
        assertEquals( doc( "{\"a.b\":{\"items\":[1,2]},\"other\":{\"x\":1}}" ), output.get( 1 )[0] );
        output.get( 0 )[0].asDocument().get( PolyString.of( "other" ) ).asDocument().clear();
        assertEquals( doc( "{\"a.b\":{\"items\":[{\"color\":\"red\"},[1,2]]},\"other\":{\"x\":1}}" ), source );
        assertFalse( output.get( 1 )[0].asDocument().get( PolyString.of( "other" ) ).asDocument().isEmpty() );
    }


    @Test
    void combinesDistinctExpansionsAndSupportsEnumeratorReset() {
        var output = expand( expand( rows( doc( "{\"a\":[1,2],\"b\":[\"x\",\"y\"]}" ) ), "a" ), "b" );
        assertEquals( List.of( doc( "{\"a\":1,\"b\":\"x\"}" ), doc( "{\"a\":1,\"b\":\"y\"}" ),
                doc( "{\"a\":2,\"b\":\"x\"}" ), doc( "{\"a\":2,\"b\":\"y\"}" ) ), documents( output.toList() ) );
        try ( var iterator = expand( rows( doc( "{\"items\":[1,2]}" ) ), "items" ).enumerator() ) {
            assertTrue( iterator.moveNext() );
            assertEquals( doc( "{\"items\":1}" ), iterator.current()[0] );
            assertTrue( iterator.moveNext() );
            assertFalse( iterator.moveNext() );
            iterator.reset();
            assertTrue( iterator.moveNext() );
            assertEquals( doc( "{\"items\":1}" ), iterator.current()[0] );
        }
    }


    @Test
    void rejectsOverlappingExpansionPathsAndAllowsDuplicateSourcesWithDistinctTargets() {
        DocumentMappingRulesValidator.validate( List.of( new DocumentUnwindFieldMappingRule( List.of( "items" ), List.of( "a" ) ),
                new DocumentUnwindFieldMappingRule( List.of( "items" ), List.of( "b" ) ) ) );
        var error = assertThrows( MappingValidationException.class, () -> DocumentMappingRulesValidator.validate( List.of(
                new DocumentUnwindFieldMappingRule( List.of( "items" ), List.of( "a" ) ),
                new DocumentUnwindFieldMappingRule( List.of( "items", "tags" ), List.of( "b" ) ) ) ) );
        assertTrue( error.fieldErrors.containsKey( "rules.1.sourcePath" ) );
    }


    @Test
    void preservesMissingNullAndEmptyDocumentsWhenRequested() {
        var sources = List.of( doc( "{\"_id\":\"1\",\"values\":[]}" ), doc( "{\"_id\":\"4\",\"name\":\"Alice\"}" ),
                doc( "{\"_id\":\"5\",\"values\":null}" ), doc( "{\"_id\":\"6\",\"values\":[\"red\",\"blue\"]}" ) );
        var output = expand( rows( sources.toArray( PolyDocument[]::new ) ), true, "values" ).toList();
        assertEquals( List.of( doc( "{\"_id\":\"1\"}" ), doc( "{\"_id\":\"4\",\"name\":\"Alice\"}" ),
                doc( "{\"_id\":\"5\",\"values\":null}" ), doc( "{\"_id\":\"6\",\"values\":\"red\"}" ),
                doc( "{\"_id\":\"6\",\"values\":\"blue\"}" ) ), documents( output ) );
        assertEquals( doc( "{\"_id\":\"1\",\"values\":[]}" ), sources.get( 0 ) );
        output.get( 1 )[0].asDocument().clear();
        assertEquals( doc( "{\"_id\":\"4\",\"name\":\"Alice\"}" ), sources.get( 1 ) );
    }


    @Test
    void removesOnlyTheEmptyNestedFieldAndPreservesNullParents() {
        var output = expand( rows( doc( "{\"parent\":{\"items\":[],\"name\":\"Alice\"}}" ), doc( "{\"parent\":null}" ) ), true, "parent", "items" ).toList();
        assertEquals( List.of( doc( "{\"parent\":{\"name\":\"Alice\"}}" ), doc( "{\"parent\":null}" ) ), documents( output ) );
    }


    @Test
    void preservesRowsAcrossMultipleExpansionsOnlyWhenRequested() {
        var input = doc( "{\"a\":[1,2],\"b\":[]}" );
        assertEquals( List.of( doc( "{\"a\":1}" ), doc( "{\"a\":2}" ) ), documents( expand( expand( rows( input ), true, "a" ), true, "b" ).toList() ) );
        assertTrue( expand( expand( rows( input ), false, "a" ), false, "b" ).toList().isEmpty() );
    }


    @Test
    void composesParentAndChildUnwindOperationsForNestedLists() {
        var input = doc( "{\"items\":[{\"names\":[\"Alice\",\"Bob\"]},{\"names\":[\"Carol\"]}]}" );
        var output = expand( expand( rows( input ), "items" ), "items", "names" );
        assertEquals( List.of( doc( "{\"items\":{\"names\":\"Alice\"}}" ), doc( "{\"items\":{\"names\":\"Bob\"}}" ),
                doc( "{\"items\":{\"names\":\"Carol\"}}" ) ), documents( output.toList() ) );
        assertEquals( doc( "{\"items\":[{\"names\":[\"Alice\",\"Bob\"]},{\"names\":[\"Carol\"]}]}" ), input );
    }


    private static PolyDocument doc( String json ) {
        return PolyDocument.fromJson( json ).asDocument();
    }


    private static Enumerable<PolyValue[]> rows( PolyDocument... documents ) {
        return Linq4j.asEnumerable( java.util.Arrays.stream( documents ).map( document -> new PolyValue[]{ document } ).toList() );
    }


    private static Enumerable<PolyValue[]> expand( Enumerable<PolyValue[]> input, String... path ) {
        return expand( input, false, path );
    }


    private static Enumerable<PolyValue[]> expand( Enumerable<PolyValue[]> input, boolean preserve, String... path ) {
        return DocumentMappingRuntimeFunctions.unwind( input, PolyList.copyOf( java.util.Arrays.stream( path ).map( PolyString::of ).toList() ), preserve );
    }


    private static List<PolyDocument> documents( List<PolyValue[]> rows ) {
        return rows.stream().map( row -> row[0].asDocument() ).toList();
    }

}

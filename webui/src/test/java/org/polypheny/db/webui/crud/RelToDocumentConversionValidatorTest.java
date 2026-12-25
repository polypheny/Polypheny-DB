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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class RelToDocumentConversionValidatorTest {

    private final JavaTypeFactoryImpl factory = new JavaTypeFactoryImpl();
    private final DataContext context = (DataContext) Proxy.newProxyInstance( DataContext.class.getClassLoader(),
            new Class[]{ DataContext.class }, ( proxy, method, args ) -> method.getName().equals( "getTypeFactory" ) ? factory : null );


    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void reportsFailuresWithRecordNumbersAndFieldContext() {
        var result = check( null, false, List.of( List.of( PolyString.of( "42" ) ), List.of( PolyString.of( "bad" ) ), List.of( PolyNull.NULL ) ) );
        assertEquals( 3, result.checkedRecords() );
        assertEquals( 0, result.defaultedRecords() );
        assertEquals( 1, result.errors().size() );
        assertEquals( 2, result.errors().get( 0 ).recordNumber() );
        assertTrue( result.errors().get( 0 ).error().message().contains( "amount -> total" ) );
    }


    @Test
    void countsHandledFailuresButDoesNotApplyConvertDefaultsToNull() {
        for ( PolyValue fallback : List.of( PolyNull.NULL, PolyInteger.of( 0 ), PolyString.of( "0" ), PolyString.of( "failure" ) ) ) {
            var result = check( fallback, false, List.of( List.of( PolyString.of( "bad" ) ), List.of( PolyNull.NULL ),
                    Arrays.asList( (PolyValue) null ), List.of( PolyString.of( "12" ) ) ) );
            assertEquals( 4, result.checkedRecords() );
            assertEquals( 1, result.defaultedRecords() );
            assertTrue( result.errors().isEmpty() );
        }
        var errorDefault = check( null, true, List.of( List.of( PolyString.of( "bad" ) ) ) );
        assertEquals( 1, errorDefault.defaultedRecords() );
        assertTrue( errorDefault.errors().isEmpty() );
    }


    @Test
    void checksDocumentParsingAndCountsOnlyFailedNonNullValuesAsDefaulted() {
        var rows = List.of( List.<PolyValue>of( PolyString.of( "{\"city\":\"Zurich\"}" ) ),
                List.<PolyValue>of( PolyString.of( "[]" ) ), List.<PolyValue>of( PolyNull.NULL ) );
        var rule = new RelToDocumentConvertColumnMappingRule( 1, List.of( "address" ), PolyType.DOCUMENT, null, null, null, false );
        var source = factory.createPolyType( PolyType.VARCHAR, 100 );
        var result = RelToDocumentConversionValidator.checkColumn( rule, source, 0, rows, "Customers", "address", context );
        assertEquals( 3, result.checkedRecords() );
        assertEquals( 1, result.errors().size() );
        assertEquals( 2, result.errors().get( 0 ).recordNumber() );
        assertTrue( result.errors().get( 0 ).error().message().contains( "address -> address" ) );
        for ( PolyValue fallback : List.of( PolyNull.NULL, PolyString.of( "{}" ) ) ) {
            var withDefault = new RelToDocumentConvertColumnMappingRule( 1, List.of( "address" ), PolyType.DOCUMENT, null, null, fallback, false );
            var handled = RelToDocumentConversionValidator.checkColumn( withDefault, source, 0, rows, "Customers", "address", context );
            assertEquals( 1, handled.defaultedRecords() );
            assertTrue( handled.errors().isEmpty() );
        }
        var withError = new RelToDocumentConvertColumnMappingRule( 1, List.of( "address" ), PolyType.DOCUMENT, null, null, null, true );
        assertEquals( 1, RelToDocumentConversionValidator.checkColumn( withError, source, 0, rows, "Customers", "address", context ).defaultedRecords() );
    }


    @Test
    void checksAtMostTenRecordsAndHandlesEmptySources() {
        var rows = IntStream.range( 0, 11 ).mapToObj( index -> List.<PolyValue>of( PolyString.of( index == 10 ? "bad" : "1" ) ) ).toList();
        var result = check( null, false, rows );
        assertEquals( 10, result.checkedRecords() );
        assertTrue( result.errors().isEmpty() );
        assertEquals( 0, check( null, false, List.of() ).checkedRecords() );
    }


    private org.polypheny.db.webui.models.mapping.MappingModel.FieldCheck check( PolyValue fallback, boolean error, List<List<PolyValue>> rows ) {
        var rule = new RelToDocumentConvertColumnMappingRule( 1, List.of( "total" ), PolyType.INTEGER, null, null, fallback, error );
        return RelToDocumentConversionValidator.checkColumn( rule, factory.createPolyType( PolyType.VARCHAR, 40 ), 0, rows, "Customers", "amount", context );
    }

}

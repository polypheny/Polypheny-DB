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

package org.polypheny.db.webui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.ResultIterator;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.mapping.operator.RelMappingConvertOperator;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.webui.crud.LanguageCrud;
import org.polypheny.db.webui.models.catalog.UiColumnDefinition;

class MappingResultReaderTest {

    @BeforeAll
    static void initializeHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void retainsSuccessfulCellsAndRowsAndIndexesConversionErrorsWithinTheReturnedPage() {
        var factory = new JavaTypeFactoryImpl();
        var rex = new RexBuilder( factory );
        var context = (DataContext) Proxy.newProxyInstance( DataContext.class.getClassLoader(), new Class[]{ DataContext.class },
                ( proxy, method, args ) -> method.getName().equals( "getTypeFactory" ) ? factory : null );
        var integer = factory.createTypeWithNullability( factory.createPolyType( PolyType.INTEGER ), false );
        var string = factory.createPolyType( PolyType.VARCHAR, 40 );
        List<RexNode> projects = List.of( rex.makeInputRef( integer, 0 ),
                rex.makeCall( integer, RelMappingConvertOperator.INSTANCE, rex.makeInputRef( string, 1 ),
                        rex.makeLiteral( "amount" ), rex.makeLiteral( "Draft" ), rex.makeLiteral( "public.source" ), rex.makeArray( rex.getTypeFactory().createArrayType( rex.getTypeFactory().createPolyType( PolyType.ANY ), -1 ), List.of() ) ),
                rex.makeLiteral( PolyBoolean.of( false ), factory.createPolyType( PolyType.BOOLEAN ) ) );
        var bad = MappingResultReader.convertRelationalRow( List.of( PolyInteger.of( 1 ), PolyString.of( "bad" ) ), projects, context, 20 );
        var good = MappingResultReader.convertRelationalRow( List.of( PolyInteger.of( 2 ), PolyString.of( "42" ) ), projects, context, 21 );
        var missing = MappingResultReader.convertRelationalRow( Arrays.asList( PolyInteger.of( 3 ), null ), projects, context, 22 );
        var page = MappingResultReader.relationalPage( List.of( bad, good, missing ), 30 );
        assertEquals( 30, page.rowCount() );
        assertEquals( PolyInteger.of( 1 ), page.rows().get( 0 ).get( 0 ) );
        assertNull( page.rows().get( 0 ).get( 1 ) );
        assertEquals( PolyBoolean.of( false ), page.rows().get( 0 ).get( 2 ) );
        assertEquals( 42, page.rows().get( 1 ).get( 1 ).asNumber().intValue() );
        assertTrue( page.errors().get( 0 ).get( 1 ).contains( "amount" ) );
        assertTrue( page.errors().get( 2 ).get( 1 ).contains( "NULL" ) );
        assertEquals( 2, page.errors().size() );
        assertTrue( good.errors().isEmpty() );
    }


    @Test
    void displaysHistoricalDateDefaultsWithoutChangingCalendar() {
        var factory = new JavaTypeFactoryImpl();
        var rex = new RexBuilder( factory );
        var context = (DataContext) Proxy.newProxyInstance( DataContext.class.getClassLoader(), new Class[]{ DataContext.class },
                ( proxy, method, args ) -> method.getName().equals( "getTypeFactory" ) ? factory : null );
        var date = factory.createTypeWithNullability( factory.createPolyType( PolyType.DATE ), false );
        var nullableDate = factory.createTypeWithNullability( date, true );
        var defaults = factory.createArrayType( factory.createPolyType( PolyType.ANY ), -1 );
        var project = rex.makeCall( date, RelMappingConvertOperator.INSTANCE, rex.makeInputRef( nullableDate, 0 ),
                rex.makeLiteral( "date_of_birth" ), rex.makeLiteral( "Customers" ), rex.makeLiteral( "public.customers" ),
                rex.makeArray( defaults, List.of( PolyString.of( "1000-10-10" ) ) ) );
        var row = MappingResultReader.convertRelationalRow( List.of( PolyNull.NULL ), List.of( project ), context, 2 );
        assertTrue( row.errors().isEmpty() );
        var header = List.of( UiColumnDefinition.builder().name( "date_of_birth" ).dataType( "DATE" ).build() );
        var data = LanguageCrud.computeResultData( List.of( row.values() ), (List<UiColumnDefinition>) header, null );
        assertEquals( "1000-10-10", data.get( 0 )[0] );
    }


    @Test
    void readsTheRequestedRelationalPageWithoutChangingNullsOrTypedValues() {
        var closed = new AtomicBoolean();
        PolyValue[] expected = { PolyInteger.of( 3 ), null, PolyBoolean.of( false ), PolyString.of( "Ada" ) };
        List<PolyValue[]> rows = List.of( new PolyValue[]{ PolyInteger.of( 1 ) }, new PolyValue[]{ PolyInteger.of( 2 ) }, expected );
        var page = MappingResultReader.readRelational( iterator( rows.iterator(), 2, closed ), 2 );
        assertEquals( List.of( Arrays.asList( expected ) ), page );
        assertTrue( closed.get() );
    }


    @Test
    void preservesUnboundedEmptyAndUnrequestedRelationalPages() {
        List<PolyValue[]> rows = List.of( new PolyValue[]{ PolyInteger.of( 1 ) }, new PolyValue[]{ PolyInteger.of( 2 ) } );
        for ( int currentPage = 0; currentPage <= 2; currentPage++ ) {
            var closed = new AtomicBoolean();
            var page = MappingResultReader.readRelational( iterator( rows.iterator(), -1, closed ), currentPage );
            assertEquals( currentPage == 1 ? 2 : 0, page.size() );
            assertTrue( closed.get() );
        }
        var closed = new AtomicBoolean();
        assertTrue( MappingResultReader.readRelational( iterator( List.<PolyValue[]>of().iterator(), 2, closed ), 1 ).isEmpty() );
        assertTrue( closed.get() );
    }


    @Test
    void keepsOrdinaryRelationalExecutionErrorsStrictAndClosesTheIterator() {
        var closed = new AtomicBoolean();
        var failure = MappingError.Execution.conversionFailed( "Saved", "public.source", "amount", PolyString.of( "bad" ),
                "VARCHAR", "INTEGER", new NumberFormatException( "bad" ) );
        var caught = assertThrows( RuntimeException.class,
                () -> MappingResultReader.readRelational( iterator( failingRows( failure ), 2, closed ), 1 ) );
        assertSame( failure, MappingException.findCause( caught ).orElseThrow() );
        assertTrue( closed.get() );
    }


    @Test
    void readsTheRequestedDocumentPageAndPreservesNestedErrorsAndDefaults() {
        var closed = new AtomicBoolean();
        var document = PolyDocument.fromJson( "{\"profile\":{\"amount\":{\"$conversionError\":\"Cannot convert amount\"}},\"default\":0,\"items\":[null,{\"name\":\"Ada\"}]}" );
        List<PolyValue[]> rows = List.of( new PolyValue[]{ PolyDocument.fromJson( "{\"skip\":1}" ) },
                new PolyValue[]{ PolyDocument.fromJson( "{\"skip\":2}" ) }, new PolyValue[]{ document } );
        var iterator = iterator( rows.iterator(), 2, closed );
        var result = MappingResultReader.readDocument( iterator, 2 ).language( null ).build();
        assertEquals( 1, result.getData().length );
        assertEquals( document.toJson(), result.getData()[0] );
        assertEquals( "Document", result.getHeader()[0].name );
        assertEquals( 1, result.affectedTuples );
        assertTrue( closed.get() );
    }


    @Test
    void closesFailedDocumentReadsAndPreservesTheirExecutionError() {
        var closed = new AtomicBoolean();
        var failure = MappingError.Execution.documentPath( "Draft", List.of( "profile", "amount" ), "Invalid parent value." );
        var caught = assertThrows( RuntimeException.class, () -> MappingResultReader.readDocument( iterator( failingRows( failure ), 100, closed ), 1 ) );
        assertSame( failure, MappingException.findCause( caught ).orElseThrow() );
        assertTrue( closed.get() );
    }


    private Iterator<PolyValue[]> failingRows( RuntimeException failure ) {
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return true;
            }


            @Override
            public PolyValue[] next() {
                throw failure;
            }
        };
    }


    private ResultIterator iterator( Iterator<PolyValue[]> source, int batchSize, AtomicBoolean closed ) {
        class ClosingIterator implements Iterator<PolyValue[]>, AutoCloseable {
            @Override
            public boolean hasNext() {
                return source.hasNext();
            }


            @Override
            public PolyValue[] next() {
                return source.next();
            }


            @Override
            public void close() {
                closed.set( true );
            }
        }
        return new ResultIterator( new ClosingIterator(), null, batchSize, false, false, false, null, null, null );
    }

}

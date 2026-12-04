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

package org.polypheny.db.processing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.polypheny.db.TestHelper;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyLong;

class DecimalParameterPrecisionTest {

    @BeforeAll
    static void initialize() {
        TestHelper.getInstance();
    }


    @ParameterizedTest
    @CsvSource({ "0.12,2", "-0.12,3", "0.00,2", "-10.00,4", "1E+20,5", "1E-20,4" })
    void preservesPrecisionBoundaries( String literal, int precision ) {
        PolyValue number = PolyBigDecimal.of( literal );
        assertSame( number, bind( number, precision ) );
        GenericRuntimeException error = assertThrows( GenericRuntimeException.class, () -> bind( number, precision - 1 ) );
        assertEquals( "Numeric value is too long", error.getMessage() );
    }


    @Test
    void acceptsZeroNullAndIntegralParameters() {
        PolyValue zero = PolyBigDecimal.of( 0 );
        assertSame( zero, bind( zero, 1 ) );
        assertNull( bind( new PolyBigDecimal( null ), 1 ) );
        PolyValue integer = PolyLong.of( -123L );
        assertSame( integer, bind( integer, 3 ) );
        assertThrows( GenericRuntimeException.class, () -> bind( integer, 2 ) );
    }


    private static PolyValue bind( PolyValue value, int precision ) {
        DataContextImpl context = new DataContextImpl( null, Map.of(), null, null, null );
        AlgDataType decimal = AlgDataTypeFactory.DEFAULT.createPolyType( PolyType.DECIMAL, precision, 0 );
        context.addParameterValues( 0, decimal, List.of( value ) );
        return context.getParameterValues().get( 0 ).get( 0L );
    }

}

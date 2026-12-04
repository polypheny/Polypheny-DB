/*
 * Copyright 2019-2026 The Polypheny Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.polypheny.db.functions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class MqlNumericAccumulatorTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void preservesPrecisionAcrossAnIntermediateOverflow() {
        MqlNumericAccumulator sum = new MqlNumericAccumulator();
        sum.add( PolyLong.of( Long.MAX_VALUE ) );
        sum.add( PolyInteger.of( 1 ) );
        assertEquals( PolyDouble.of( 0x1.0p63 ), sum.sum() );
        assertThrows( GenericRuntimeException.class, sum::dateMillis );
        sum.add( PolyInteger.of( -1 ) );
        assertEquals( PolyLong.of( Long.MAX_VALUE ), sum.sum() );
        assertEquals( Long.MAX_VALUE, sum.dateMillis() );
        sum.add( PolyLong.of( -Long.MAX_VALUE ) );
        assertEquals( PolyDouble.of( 0 ), sum.average() );
    }


    @Test
    void combinesIntegersWithDecimalAndBinaryFractions() {
        MqlNumericAccumulator sum = new MqlNumericAccumulator();
        sum.add( PolyNull.NULL );
        assertEquals( PolyNull.NULL, sum.average() );
        sum.add( PolyInteger.of( -2 ) );
        sum.add( PolyBigDecimal.of( "1.25" ) );
        sum.add( PolyDouble.of( 0.25 ) );
        sum.add( PolyInteger.of( 1 ) );
        assertEquals( 0, sum.sum().bigDecimalValue().compareTo( new BigDecimal( "0.50" ) ) );
        assertEquals( 0, sum.average().asNumber().bigDecimalValue().compareTo( new BigDecimal( "0.125" ) ) );
        assertEquals( 0L, sum.dateMillis() );
    }


    @Test
    void roundsCombinedSubtotalsOnlyWhenProducingTheResult() {
        MqlNumericAccumulator sum = new MqlNumericAccumulator();
        BigDecimal decimal = new BigDecimal( "0.0000" );
        sum.add( PolyBigDecimal.of( decimal ) );
        BigDecimal exact = BigDecimal.ZERO;
        long count = 1;
        for ( PolyNumber input : List.of( PolyDouble.of( Double.MAX_VALUE ), PolyLong.of( Long.MAX_VALUE ),
                PolyLong.of( 1L ), PolyDouble.of( Double.MIN_VALUE ), PolyDouble.of( -Double.MAX_VALUE ),
                PolyLong.of( Long.MIN_VALUE ), PolyDouble.of( -Double.MIN_VALUE ), PolyDouble.of( -0.0 ) ) ) {
            sum.add( input );
            count++;
            exact = exact.add( input instanceof PolyDouble ? new BigDecimal( input.doubleValue() ) : BigDecimal.valueOf( input.longValue() ) );
            BigDecimal total = decimal.add( exact.round( MathContext.DECIMAL128 ), MathContext.DECIMAL128 );
            assertEquals( total, sum.sum().bigDecimalValue() );
            assertEquals( total.divide( BigDecimal.valueOf( count ), MathContext.DECIMAL128 ), sum.average().asNumber().bigDecimalValue() );
        }
    }

}

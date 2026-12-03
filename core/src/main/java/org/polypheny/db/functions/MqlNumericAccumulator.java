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

package org.polypheny.db.functions;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;

/** Accumulates the BSON numeric types without narrowing each input to a double. */
public final class MqlNumericAccumulator {

    private static final MathContext DECIMAL_PRECISION = MathContext.DECIMAL128;
    private static final BigDecimal INT_MIN = BigDecimal.valueOf( Integer.MIN_VALUE );
    private static final BigDecimal INT_MAX = BigDecimal.valueOf( Integer.MAX_VALUE );
    private static final BigDecimal LONG_MIN = BigDecimal.valueOf( Long.MIN_VALUE );
    private static final BigDecimal LONG_MAX = BigDecimal.valueOf( Long.MAX_VALUE );

    private long count;
    private long integralSum;
    private BigDecimal wideIntegerSum;
    private BigDecimal floatingSum;
    private BigDecimal decimalSum;
    private Double nonFinite;
    private boolean includesDouble;
    private boolean includesLong;


    public void add( PolyValue value ) {
        if ( !(value instanceof PolyNumber number) || number.isNull() ) {
            return;
        }
        count++;
        switch ( number.getType() ) {
            case DECIMAL -> {
                BigDecimal decimal = number.bigDecimalValue();
                decimalSum = decimalSum == null ? decimal : decimalSum.add( decimal, DECIMAL_PRECISION );
            }
            case DOUBLE, FLOAT, REAL -> {
                double floating = number.doubleValue();
                includesDouble = true;
                if ( Double.isFinite( floating ) ) {
                    // Keep the binary input's actual value until the result type is known.
                    BigDecimal exact = new BigDecimal( floating );
                    floatingSum = floatingSum == null ? exact : floatingSum.add( exact );
                } else {
                    nonFinite = nonFinite == null ? floating : nonFinite + floating;
                }
            }
            default -> {
                includesLong |= number instanceof PolyLong;
                addInteger( number.longValue() );
            }
        }
    }


    private void addInteger( long value ) {
        if ( wideIntegerSum == null ) {
            try {
                integralSum = Math.addExact( integralSum, value );
                return;
            } catch ( ArithmeticException overflow ) {
                wideIntegerSum = BigDecimal.valueOf( integralSum );
            }
        }
        wideIntegerSum = wideIntegerSum.add( BigDecimal.valueOf( value ) );
    }


    private BigDecimal exactTotal() {
        BigDecimal integers = wideIntegerSum == null ? BigDecimal.valueOf( integralSum ) : wideIntegerSum;
        return floatingSum == null ? integers : integers.add( floatingSum );
    }


    public PolyNumber sum() {
        return result( false );
    }


    public PolyValue average() {
        return count == 0 ? PolyNull.NULL : result( true );
    }


    long dateMillis() {
        if ( nonFinite != null ) {
            throw new GenericRuntimeException( "$add date overflow" );
        }
        try {
            BigDecimal total = decimalSum == null ? exactTotal() : decimalTotal();
            return total.setScale( 0, RoundingMode.HALF_EVEN ).longValueExact();
        } catch ( ArithmeticException e ) {
            throw new GenericRuntimeException( "$add date overflow" );
        }
    }


    private BigDecimal decimalTotal() {
        // Convert the non-decimal subtotal before combining it with the Decimal128 inputs.
        return decimalSum.add( exactTotal().round( DECIMAL_PRECISION ), DECIMAL_PRECISION );
    }


    private PolyNumber result( boolean mean ) {
        if ( nonFinite != null ) {
            return PolyDouble.of( nonFinite );
        }
        if ( decimalSum != null ) {
            BigDecimal total = decimalTotal();
            return PolyBigDecimal.of( mean ? total.divide( BigDecimal.valueOf( count ), DECIMAL_PRECISION ) : total );
        }
        BigDecimal total = exactTotal();
        if ( mean ) {
            return PolyDouble.of( total.doubleValue() / count );
        }
        if ( includesDouble || total.compareTo( LONG_MIN ) < 0 || total.compareTo( LONG_MAX ) > 0 ) {
            return PolyDouble.of( total.doubleValue() );
        }
        if ( includesLong || total.compareTo( INT_MIN ) < 0 || total.compareTo( INT_MAX ) > 0 ) {
            return PolyLong.of( total.longValue() );
        }
        return PolyInteger.of( total.intValue() );
    }

}

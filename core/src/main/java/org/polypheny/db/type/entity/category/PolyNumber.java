/*
 * Copyright 2019-2024 The Polypheny Project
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

package org.polypheny.db.type.entity.category;

import java.math.BigDecimal;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;

@Slf4j
public abstract class PolyNumber extends PolyValue {

    public PolyNumber( PolyType type ) {
        super( type );
    }


    public static @Nullable PolyNumber convert( @Nullable PolyValue value ) {
        if ( value == null || value.isNull() ) {
            return null;
        }
        return value instanceof PolyNumber number ? number : PolyBigDecimal.convert( value );
    }


    public static int compareTo( PolyNumber left, PolyNumber right ) {
        if ( left == null || left.isNull() ) {
            return right == null || right.isNull() ? 0 : -1;
        }
        if ( right == null || right.isNull() ) {
            return 1;
        }
        if ( left.isIntegral() && right.isIntegral() ) {
            return Long.compare( left.longValue(), right.longValue() );
        }
        if ( left.type == right.type && left.isApprox() ) {
            double a = left.doubleValue();
            double b = right.doubleValue();
            return a == b ? 0 : Double.compare( a, b );
        }
        int leftRank = left.nonFiniteRank();
        int rightRank = right.nonFiniteRank();
        if ( leftRank != 0 || rightRank != 0 ) {
            return Integer.compare( leftRank, rightRank );
        }
        // Use the same decimal representation as an explicit numeric conversion.
        // Rounding an exact operand to double here would make equality non-transitive above 2^53.
        return left.bigDecimalValue().compareTo( right.bigDecimalValue() );
    }


    private boolean isIntegral() {
        return this instanceof PolyInteger || this instanceof PolyLong;
    }


    private boolean isApprox() {
        return PolyType.APPROX_TYPES.contains( type );
    }


    /** Negative infinity sorts before finite values, followed by positive infinity and NaN. */
    private int nonFiniteRank() {
        if ( !isApprox() ) {
            return 0;
        }
        double value = doubleValue();
        if ( Double.isNaN( value ) ) {
            return 2;
        }
        return Double.isInfinite( value ) ? Double.compare( value, 0 ) : 0;
    }


    @Override
    public int compareTo( @NotNull PolyValue other ) {
        return other instanceof PolyNumber number ? compareTo( this, number ) : -1;
    }


    @Override
    public boolean equals( Object other ) {
        if ( this == other ) {
            return true;
        }
        if ( !(other instanceof PolyNumber number) || isNull() || number.isNull() ) {
            return false;
        }
        // Temporal values share the numeric base class but retain their own SQL type identity.
        if ( type != number.type && (isTemporal() || number.isTemporal()) ) {
            return false;
        }
        return compareTo( this, number ) == 0;
    }


    @Override
    public int hashCode() {
        if ( isNull() ) {
            return 0;
        }
        if ( isIntegral() ) {
            return Long.hashCode( longValue() );
        }
        if ( isApprox() ) {
            double value = doubleValue();
            if ( !Double.isFinite( value ) || (type == PolyType.DOUBLE && value != Math.rint( value )) ) {
                return Double.hashCode( value );
            }
            if ( type == PolyType.DOUBLE && Math.abs( value ) <= 0x1.0p53 ) {
                // In this range each integral double has an exact long representation.
                return Long.hashCode( (long) value );
            }
        }
        BigDecimal decimal = bigDecimalValue();
        double rounded = decimal.doubleValue();
        if ( rounded != Math.rint( rounded ) ) {
            // Equal finite fractions must share the fast DOUBLE hash, including FLOAT's decimal conversion.
            return Double.hashCode( rounded );
        }
        // A decimal fraction can round to an integral double. Use its exact value for the integer test.
        BigDecimal value = decimal.stripTrailingZeros();
        // Up to 19 integer digits may also occur as BIGINT keys.
        if ( value.scale() <= 0 && (long) value.precision() - value.scale() <= 19 ) {
            return Long.hashCode( value.longValue() );
        }
        return value.hashCode();
    }


    /**
     * Returns the value of the specified number as an {@code int}, which may involve rounding or truncation.
     *
     * @return the numeric value represented by this object after conversion to type {@code int}.
     */
    public abstract int intValue();


    public Integer IntValue() {
        if ( isNull() ) {
            return null;
        }
        return intValue();
    }


    /**
     * Returns the value of the specified number as an {@code long}, which may involve rounding or truncation.
     *
     * @return the numeric value represented by this object after conversion to type {@code long}.
     */
    public abstract long longValue();


    public Long LongValue() {
        if ( isNull() ) {
            return null;
        }
        return longValue();
    }


    /**
     * Returns the value of the specified number as an {@code float}, which may involve rounding or truncation.
     *
     * @return the numeric value represented by this object after conversion to type {@code float}.
     */
    public abstract float floatValue();


    public Float FloatValue() {
        if ( isNull() ) {
            return null;
        }
        return floatValue();
    }


    /**
     * Returns the value of the specified number as a {@code double}, which may involve rounding.
     *
     * @return the numeric value represented by this object after conversion to type {@code double}.
     */
    public abstract double doubleValue();


    public Double DoubleValue() {
        if ( isNull() ) {
            return null;
        }
        return doubleValue();
    }


    @Override
    public @NotNull PolyBoolean asBoolean() {
        return intValue() == 0 ? PolyBoolean.FALSE : PolyBoolean.TRUE;
    }


    /**
     * Returns the value of the specified number as a {@code BigDecimal}, which may involve rounding.
     *
     * @return the numeric value represented by this object after conversion to type {@code BigDecimal}.
     */
    public abstract BigDecimal bigDecimalValue();


    public BigDecimal BigDecimalValue() {
        if ( isNull() ) {
            return null;
        }
        return bigDecimalValue();
    }


    public abstract PolyNumber increment();

    @NotNull
    public abstract PolyNumber divide( @NotNull PolyNumber other );


    @NotNull
    public abstract PolyNumber multiply( @NotNull PolyNumber other );

    @NotNull
    public abstract PolyNumber plus( @NotNull PolyNumber b1 );

    @NotNull
    public abstract PolyNumber subtract( @NotNull PolyNumber b1 );


    @NotNull
    public PolyNumber floor( @NotNull PolyNumber b1 ) {
        final BigDecimal[] bigDecimals = bigDecimalValue().divideAndRemainder( b1.bigDecimalValue() );
        BigDecimal r = bigDecimals[1];
        if ( r.signum() < 0 ) {
            r = r.add( b1.bigDecimalValue() );
        }
        return PolyBigDecimal.of( bigDecimalValue().subtract( r ) );
    }


    public boolean isDecimal() {
        return PolyType.FRACTIONAL_TYPES.contains( type );
    }


    public PolyNumber ceil( PolyNumber b1 ) {
        final BigDecimal[] bigDecimals = bigDecimalValue().divideAndRemainder( b1.bigDecimalValue() );
        BigDecimal r = bigDecimals[1];
        if ( r.signum() > 0 ) {
            r = r.subtract( b1.bigDecimalValue() );
        }
        return PolyBigDecimal.of( bigDecimalValue().subtract( r ) );
    }


    public abstract PolyNumber negate();


    public @Nullable Number NumberValue() {
        return bigDecimalValue();
    }

}

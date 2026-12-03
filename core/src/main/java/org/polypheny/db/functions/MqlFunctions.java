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

import static org.polypheny.db.functions.spatial.GeoDistanceFunctions.EARTH_RADIUS_M;

import java.math.BigDecimal;
import java.math.MathContext;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.function.BiPredicate;
import java.util.function.BinaryOperator;
import java.util.function.DoubleBinaryOperator;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.LongBinaryOperator;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.calcite.linq4j.function.Function1;
import org.apache.commons.lang3.NotImplementedException;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.types.Decimal128;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.PrecisionModel;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.schema.document.DocumentUtil;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyFloat;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.type.entity.relational.PolyMap;
import org.polypheny.db.type.entity.spatial.GeometryTopologicalException;
import org.polypheny.db.type.entity.spatial.InvalidGeometryException;
import org.polypheny.db.type.entity.spatial.PolyGeometry;
import org.polypheny.db.type.entity.temporal.PolyBsonTemporal;
import org.polypheny.db.type.entity.temporal.PolyTimestamp;
import org.polypheny.db.util.Pair;


/**
 * Repository class, which defines different functions used, when handling the document model
 */
@Slf4j
public class MqlFunctions {

    private static final Pattern REGEX_OPTION_GROUP = Pattern.compile( "\\(\\?([idmsuxU]*)(?:-([idmsuxU]*))?([:)])" );
    private static final int MAX_CACHED_REGEX_LENGTH = 4096;
    private static final ThreadLocal<RegexPattern> LAST_REGEX = ThreadLocal.withInitial( RegexPattern::new );

    private static class RegexPattern {
        String expression;
        int flags;
        Pattern compiled;
    }


    private MqlFunctions() {
        // empty on purpose
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyValue docExprDocument( PolyValue fieldNames, PolyValue[] values ) {
        PolyDocument result = new PolyDocument();
        List<PolyString> names = fieldNames.asList();
        for ( int i = 0; i < values.length; i++ ) {
            PolyValue value = values[i];
            if ( !isUnsetValue( value ) ) {
                result.put( names.get( i ), value == null ? PolyNull.NULL : value );
            }
        }
        return result;
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyValue docExprArray( PolyValue[] values ) {
        List<PolyValue> elements = new ArrayList<>( values.length );
        for ( PolyValue value : values ) {
            elements.add( value == null || isUnsetValue( value ) ? PolyNull.NULL : value );
        }
        return PolyList.of( elements );
    }


    @SuppressWarnings("unused")
    public static PolyNumber docExprSum( PolyValue value, PolyBoolean singletonArgumentList ) {
        // A single argument can resolve to an array, regardless of how it was written.
        if ( singletonArgumentList.value && value instanceof PolyList<?> arguments && arguments.size() == 1 ) {
            value = arguments.get( 0 );
        }
        MqlNumericAccumulator accumulator = new MqlNumericAccumulator();
        if ( value instanceof PolyList<?> list && list.value != null ) {
            list.forEach( accumulator::add );
        } else {
            accumulator.add( value );
        }
        return accumulator.sum();
    }


    private static boolean isUnsetValue( PolyValue value ) {
        return value instanceof PolyDocument document && document.isUnset;
    }


    private static boolean isNullish( PolyValue value ) {
        return value == null || value.isNull() || isUnsetValue( value );
    }


    @SuppressWarnings("unused")
    public static PolyValue docAdd( PolyValue[] values ) {
        MqlNumericAccumulator total = new MqlNumericAccumulator();
        PolyValue date = null;
        for ( PolyValue value : values ) {
            if ( isNullish( value ) ) {
                return PolyNull.NULL;
            }
            if ( value instanceof PolyTimestamp || value instanceof PolyBsonTemporal temporal && !temporal.logicalTimestamp ) {
                if ( date != null ) {
                    throw new GenericRuntimeException( "$add requires numbers or a single date" );
                }
                date = value;
                total.add( PolyLong.of( temporalValue( value, false ) ) );
            } else if ( value instanceof PolyNumber && !value.isTemporal() ) {
                total.add( value );
            } else {
                throw new GenericRuntimeException( "$add requires numbers or a single date" );
            }
        }
        if ( date == null ) {
            return total.sum();
        }
        return date instanceof PolyBsonTemporal ? new PolyBsonTemporal( false, total.dateMillis() ) : PolyTimestamp.of( total.dateMillis() );
    }


    @SuppressWarnings("unused")
    public static PolyValue docDivide( PolyValue dividend, PolyValue divisor ) {
        if ( isNullish( dividend ) || isNullish( divisor ) ) {
            return PolyNull.NULL;
        }
        if ( !(dividend instanceof PolyNumber left) || !(divisor instanceof PolyNumber right) ) {
            throw new GenericRuntimeException( "$divide requires numeric operands" );
        }
        boolean decimalResult = left instanceof PolyBigDecimal || right instanceof PolyBigDecimal;
        boolean zeroDivisor = right instanceof PolyBigDecimal ? right.bigDecimalValue().signum() == 0 : right.doubleValue() == 0;
        if ( zeroDivisor ) {
            throw new GenericRuntimeException( "$divide cannot divide by zero" );
        }
        return decimalResult
                ? PolyBigDecimal.of( decimal128Operand( left ).divide( decimal128Operand( right ), MathContext.DECIMAL128 ) )
                : PolyDouble.of( left.doubleValue() / right.doubleValue() );
    }


    @SuppressWarnings("unused")
    public static PolyValue docMod( PolyValue dividend, PolyValue divisor ) {
        if ( isNullish( dividend ) || isNullish( divisor ) ) {
            return PolyNull.NULL;
        }
        if ( !(dividend instanceof PolyNumber left) || !(divisor instanceof PolyNumber right) || left.isTemporal() || right.isTemporal() ) {
            throw new GenericRuntimeException( "$mod requires numeric operands" );
        }
        if ( left instanceof PolyBigDecimal || right instanceof PolyBigDecimal ) {
            BigDecimal decimalDivisor = decimal128Operand( right );
            if ( decimalDivisor.signum() == 0 ) {
                throw new GenericRuntimeException( "$mod cannot divide by zero" );
            }
            return PolyBigDecimal.of( decimal128Operand( left ).remainder( decimalDivisor ).round( MathContext.DECIMAL128 ) );
        }
        double d = right.doubleValue();
        if ( d == 0 ) {
            throw new GenericRuntimeException( "$mod cannot divide by zero" );
        }
        // MongoDB 4.4 uses an integer remainder for an integral double divisor that fits in int32.
        if ( isBinaryFloatingPoint( left ) || isBinaryFloatingPoint( right )
                && (d != Math.rint( d ) || d < Integer.MIN_VALUE || d > Integer.MAX_VALUE) ) {
            return PolyDouble.of( left.doubleValue() % d );
        }
        return integralResult( left, right, left.longValue() % right.longValue() );
    }


    @SuppressWarnings("unused")
    public static PolyValue docPower( PolyValue base, PolyValue exponent ) {
        if ( isNullish( base ) || isNullish( exponent ) ) {
            return PolyNull.NULL;
        }
        if ( !(base instanceof PolyNumber left) || !(exponent instanceof PolyNumber right) || left.isTemporal() || right.isTemporal() ) {
            throw new GenericRuntimeException( "$pow requires numeric operands" );
        }
        double b = left.doubleValue();
        double e = right.doubleValue();
        if ( left instanceof PolyBigDecimal || right instanceof PolyBigDecimal ) {
            BigDecimal decimalBase = decimal128Operand( left );
            BigDecimal decimalExponent = decimal128Operand( right );
            if ( decimalBase.signum() == 0 && decimalExponent.signum() < 0 ) {
                throw new GenericRuntimeException( "$pow cannot raise zero to a negative exponent" );
            }
            try {
                int power = decimalExponent.intValueExact();
                if ( power >= -999_999_999 && power <= 999_999_999 ) {
                    BigDecimal result = decimalBase.pow( power, MathContext.DECIMAL128 );
                    return PolyBigDecimal.of( new Decimal128( result ).bigDecimalValue() );
                }
            } catch ( ArithmeticException | NumberFormatException ignored ) {
                // BigDecimal.pow is limited to integral powers and the result must fit Decimal128.
            }
            double result = Math.pow( b, e );
            return Double.isFinite( result ) ? PolyBigDecimal.of( result ) : PolyDouble.of( result );
        }
        if ( b == 0 && e < 0 ) {
            throw new GenericRuntimeException( "$pow cannot raise zero to a negative exponent" );
        }
        if ( isBinaryFloatingPoint( left ) || isBinaryFloatingPoint( right ) ) {
            return PolyDouble.of( Math.pow( b, e ) );
        }
        try {
            return integralResult( left, right, integralPower( left.longValue(), right.longValue() ) );
        } catch ( ArithmeticException ignored ) {
            return PolyDouble.of( Math.pow( b, e ) );
        }
    }


    private static long integralPower( long base, long exponent ) {
        if ( base == 1 || exponent == 0 ) {
            return 1;
        }
        if ( base == -1 ) {
            return (exponent & 1) == 0 ? 1 : -1;
        }
        if ( exponent < 0 ) {
            throw new ArithmeticException( "Negative exponent" );
        }
        long result = 1;
        while ( exponent > 0 ) {
            if ( (exponent & 1) != 0 ) {
                result = Math.multiplyExact( result, base );
            }
            exponent >>>= 1;
            if ( exponent != 0 ) {
                base = Math.multiplyExact( base, base );
            }
        }
        return result;
    }


    private static PolyNumber integralResult( PolyNumber left, PolyNumber right, long result ) {
        return left instanceof PolyLong || right instanceof PolyLong || result < Integer.MIN_VALUE || result > Integer.MAX_VALUE
                ? PolyLong.of( result ) : PolyInteger.of( (int) result );
    }


    private static boolean isBinaryFloatingPoint( PolyNumber number ) {
        return number instanceof PolyDouble || number instanceof PolyFloat;
    }


    private static BigDecimal decimal128Operand( PolyNumber number ) {
        // MongoDB promotes a binary floating-point operand to Decimal128 at 15 significant digits.
        return isBinaryFloatingPoint( number )
                ? new BigDecimal( number.doubleValue(), new MathContext( 15, java.math.RoundingMode.HALF_EVEN ) )
                : number.bigDecimalValue();
    }


    @SuppressWarnings("unused")
    public static PolyDouble docNumericAggregate( PolyValue value ) {
        return value instanceof PolyNumber number && !number.isNull() ? PolyDouble.of( number.doubleValue() ) : null;
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyValue docQueryValue( PolyValue input, List<PolyString> filters ) {
        if ( input == null ) {
            return null;
        }
        if ( !input.isDocument() ) {
            if ( input.isString() ) {
                input = PolyDocument.fromTypedJson( input.asString().value, PolyDocument.class );
            } else {
                return null;
            }
        }
        PolyValue temp = input;
        for ( PolyString filter : filters ) {
            temp = updatePathValue( temp, filter, true );
            if ( temp == null ) {
                return PolyDocument.ofUnset();
            }
        }

        return temp;
    }


    @SuppressWarnings("unused")
    public static PolyValue docMatchQueryValue( PolyValue input, List<PolyString> path ) {
        if ( input instanceof PolyString string && string.value != null && string.value.startsWith( "{" ) ) {
            input = PolyDocument.fromTypedJson( input.asString().value, PolyDocument.class );
        }
        int offset = 0;
        while ( offset < path.size() && input instanceof PolyDocument document ) {
            PolyString field = path.get( offset++ );
            input = document.get( field );
            if ( input == null && !document.containsKey( field ) ) {
                return PolyDocument.ofUnset();
            }
        }
        if ( offset == path.size() ) {
            return input == null ? PolyNull.NULL : input;
        }
        List<MatchPathValue> values = new ArrayList<>();
        collectMatchPath( input, path, offset, values );
        if ( values.size() == 1 && values.get( 0 ).traverseLeafArray() ) {
            return values.get( 0 ).value();
        }
        return new MatchPathValues( values );
    }


    private static void collectMatchPath( PolyValue value, List<PolyString> path, int offset, List<MatchPathValue> values ) {
        if ( offset == path.size() ) {
            values.add( new MatchPathValue( value == null ? PolyNull.NULL : value, true ) );
        } else if ( value instanceof PolyDocument document ) {
            PolyString field = path.get( offset );
            PolyValue child = document.get( field );
            if ( child != null || document.containsKey( field ) ) {
                collectMatchPath( child, path, offset + 1, values );
            } else {
                values.add( new MatchPathValue( PolyDocument.ofUnset(), true ) );
            }
        } else if ( value instanceof PolyList<?> list && list.value != null ) {
            int index = matchArrayIndex( path.get( offset ).value );
            // A numeric path can address both an array offset and a field of an element document.
            for ( int i = 0; i < list.size(); i++ ) {
                PolyValue element = list.get( i );
                if ( element instanceof PolyDocument ) {
                    collectMatchPath( element, path, offset, values );
                }
                if ( i == index ) {
                    if ( offset + 1 == path.size() ) {
                        values.add( new MatchPathValue( element, false ) );
                    } else if ( element instanceof PolyDocument || element instanceof PolyList<?> ) {
                        collectMatchPath( element, path, offset + 1, values );
                    }
                }
            }
        } else {
            values.add( new MatchPathValue( PolyDocument.ofUnset(), true ) );
        }
    }


    private static int matchArrayIndex( String name ) {
        if ( name.isEmpty() || (name.length() > 1 && name.charAt( 0 ) == '0') ) {
            return -1;
        }
        int result = 0;
        for ( int i = 0; i < name.length(); i++ ) {
            int digit = name.charAt( i ) - '0';
            if ( digit < 0 || digit > 9 ) {
                return -1;
            }
            result = result > (Integer.MAX_VALUE - digit) / 10 ? Integer.MAX_VALUE : result * 10 + digit;
        }
        return result;
    }


    private record MatchPathValue( PolyValue value, boolean traverseLeafArray ) {

    }


    // This value exists only inside a selector expression. A list of matches is not itself a BSON array.
    private static final class MatchPathValues extends PolyDocument {

        private final List<MatchPathValue> values;


        private MatchPathValues( List<MatchPathValue> values ) {
            this.values = values;
        }

    }


    private static boolean anyMatchPathValue( PolyValue value, BiPredicate<PolyValue, Boolean> predicate ) {
        return value instanceof MatchPathValues matches
                ? matches.values.stream().anyMatch( found -> predicate.test( found.value(), found.traverseLeafArray() ) )
                : predicate.test( value, true );
    }


    private static boolean anyMatchPathValue( PolyValue value, Predicate<PolyValue> predicate ) {
        return anyMatchPathValue( value, ( found, traverse ) -> predicate.test( found ) );
    }


    public static boolean isObjectElemMatch( String bsonSelector ) {
        BsonDocument selector = BsonDocument.parse( bsonSelector );
        if ( selector.isEmpty() ) {
            return true;
        }
        String firstKey = selector.getFirstKey();
        return !firstKey.startsWith( "$" ) || switch ( firstKey ) {
            case "$and", "$or", "$nor", "$expr", "$where", "$text", "$jsonSchema" -> true;
            default -> false;
        };
    }


    @SuppressWarnings("unused")
    public static PolyBoolean docElemMatch( PolyValue input, Function1<PolyValue, Boolean> predicate, boolean objectForm ) {
        return PolyBoolean.of( anyMatchPathValue( input, value ->
                value instanceof PolyList<?> list && list.value != null
                        && list.stream().anyMatch( element -> matchesArrayElement( element, predicate, objectForm ) ) ) );
    }


    private static boolean matchesArrayElement( PolyValue element, Function1<PolyValue, Boolean> predicate, boolean objectForm ) {
        if ( !objectForm || element instanceof PolyDocument ) {
            return Boolean.TRUE.equals( predicate.apply( element ) );
        }
        if ( element instanceof PolyList<?> list && list.value != null ) {
            // BSON represents an array element as a document with numeric names for an object selector.
            PolyDocument indexed = new PolyDocument();
            for ( int i = 0; i < list.size(); i++ ) {
                indexed.put( PolyString.of( Integer.toString( i ) ), list.get( i ) );
            }
            return Boolean.TRUE.equals( predicate.apply( indexed ) );
        }
        return false;
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyValue docExprQueryValue( PolyValue input, List<PolyString> fields ) {
        if ( input != null && input.isString() ) {
            input = PolyValue.fromTypedJson( input.asString().value, PolyValue.class );
        }
        return docExprQueryValue( input, fields, 0 );
    }


    private static PolyValue docExprQueryValue( PolyValue value, List<PolyString> fields, int offset ) {
        if ( value == null ) {
            return PolyDocument.ofUnset();
        }
        if ( offset == fields.size() ) {
            return value;
        }
        if ( value instanceof PolyDocument document ) {
            return docExprQueryValue( document.get( fields.get( offset ) ), fields, offset + 1 );
        }
        if ( value instanceof PolyList<?> list && list.value != null ) {
            // Aggregation evaluates the remaining path on each document in the array.
            // Missing values are omitted, and arrays returned by a document remain nested.
            List<PolyValue> values = new ArrayList<>();
            for ( PolyValue element : list ) {
                if ( element instanceof PolyDocument ) {
                    PolyValue result = docExprQueryValue( element, fields, offset );
                    if ( !isUnsetValue( result ) ) {
                        values.add( result );
                    }
                }
            }
            return PolyList.of( values );
        }
        return PolyDocument.ofUnset();
    }


    /**
     * Adds a new field to an existing object
     *
     * @param input the document, to which the new field is added
     * @param name the name of the added field
     * @param object th field value, which is added
     * @return the new object, with the value included
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyValue docAddFields( PolyValue input, List<PolyString> name, PolyValue object ) {
        return addProjectionField( input, name, 0, object );
    }


    private static PolyValue addProjectionField( PolyValue input, List<PolyString> path, int index, PolyValue value ) {
        if ( input instanceof PolyList<?> list && list.value != null ) {
            return PolyList.of( list.stream().map( element -> addProjectionField( element, path, index, value ) ).toList() );
        }
        boolean remove = isUnsetValue( value );
        PolyDocument document = input instanceof PolyDocument doc ? new PolyDocument( doc ) : new PolyDocument();
        PolyString field = path.get( index );
        if ( index == path.size() - 1 ) {
            if ( remove ) {
                document.remove( field );
            } else {
                document.put( field, value == null ? PolyNull.NULL : value );
            }
        } else {
            PolyValue child = addProjectionField( document.get( field ), path, index + 1, value );
            if ( child != null ) {
                document.put( field, child );
            }
        }
        return document;
    }


    /**
     * Tries to add the provided value to an array/list,
     * if the object is not in such a form it fails
     *
     * @param input the object, which should be of list/array form
     * @param value the object, which is added.
     * @return a new list, which included the new value
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyValue docAddToSet( PolyValue input, PolyValue values ) {
        if ( input != null && !isUnsetValue( input ) && !(input instanceof PolyList<?>) ) {
            throw new GenericRuntimeException( "AddToSet can only be applied to arrays" );
        }
        List<PolyValue> items = input instanceof PolyList<?> list ? new ArrayList<>( list ) : new ArrayList<>();
        for ( PolyValue item : values.asList() ) {
            if ( items.stream().noneMatch( element -> wholeValueEquals( element, item ) ) ) {
                items.add( item );
            }
        }
        return PolyList.of( items );
    }


    /**
     * Compares a specified entry in the document with the provided comparator
     * and replaces it with the smaller value
     *
     * @param input the document/object, which entry is compared and replaced
     * @param comparator the value, which is compared with
     * @return a new document/object, which holds the minimal value
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyValue docUpdateMin( PolyValue input, PolyValue comparator ) {
        return input == null || isUnsetValue( input ) || compareBsonValues( input, comparator ) > 0 ? comparator : input;
    }


    /**
     * Compares a specified entry in the document with the provided comparator
     * and replaces it with the bigger value
     *
     * @param input the document/object, which entry is compared and replaced
     * @param comparator the value, which is compared with
     * @return a new document/object, which holds the maximal value
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyValue docUpdateMax( PolyValue input, PolyValue comparator ) {
        return input == null || isUnsetValue( input ) || compareBsonValues( input, comparator ) < 0 ? comparator : input;
    }


    public static PolyValue docUpdateInc( PolyValue input, PolyValue increment ) {
        if ( input == null || isUnsetValue( input ) ) {
            return increment;
        }
        if ( !(input instanceof PolyNumber) || input.isNull() ) {
            throw new GenericRuntimeException( "$inc requires a numeric field" );
        }
        MqlNumericAccumulator sum = new MqlNumericAccumulator();
        sum.add( input );
        sum.add( increment );
        PolyNumber result = sum.sum();
        if ( result instanceof PolyDouble && (input instanceof PolyInteger || input instanceof PolyLong)
                && (increment instanceof PolyInteger || increment instanceof PolyLong) ) {
            return PolyBigDecimal.of( input.asNumber().bigDecimalValue().add( increment.asNumber().bigDecimalValue() ) );
        }
        return result;
    }


    @SuppressWarnings("unused")
    public static PolyValue docUpdateMul( PolyValue input, PolyValue multiplier ) {
        if ( input == null || isUnsetValue( input ) ) {
            return switch ( multiplier.getType() ) {
                case DECIMAL -> PolyBigDecimal.of( BigDecimal.ZERO );
                case DOUBLE, FLOAT, REAL -> PolyDouble.of( 0 );
                case BIGINT -> PolyLong.of( 0 );
                default -> PolyInteger.of( 0 );
            };
        }
        if ( !(input instanceof PolyNumber) || input.isNull() ) {
            throw new GenericRuntimeException( "$mul requires a numeric field" );
        }
        PolyNumber result = multiply( input, multiplier );
        if ( result instanceof PolyDouble && (input instanceof PolyInteger || input instanceof PolyLong)
                && (multiplier instanceof PolyInteger || multiplier instanceof PolyLong) ) {
            return PolyBigDecimal.of( input.asNumber().bigDecimalValue().multiply( multiplier.asNumber().bigDecimalValue(), MathContext.DECIMAL128 ) );
        }
        return result;
    }


    /**
     * Update method, which deletes the provided name
     *
     * @param input the full object/document, from which the values are removed
     * @param names the name in a list form <pre>key1.key2.key3 {@code ->} [key1,key2,key3]</pre>
     * @return the object/document, without the filtered name
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyValue docRemove( PolyValue input, List<List<PolyString>> names ) {
        PolyDocument doc = input.asDocument();
        for ( List<PolyString> path : names ) {
            removeValue( doc, path, true );
        }
        return input;
    }


    private static PolyValue removeValue( PolyDocument doc, List<PolyString> path, boolean allowArray ) {
        PolyValue parent = doc;
        for ( int i = 0; i < path.size() - 1; i++ ) {
            if ( !allowArray && parent instanceof PolyList<?> ) {
                throw new GenericRuntimeException( "$rename cannot rename a field in an array" );
            }
            parent = updatePathValue( parent, path.get( i ), allowArray );
        }
        if ( !allowArray && parent instanceof PolyList<?> ) {
            throw new GenericRuntimeException( "$rename cannot rename a field in an array" );
        }
        PolyString name = path.get( path.size() - 1 );
        if ( parent instanceof PolyDocument document ) {
            return document.remove( name );
        }
        int index = DocumentUtil.updateArrayPosition( name.value );
        if ( allowArray && parent instanceof PolyList<?> list && index >= 0 && index < list.size() ) {
            return list.<PolyValue>asList().set( index, PolyNull.NULL );
        }
        return null;
    }


    private static PolyValue updatePathValue( PolyValue parent, PolyString field, boolean allowArray ) {
        if ( parent instanceof PolyDocument document ) {
            return document.get( field );
        }
        int index = DocumentUtil.updateArrayPosition( field.value );
        if ( allowArray && parent instanceof PolyList<?> list && index >= 0 && index < list.size() ) {
            return list.get( index );
        }
        return null;
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyDocument docUpdateReplace( PolyValue input, List<PolyString> names, List<PolyValue> values ) {
        if ( !input.isDocument() ) {
            return new PolyDocument();
        }
        for ( Pair<PolyString, PolyValue> pair : Pair.zip( names, values ) ) {
            updateValue( pair.right, input.asDocument(), Arrays.stream( pair.left.value.split( "\\." ) ).map( PolyString::of ).toList(), true );
        }

        return input.asDocument();
    }


    private static void updateValue( PolyValue value, PolyValue parent, List<PolyString> path, boolean allowArray ) {
        for ( int i = 0; i < path.size(); i++ ) {
            PolyString name = path.get( i );
            boolean last = i == path.size() - 1;
            if ( allowArray && name.value.equals( "$[]" ) ) {
                if ( !(parent instanceof PolyList<?> array) ) {
                    throw new GenericRuntimeException( "$[] requires an array to update" );
                }
                List<PolyValue> elements = array.asList();
                if ( last ) {
                    Collections.fill( elements, value );
                } else {
                    List<PolyString> childPath = path.subList( i + 1, path.size() );
                    elements.forEach( element -> updateValue( value, element, childPath, true ) );
                }
                return;
            }
            if ( parent instanceof PolyDocument doc ) {
                if ( last ) {
                    doc.put( name, value );
                } else {
                    parent = doc.computeIfAbsent( name, key -> new PolyDocument() );
                }
                continue;
            }
            int index = DocumentUtil.updateArrayPosition( name.value );
            if ( !allowArray || !(parent instanceof PolyList<?> array) || index < 0 || index > 1_500_000 ) {
                throw new GenericRuntimeException( "Cannot update a field of a non-document value: " + name.value );
            }
            List<PolyValue> list = array.asList();
            boolean missing = index >= list.size();
            if ( missing ) {
                list.addAll( Collections.nCopies( index + 1 - list.size(), PolyNull.NULL ) );
            }
            if ( last ) {
                list.set( index, value );
            } else {
                if ( missing ) {
                    list.set( index, new PolyDocument() );
                }
                parent = list.get( index );
            }
        }
    }


    @SuppressWarnings("unused")
    public static PolyValue projectExcludes( PolyValue input, List<List<PolyString>> paths ) {
        PolyValue projected = input;
        for ( List<PolyString> path : paths ) {
            if ( projected instanceof PolyDocument document && path.size() == 1 ) {
                PolyString field = path.get( 0 );
                if ( projected == input ) {
                    if ( !document.containsKey( field ) ) {
                        continue;
                    }
                    document = new PolyDocument( document );
                    projected = document;
                }
                document.remove( field );
            } else {
                projected = excludeProjectionField( projected, path, 0 );
            }
        }
        return projected;
    }


    private static PolyValue excludeProjectionField( PolyValue input, List<PolyString> path, int offset ) {
        if ( input instanceof PolyList<?> list && list.value != null ) {
            return PolyList.of( list.stream().map( element -> excludeProjectionField( element, path, offset ) ).toList() );
        }
        if ( !(input instanceof PolyDocument document) ) {
            return input;
        }
        PolyString field = path.get( offset );
        if ( !document.containsKey( field ) ) {
            return input;
        }
        PolyDocument projected = new PolyDocument( document );
        if ( offset + 1 == path.size() ) {
            projected.remove( field );
        } else {
            projected.put( field, excludeProjectionField( document.get( field ), path, offset + 1 ) );
        }
        return projected;
    }


    @SuppressWarnings("unused")
    public static PolyDocument projectIncludes( PolyValue input, List<List<PolyString>> paths ) {
        IncludedField root = new IncludedField();
        for ( List<PolyString> path : paths ) {
            IncludedField field = root.children.computeIfAbsent( path.get( 0 ).value, key -> new IncludedField() );
            for ( int depth = 1; depth < path.size(); depth++ ) {
                field = field.children.computeIfAbsent( path.get( depth ).value, key -> new IncludedField() );
            }
            field.retain = true;
        }
        return projectMatchingFields( input, root ).asDocument();
    }


    private static class IncludedField {
        private final Map<String, IncludedField> children = new HashMap<>();
        private boolean retain;
    }


    private static PolyValue projectMatchingFields( PolyValue value, IncludedField included ) {
        if ( value instanceof PolyList<?> list && list.value != null ) {
            List<PolyValue> elements = new ArrayList<>();
            for ( PolyValue element : list ) {
                if ( element instanceof PolyDocument || element instanceof PolyList<?> ) {
                    elements.add( projectMatchingFields( element, included ) );
                }
            }
            return PolyList.of( elements );
        }

        Map<PolyString, PolyValue> result = new LinkedHashMap<>();
        if ( value instanceof PolyDocument document ) {
            for ( Entry<PolyString, PolyValue> entry : document.entrySet() ) {
                PolyString field = entry.getKey();
                IncludedField matching = field == null ? null : included.children.get( field.value );
                if ( matching == null ) {
                    continue;
                }
                PolyValue fieldValue = entry.getValue();
                if ( matching.retain ) {
                    result.put( field, fieldValue );
                } else if ( fieldValue instanceof PolyDocument || fieldValue instanceof PolyList<?> ) {
                    result.put( field, projectMatchingFields( fieldValue, matching ) );
                }
            }
        }
        return PolyDocument.ofDocument( result );
    }


    @SuppressWarnings("unused")
    public static PolyDocument projectFields( PolyValue input, List<List<PolyString>> retained, List<List<PolyString>> computed, PolyValue... values ) {
        List<ProjectionField> fields = new ArrayList<>();
        retained.forEach( path -> fields.add( new ProjectionField( path, null, false ) ) );
        for ( int i = 0; i < computed.size(); i++ ) {
            PolyValue value = values[i] == null ? PolyNull.NULL : values[i];
            fields.add( new ProjectionField( computed.get( i ), value, true ) );
        }
        return projectFields( input, fields, 0 ).asDocument();
    }


    private static PolyValue projectFields( PolyValue input, List<ProjectionField> fields, int depth ) {
        boolean hasComputed = fields.stream().anyMatch( ProjectionField::computed );
        if ( input instanceof PolyList<?> list && list.value != null ) {
            return PolyList.copyOf( list.stream()
                    .filter( element -> hasComputed || element instanceof PolyDocument || element instanceof PolyList<?> )
                    .map( element -> projectFields( element, fields, depth ) )
                    .toList() );
        }

        Map<PolyString, List<ProjectionField>> byName = new LinkedHashMap<>();
        for ( ProjectionField field : fields ) {
            byName.computeIfAbsent( field.path().get( depth ), name -> new ArrayList<>() ).add( field );
        }
        Map<PolyString, PolyValue> projected = new LinkedHashMap<>();
        if ( input instanceof PolyDocument doc ) {
            for ( Entry<PolyString, PolyValue> entry : doc.entrySet() ) {
                List<ProjectionField> paths = byName.get( entry.getKey() );
                if ( paths != null && paths.stream().anyMatch( field -> !field.computed() ) ) {
                    projectField( projected, entry.getKey(), entry.getValue(), paths, depth );
                    byName.remove( entry.getKey() );
                }
            }
        }
        for ( Entry<PolyString, List<ProjectionField>> entry : byName.entrySet() ) {
            PolyValue source = input instanceof PolyDocument doc ? doc.get( entry.getKey() ) : null;
            projectField( projected, entry.getKey(), source, entry.getValue(), depth );
        }
        return PolyDocument.ofDocument( projected );
    }


    private static void projectField( Map<PolyString, PolyValue> projected, PolyString name, PolyValue input, List<ProjectionField> fields, int depth ) {
        ProjectionField exact = fields.stream().filter( field -> field.path().size() == depth + 1 ).findFirst().orElse( null );
        if ( exact != null ) {
            PolyValue value = exact.computed() ? exact.value() : input;
            if ( value != null && !isUnsetValue( value ) ) {
                projected.put( name, value );
            }
        } else if ( input instanceof PolyDocument || input instanceof PolyList<?> || fields.stream().anyMatch( ProjectionField::computed ) ) {
            projected.put( name, projectFields( input, fields, depth + 1 ) );
        }
    }


    private record ProjectionField( List<PolyString> path, PolyValue value, boolean computed ) {

    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyValue docUpdateRename( PolyValue input, List<List<PolyString>> fields, List<List<PolyString>> newNames ) {
        PolyDocument doc = input.asDocument();
        for ( Pair<List<PolyString>, List<PolyString>> rename : Pair.zip( fields, newNames ) ) {
            PolyValue value = removeValue( doc, rename.left, false );
            if ( value != null ) {
                updateValue( value, doc, rename.right, false );
            }
        }
        return doc;
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyDocument replaceRoot( PolyValue doc ) {
        if ( !doc.isDocument() ) {
            throw new GenericRuntimeException( "Can only be replaced by document" );
        }
        return doc.asDocument();
    }


    /**
     * Tests if the provided object/document belongs to one of the provided types
     *
     * @param input the object/document, which is tested
     * @param typeNumbers the types as numbers, which return true if matched
     * @return if the object/type is of one of the provided types
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docTypeMatch( PolyValue input, List<PolyInteger> typeNumbers ) {

        return PolyBoolean.of( anyMatchPathValue( input, ( value, traverse ) ->
                matchesType( value, typeNumbers )
                        || (traverse && value instanceof PolyList<?> list && list.value != null
                        && list.stream().anyMatch( element -> matchesType( element, typeNumbers ) )) ) );
    }


    private static boolean matchesType( PolyValue value, List<PolyInteger> typeNumbers ) {
        if ( value == null || isUnsetValue( value ) ) {
            return false;
        }
        return typeNumbers.stream().mapToInt( PolyInteger::intValue ).anyMatch( type -> {
            if ( type == 10 ) {
                return value.isNull();
            }
            if ( value instanceof PolyBsonTemporal temporal ) {
                return type == (temporal.logicalTimestamp ? 17 : 9);
            }
            Class<?> valueClass = DocumentUtil.getBsonClass( type ).right;
            return !value.isNull() && valueClass != null && valueClass.isInstance( value );
        } );
    }


    /**
     * Tests if the object/document matches the provided regex
     *
     * @param input the object/document
     * @param regex the regex to match
     * @param isInsensitive if the matching should be case-insensitive
     * @param isMultiline if multiple lines should be considered
     * @param doesIgnoreWhitespace if whitespace should be ignored
     * @param allowsDot if the dot metacharacter matches line terminators
     * @return if the provided object/document conforms to the regex
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docRegexMatch( PolyValue input, PolyString regex, PolyBoolean isInsensitive, PolyBoolean isMultiline, PolyBoolean doesIgnoreWhitespace, PolyBoolean allowsDot ) {
        int flags = Pattern.UNIX_LINES;
        if ( isInsensitive.value ) {
            flags |= Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE;
        }
        if ( isMultiline.value ) {
            flags |= Pattern.MULTILINE;
        }
        if ( allowsDot.value ) {
            flags |= Pattern.DOTALL;
        }

        boolean extended = doesIgnoreWhitespace.value;
        if ( extended ) {
            flags |= Pattern.COMMENTS;
        }
        Pattern pattern = regexPattern( regex.value, flags );
        return PolyBoolean.of( anyMatchPathValue( input, ( value, traverse ) ->
                matchesRegex( value, pattern )
                        || (traverse && value instanceof PolyList<?> list && list.value != null
                        && list.stream().anyMatch( element -> matchesRegex( element, pattern ) )) ) );
    }


    private static Pattern regexPattern( String expression, int flags ) {
        boolean extended = (flags & Pattern.COMMENTS) != 0;
        if ( expression.length() > MAX_CACHED_REGEX_LENGTH ) {
            return Pattern.compile( protectRegexClassLiterals( expression, extended ), flags );
        }
        RegexPattern last = LAST_REGEX.get();
        if ( flags != last.flags || !expression.equals( last.expression ) ) {
            last.compiled = Pattern.compile( protectRegexClassLiterals( expression, extended ), flags );
            last.expression = expression;
            last.flags = flags;
        }
        return last.compiled;
    }


    private static String protectRegexClassLiterals( String pattern, boolean extended ) {
        if ( !extended && !pattern.contains( "(?" ) && !pattern.contains( "&&" ) ) {
            return pattern;
        }
        Matcher optionGroup = REGEX_OPTION_GROUP.matcher( pattern );
        ArrayDeque<Boolean> modes = new ArrayDeque<>();
        StringBuilder result = new StringBuilder( pattern.length() );
        int firstClassCharacter = -1;
        boolean quoted = false;
        for ( int i = 0; i < pattern.length(); i++ ) {
            char c = pattern.charAt( i );
            if ( c == '\\' && i + 1 < pattern.length() ) {
                char escaped = pattern.charAt( ++i );
                result.append( c ).append( escaped );
                if ( !quoted && escaped == 'Q' ) {
                    quoted = true;
                } else if ( quoted && escaped == 'E' ) {
                    quoted = false;
                }
                continue;
            }
            if ( quoted ) {
                result.append( c );
                continue;
            }
            if ( firstClassCharacter >= 0 ) {
                // Java COMMENTS applies inside a class, where MongoDB extended mode treats these as literals.
                if ( c == ']' && i > firstClassCharacter ) {
                    firstClassCharacter = -1;
                } else if ( c == '&' || (extended && "# \t\n\r\f\u000b".indexOf( c ) >= 0) ) {
                    // MongoDB character classes treat ampersands literally rather than as an intersection.
                    result.append( '\\' );
                }
            } else if ( c == '[' ) {
                firstClassCharacter = i + 1;
                if ( firstClassCharacter < pattern.length() && pattern.charAt( firstClassCharacter ) == '^' ) {
                    firstClassCharacter++;
                }
            } else if ( c == '#' && extended ) {
                int endOfComment = pattern.indexOf( '\n', i + 1 );
                if ( endOfComment < 0 ) {
                    result.append( pattern, i, pattern.length() );
                    break;
                }
                result.append( pattern, i, endOfComment + 1 );
                i = endOfComment;
                continue;
            } else if ( c == '(' ) {
                if ( optionGroup.region( i, pattern.length() ).lookingAt() ) {
                    if ( optionGroup.group( 3 ).equals( ":" ) ) {
                        modes.push( extended );
                    }
                    extended = (extended || optionGroup.group( 1 ).contains( "x" ))
                            && (optionGroup.group( 2 ) == null || !optionGroup.group( 2 ).contains( "x" ));
                    result.append( pattern, i, optionGroup.end() );
                    i = optionGroup.end() - 1;
                    continue;
                }
                modes.push( extended );
            } else if ( c == ')' && !modes.isEmpty() ) {
                extended = modes.pop();
            }
            result.append( c );
        }
        return result.toString();
    }


    private static boolean matchesRegex( PolyValue value, Pattern pattern ) {
        return value instanceof PolyString string && string.value != null && pattern.matcher( string.value ).find();
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docJsonMatch( PolyValue input, String json ) {
        // TODO use schema validator library
        throw new GenericRuntimeException( "NOT IMPLEMENTED" );
    }


    /**
     * Retrieves and transforms an array from the provided object/document
     *
     * @param input the unparsed and typed array
     * @return the array
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyList<PolyValue> docGetArray( PolyValue input ) {
        if ( input.isList() ) {
            return input.asList();
        }
        return PolyList.of();
    }


    @SuppressWarnings("unused")
    public static PolyValue docItem( PolyValue input, PolyValue index ) {
        if ( input == null || input.isNull() || isUnsetValue( input ) || index == null || index.isNull() || isUnsetValue( index ) ) {
            return PolyNull.NULL;
        }
        if ( !(input instanceof PolyList<?> list) ) {
            throw new GenericRuntimeException( "$arrayElemAt requires an array as its first operand" );
        }
        if ( !(index instanceof PolyNumber number) ) {
            throw new GenericRuntimeException( "$arrayElemAt requires an integer index" );
        }
        int position;
        try {
            position = number.bigDecimalValue().intValueExact();
        } catch ( ArithmeticException | NumberFormatException e ) {
            throw new GenericRuntimeException( "$arrayElemAt requires a 32-bit integer index", e );
        }
        if ( position < 0 ) {
            position += list.size();
        }
        return position >= 0 && position < list.size() ? list.get( position ) : PolyDocument.ofUnset();
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyDocument mergeDocument( PolyValue value, List<PolyList<PolyString>> names, PolyValue... documents ) {
        assert names.size() == documents.length;
        Map<PolyString, PolyValue> doc = new HashMap<>();
        addFieldsToDoc( doc, names, documents );
        return PolyDocument.ofDocument( doc );
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyDocument mergeDocumentAdd( PolyValue value, List<PolyList<PolyString>> names, PolyValue... documents ) {
        assert names.size() == documents.length;
        for ( int i = 0; i < documents.length; i++ ) {
            value = addProjectionField( value, names.get( i ), 0, documents[i] );
        }
        return value.asDocument();
    }


    private static void addFieldsToDoc( Map<PolyString, PolyValue> doc, List<PolyList<PolyString>> names, PolyValue... documents ) {
        Iterator<PolyString> iter;
        Map<PolyString, PolyValue> temp;
        for ( int i = 0; i < documents.length; i++ ) {
            if ( documents[i].isDocument() && documents[i].asDocument().isUnset ) {
                continue;
            }
            iter = names.get( i ).iterator();
            temp = doc;
            while ( iter.hasNext() ) {
                PolyString name = iter.next();
                if ( iter.hasNext() ) {
                    // we are not yet at the end, need next document
                    if ( !temp.containsKey( name ) ) {
                        temp.put( name, PolyDocument.ofDocument( Map.of() ) );
                    }
                    temp = temp.get( name ).asDocument();
                } else {
                    // we are at the end and place value
                    temp.put( name, documents[i] );
                }
            }

        }
    }


    /**
     * If the provided object/document is of type array and matches the specified size
     *
     * @param input the unparsed object/document
     * @param size the size to compare
     * @return if the size matches
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docSizeMatch( PolyValue input, PolyValue size ) {
        if ( !size.isNumber() ) {
            return PolyBoolean.FALSE;
        }
        int expectedSize = size.asNumber().intValue();
        return PolyBoolean.of( anyMatchPathValue( input,
                value -> value instanceof PolyList<?> list && list.value != null && list.size() == expectedSize ) );
    }


    /**
     * Special equal operation, which conforms the MongoQl standard.
     * As it is able to deal with null values and matches values compared to arrays correctly
     *
     * @param b0 the left element
     * @param b1 the right element
     * @return if the elements are equal
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docEq( PolyValue b0, PolyValue b1 ) {
        return PolyBoolean.of( anyMatchPathValue( b0, ( value, traverse ) -> {
            if ( isUnsetValue( value ) && (b1 == null || b1.isNull()) ) {
                return true;
            }
            return wholeValueEquals( value, b1 )
                    || (traverse && value instanceof PolyList<?> list && list.value != null
                    && list.stream().anyMatch( element -> wholeValueEquals( element, b1 ) ));
        } ) );
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docNe( PolyValue left, PolyValue right ) {
        return PolyBoolean.of( !docEq( left, right ).value );
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docExprEq( PolyValue left, PolyValue right ) {
        return PolyBoolean.of( wholeValueEquals( left, right ) );
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docExprNe( PolyValue left, PolyValue right ) {
        return PolyBoolean.of( !wholeValueEquals( left, right ) );
    }


    private static boolean wholeValueEquals( PolyValue left, PolyValue right ) {
        boolean leftNull = left == null || left.isNull();
        boolean rightNull = right == null || right.isNull();
        if ( leftNull || rightNull ) {
            return leftNull == rightNull;
        }
        if ( left instanceof PolyNumber l && right instanceof PolyNumber r ) {
            Object leftValue = l.toJava();
            Object rightValue = r.toJava();
            if ( leftValue == null || rightValue == null ) {
                return leftValue == rightValue;
            }
            return compareNumericValues( l, r ) == 0;
        }
        if ( left instanceof PolyList<?> l && right instanceof PolyList<?> r ) {
            if ( l.value == null || r.value == null ) {
                return l.value == r.value;
            }
            return l.size() == r.size()
                    && Pair.zip( l.value, r.value ).stream().allMatch( pair -> wholeValueEquals( pair.left, pair.right ) );
        }
        if ( left instanceof PolyDocument l && right instanceof PolyDocument r ) {
            if ( l.isUnset != r.isUnset || l.size() != r.size() ) {
                return false;
            }
            Iterator<Entry<PolyString, PolyValue>> rightEntries = r.entrySet().iterator();
            for ( Entry<PolyString, PolyValue> leftEntry : l.entrySet() ) {
                Entry<PolyString, PolyValue> rightEntry = rightEntries.next();
                if ( !Objects.equals( leftEntry.getKey(), rightEntry.getKey() )
                        || !wholeValueEquals( leftEntry.getValue(), rightEntry.getValue() ) ) {
                    return false;
                }
            }
            return true;
        }
        if ( left instanceof PolyMap<?, ?> l && right instanceof PolyMap<?, ?> r && left.isSameType( right ) ) {
            return l.keySet().equals( r.keySet() )
                    && l.entrySet().stream().allMatch( entry -> wholeValueEquals( entry.getValue(), r.get( entry.getKey() ) ) );
        }
        return left.compareTo( right ) == 0;
    }


    private static int compareNumericValues( PolyNumber left, PolyNumber right ) {
        boolean leftApproximate = PolyType.APPROX_TYPES.contains( left.getType() );
        boolean rightApproximate = PolyType.APPROX_TYPES.contains( right.getType() );
        if ( leftApproximate && rightApproximate ) {
            double leftValue = left.doubleValue();
            double rightValue = right.doubleValue();
            return leftValue == rightValue ? 0 : Double.compare( leftValue, rightValue );
        }
        if ( leftApproximate ) {
            return compareDoubleWithExact( left.doubleValue(), right.bigDecimalValue() );
        }
        if ( rightApproximate ) {
            return -compareDoubleWithExact( right.doubleValue(), left.bigDecimalValue() );
        }
        return left.bigDecimalValue().compareTo( right.bigDecimalValue() );
    }


    private static int compareDoubleWithExact( double number, BigDecimal exact ) {
        if ( !Double.isFinite( number ) ) {
            return number == Double.POSITIVE_INFINITY ? 1 : -1;
        }
        // Compare the represented IEEE 754 value at full precision.
        return new BigDecimal( number ).compareTo( exact );
    }


    /**
     * Special greater operation, which conforms the MongoQl standard.
     * As it is able to deal with null values and matches values compared to arrays correctly
     *
     * @param b0 the left element
     * @param b1 the right element
     * @return if the left element is smaller than the right
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docGt( PolyValue b0, PolyValue b1 ) {
        return compareField( b0, b1, cmp -> cmp > 0 );
    }


    /**
     * Special greater than operation, which conforms the MongoQl standard.
     * As it is able to deal with null values and matches values compared to arrays correctly
     *
     * @param b0 the left element
     * @param b1 the right element
     * @return if the left element is smaller equal than the right
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docGte( PolyValue b0, PolyValue b1 ) {
        return compareField( b0, b1, cmp -> cmp >= 0 );
    }


    @SuppressWarnings("unused")
    public static PolyValue notUnset( PolyValue value ) {
        if ( value.isDocument() && value.asDocument().isEmpty() ) {
            return PolyNull.NULL;
        }
        return value;
    }


    /**
     * Special less than operation, which conforms the MongoQl standard.
     * As it is able to deal with null values and matches values compared to arrays correctly
     *
     * @param b0 the left element
     * @param b1 the right element
     * @return if the left element is bigger than the right
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docLt( PolyValue b0, PolyValue b1 ) {
        return compareField( b0, b1, cmp -> cmp < 0 );
    }


    /**
     * Special less than equal operation, which conforms the MongoQl standard.
     * As it is able to deal with null values and matches values compared to arrays correctly
     *
     * @param b0 the left element
     * @param b1 the right element
     * @return if the left element is bigger equal than the right
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docLte( PolyValue b0, PolyValue b1 ) {
        return compareField( b0, b1, cmp -> cmp <= 0 );
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docExprLt( PolyValue left, PolyValue right ) {
        return PolyBoolean.of( compareBsonValues( left, right ) < 0 );
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docExprLte( PolyValue left, PolyValue right ) {
        return PolyBoolean.of( compareBsonValues( left, right ) <= 0 );
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docExprGt( PolyValue left, PolyValue right ) {
        return PolyBoolean.of( compareBsonValues( left, right ) > 0 );
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docExprGte( PolyValue left, PolyValue right ) {
        return PolyBoolean.of( compareBsonValues( left, right ) >= 0 );
    }


    public static Comparator<PolyValue> sortComparator( boolean descending ) {
        Comparator<PolyValue> comparator = ( left, right ) -> compareSortKeys( left, right, descending );
        return descending ? comparator.reversed() : comparator;
    }


    public static int compareSortKeys( PolyValue left, PolyValue right, boolean descending ) {
        if ( left instanceof CompoundSortValue a && right instanceof CompoundSortValue b ) {
            return compareSortTuples( a.keys, b.keys, a.descending );
        }
        return compareSortKeys( sortKey( left, descending ), sortKey( right, descending ) );
    }


    private static int compareSortKeys( BsonSortKey left, BsonSortKey right ) {
        // Empty terminal arrays sort before null. An empty array selected from a nonempty array is a BSON array.
        return left.emptyArray() || right.emptyArray()
                ? Boolean.compare( right.emptyArray(), left.emptyArray() )
                : compareBsonValues( left.value(), right.value() );
    }


    @SuppressWarnings("unused")
    public static PolyValue docCompoundSortKey( PolyValue id, PolyValue data, List<PolyString> paths, List<PolyBoolean> descending ) {
        PolyValue document = decodeSortInput( data );
        PolyValue identifier = decodeSortInput( id );
        List<SortKeyPath> sortPaths = paths.stream().map( key -> {
            List<PolyString> path = Arrays.stream( key.value.split( "\\." ) ).map( PolyString::of ).toList();
            return DocumentType.DOCUMENT_ID.equals( path.get( 0 ).value )
                    ? new SortKeyPath( identifier, path, 1, null )
                    : new SortKeyPath( document, path, 0, null );
        } ).toList();
        return new CompoundSortValue( compoundSortKeys( sortPaths, descending ), descending );
    }


    private static List<BsonSortKey> compoundSortKeys( List<SortKeyPath> paths, List<PolyBoolean> descending ) {
        List<SortKeyPath> candidates = paths.stream().map( SortKeyPath::advance ).toList();
        PolyList<?> array = null;
        for ( SortKeyPath candidate : candidates ) {
            PolyList<?> nextArray = candidate.array();
            if ( nextArray != null && array != null && nextArray != array ) {
                throw new GenericRuntimeException( "Cannot sort with keys that are parallel arrays" );
            }
            if ( nextArray != null ) {
                array = nextArray;
            }
        }
        if ( array == null ) {
            return candidates.stream().map( SortKeyPath::sortValue ).toList();
        }

        PolyList<?> expandedArray = array;
        // Positional paths use the same fixed element for each candidate tuple, but their array still counts above.
        List<SortKeyPath> positional = candidates.stream().map( candidate ->
                candidate.array() == expandedArray ? candidate.selectPosition( expandedArray ) : candidate ).toList();
        if ( positional.stream().noneMatch( candidate -> candidate.array() == expandedArray ) ) {
            return compoundSortKeys( positional, descending );
        }

        // The remaining paths evaluate all fields through the same element of a shared array.
        List<BsonSortKey> best = null;
        Iterable<? extends PolyValue> elements = array.isEmpty() ? List.of( PolyNull.NULL ) : array;
        for ( PolyValue element : elements ) {
            List<SortKeyPath> selected = positional.stream().map( candidate ->
                    candidate.array() == expandedArray ? candidate.select( element, expandedArray.isEmpty() ) : candidate ).toList();
            List<BsonSortKey> keys = compoundSortKeys( selected, descending );
            if ( best == null || compareSortTuples( keys, best, descending ) < 0 ) {
                best = keys;
            }
        }
        return best;
    }


    private static int compareSortTuples( List<BsonSortKey> left, List<BsonSortKey> right, List<PolyBoolean> descending ) {
        for ( int i = 0; i < left.size(); i++ ) {
            int result = compareSortKeys( left.get( i ), right.get( i ) );
            if ( result != 0 ) {
                return descending.get( i ).value ? -result : result;
            }
        }
        return 0;
    }


    private static PolyValue decodeSortInput( PolyValue input ) {
        return input instanceof PolyString string ? PolyValue.fromTypedJson( string.value, PolyValue.class ) : input;
    }


    @SuppressWarnings("unused")
    public static PolyValue docSortQueryValue( PolyValue input, List<PolyString> path, PolyBoolean descending ) {
        SortKeyPath key = new SortKeyPath( decodeSortInput( input ), path, 0, null );
        return new SortPathValue( compoundSortKeys( List.of( key ), List.of( descending ) ).get( 0 ) );
    }


    private static BsonSortKey sortKey( PolyValue value, boolean descending ) {
        if ( value instanceof SortPathValue result ) {
            return result.key;
        }
        if ( isUnsetValue( value ) ) {
            return new BsonSortKey( PolyNull.NULL, false );
        }
        if ( value instanceof PolyList<?> list && list.value != null ) {
            if ( list.isEmpty() ) {
                return new BsonSortKey( PolyNull.NULL, true );
            }
            Comparator<PolyValue> comparator = MqlFunctions::compareBsonValues;
            return new BsonSortKey( list.stream().min( descending ? comparator.reversed() : comparator ).orElseThrow(), false );
        }
        return new BsonSortKey( value, false );
    }


    private record BsonSortKey( PolyValue value, boolean emptyArray ) {

    }


    private record SortKeyPath( PolyValue value, List<PolyString> path, int offset, BsonSortKey selectedKey ) {

        private SortKeyPath advance() {
            PolyValue current = value;
            int next = offset;
            while ( next < path.size() && current instanceof PolyDocument document ) {
                current = document.get( path.get( next++ ) );
            }
            return next == offset ? this : new SortKeyPath( current, path, next, null );
        }


        private PolyList<?> array() {
            return value instanceof PolyList<?> list ? list : null;
        }


        private SortKeyPath selectPosition( PolyList<?> array ) {
            if ( offset == path.size() ) {
                return this;
            }
            PolyString field = path.get( offset );
            int index = matchArrayIndex( field.value );
            if ( index < 0 || index >= array.size() ) {
                return this;
            }
            if ( array.stream().anyMatch( child -> child instanceof PolyDocument doc && doc.containsKey( field ) ) ) {
                throw new GenericRuntimeException( "Ambiguous field name found in array: " + field.value );
            }
            PolyValue element = array.get( index );
            if ( offset + 1 == path.size() && element instanceof PolyList<?> ) {
                return new SortKeyPath( null, path, offset + 1, new BsonSortKey( element, false ) );
            }
            return new SortKeyPath( element, path, offset + 1, null );
        }


        private SortKeyPath select( PolyValue element, boolean empty ) {
            if ( offset == path.size() ) {
                return new SortKeyPath( null, path, offset, new BsonSortKey( element, empty ) );
            }
            return new SortKeyPath( element instanceof PolyDocument ? element : null, path, offset, null );
        }


        private BsonSortKey sortValue() {
            return selectedKey == null ? sortKey( offset == path.size() ? value : null, false ) : selectedKey;
        }

    }


    // Exists only in an Enumerable sort's key projection, never in returned documents.
    private static final class SortPathValue extends PolyDocument {

        private final BsonSortKey key;


        private SortPathValue( BsonSortKey key ) {
            this.key = key;
        }

    }


    private static final class CompoundSortValue extends PolyDocument {

        private final List<BsonSortKey> keys;
        private final List<PolyBoolean> descending;


        private CompoundSortValue( List<BsonSortKey> keys, List<PolyBoolean> descending ) {
            this.keys = keys;
            this.descending = descending;
        }

    }


    public static int compareBsonValues( PolyValue left, PolyValue right ) {
        BsonComparisonType leftType = bsonComparisonType( left );
        BsonComparisonType rightType = bsonComparisonType( right );
        if ( leftType != rightType ) {
            return leftType.compareTo( rightType );
        }

        return switch ( leftType ) {
            case MISSING, NULL -> 0;
            case NUMBER -> compareBsonNumbers( left.asNumber(), right.asNumber() );
            case STRING -> compareBsonStrings( left.asString().value, right.asString().value );
            case DOCUMENT -> compareBsonDocuments( left.asDocument(), right.asDocument() );
            case ARRAY -> compareBsonArrays( left.asList(), right.asList() );
            case BINARY -> compareBsonBinary( left.asBinary().value, right.asBinary().value );
            case BOOLEAN -> Boolean.compare( left.asBoolean().value, right.asBoolean().value );
            case DATE -> Long.compare( temporalValue( left, false ), temporalValue( right, false ) );
            case TIMESTAMP -> Long.compareUnsigned( temporalValue( left, true ), temporalValue( right, true ) );
        };
    }


    private static BsonComparisonType bsonComparisonType( PolyValue value ) {
        if ( value == null || value.isNull() ) {
            return BsonComparisonType.NULL;
        }
        if ( value instanceof PolyDocument document && document.isUnset ) {
            return BsonComparisonType.MISSING;
        }
        return switch ( value.getType() ) {
            case INTEGER, TINYINT, SMALLINT, BIGINT, DECIMAL, REAL, FLOAT, DOUBLE ->
                    value.toJava() == null ? BsonComparisonType.NULL : BsonComparisonType.NUMBER;
            case VARCHAR -> BsonComparisonType.STRING;
            case DOCUMENT -> BsonComparisonType.DOCUMENT;
            case ARRAY -> value.asList().value == null ? BsonComparisonType.NULL : BsonComparisonType.ARRAY;
            case BINARY -> value.asBinary().value == null ? BsonComparisonType.NULL : BsonComparisonType.BINARY;
            case BOOLEAN -> BsonComparisonType.BOOLEAN;
            case DATE -> value.asTemporal().getMillisSinceEpoch() == null ? BsonComparisonType.NULL : BsonComparisonType.DATE;
            case TIMESTAMP -> value.asTemporal().getMillisSinceEpoch() == null ? BsonComparisonType.NULL : BsonComparisonType.TIMESTAMP;
            case BSON_TEMPORAL -> ((PolyBsonTemporal) value).logicalTimestamp ? BsonComparisonType.TIMESTAMP : BsonComparisonType.DATE;
            default -> throw new GenericRuntimeException( "Unsupported value type in MQL expression comparison: " + value.getType() );
        };
    }


    private static long temporalValue( PolyValue value, boolean timestamp ) {
        if ( value instanceof PolyBsonTemporal temporal ) {
            return temporal.value;
        }
        long millis = value.asTemporal().getMillisSinceEpoch();
        return timestamp ? Math.floorDiv( millis, 1000 ) << 32 : millis;
    }


    private static int compareBsonNumbers( PolyNumber left, PolyNumber right ) {
        boolean leftNaN = isNaN( left );
        boolean rightNaN = isNaN( right );
        if ( leftNaN || rightNaN ) {
            // BSON places NaN before all other numbers, including negative infinity.
            return Boolean.compare( rightNaN, leftNaN );
        }
        return compareNumericValues( left, right );
    }


    private static int compareBsonStrings( String left, String right ) {
        if ( left == right ) {
            return 0;
        }
        int common = Math.min( left.length(), right.length() );
        int i = 0;
        while ( i < common && left.charAt( i ) == right.charAt( i ) ) {
            i++;
        }
        if ( i < common ) {
            char a = left.charAt( i );
            char b = right.charAt( i );
            if ( a < 128 && b < 128 ) {
                return a - b;
            }
        } else if ( left.length() == right.length() ) {
            return 0;
        }
        // Preserve the encoded byte difference for Unicode mismatches and unequal-length prefixes.
        return Arrays.compareUnsigned( left.getBytes( StandardCharsets.UTF_8 ), right.getBytes( StandardCharsets.UTF_8 ) );
    }


    private static int compareBsonDocuments( PolyDocument left, PolyDocument right ) {
        Iterator<Entry<PolyString, PolyValue>> leftFields = left.entrySet().iterator();
        Iterator<Entry<PolyString, PolyValue>> rightFields = right.entrySet().iterator();
        while ( leftFields.hasNext() && rightFields.hasNext() ) {
            Entry<PolyString, PolyValue> leftField = leftFields.next();
            Entry<PolyString, PolyValue> rightField = rightFields.next();
            int cmp = bsonComparisonType( leftField.getValue() ).compareTo( bsonComparisonType( rightField.getValue() ) );
            if ( cmp == 0 ) {
                cmp = compareBsonStrings( leftField.getKey().value, rightField.getKey().value );
            }
            if ( cmp == 0 ) {
                cmp = compareBsonValues( leftField.getValue(), rightField.getValue() );
            }
            if ( cmp != 0 ) {
                return cmp;
            }
        }
        return Boolean.compare( leftFields.hasNext(), rightFields.hasNext() );
    }


    private static int compareBsonArrays( PolyList<?> left, PolyList<?> right ) {
        Iterator<? extends PolyValue> leftElements = left.iterator();
        Iterator<? extends PolyValue> rightElements = right.iterator();
        while ( leftElements.hasNext() && rightElements.hasNext() ) {
            int cmp = compareBsonValues( leftElements.next(), rightElements.next() );
            if ( cmp != 0 ) {
                return cmp;
            }
        }
        return Boolean.compare( leftElements.hasNext(), rightElements.hasNext() );
    }


    private static int compareBsonBinary( byte[] left, byte[] right ) {
        int size = Integer.compare( left.length, right.length );
        return size == 0 ? Arrays.compareUnsigned( left, right ) : size;
    }


    // Declaration order follows BSON aggregation comparison order.
    private enum BsonComparisonType {
        MISSING, NULL, NUMBER, STRING, DOCUMENT, ARRAY, BINARY, BOOLEAN, DATE, TIMESTAMP
    }


    private static PolyBoolean compareField( PolyValue field, PolyValue operand, IntPredicate comparison ) {
        return PolyBoolean.of( anyMatchPathValue( field, ( value, traverse ) ->
                matchesBound( value, operand, comparison )
                        || (traverse && value instanceof PolyList<?> list && list.value != null
                        && list.stream().anyMatch( element -> matchesBound( element, operand, comparison ) )) ) );
    }


    private static boolean matchesBound( PolyValue value, PolyValue bound, IntPredicate comparison ) {
        if ( value instanceof PolyNumber number && bound instanceof PolyNumber operand && number.toJava() != null && operand.toJava() != null ) {
            // A range with a NaN operand can match only another NaN.
            return isNaN( number ) == isNaN( operand ) && comparison.test( compareNumericValues( number, operand ) );
        }
        return value instanceof PolyString string && bound instanceof PolyString operand && string.value != null && operand.value != null
                && comparison.test( compareBsonStrings( string.value, operand.value ) );
    }


    private static boolean isNaN( PolyNumber number ) {
        return PolyType.APPROX_TYPES.contains( number.getType() ) && Double.isNaN( number.doubleValue() );
    }


    @SuppressWarnings("unused")
    public static PolyValue docSlice( PolyValue... args ) {
        PolyValue input = args[0];
        PolyValue positionOrCount = args[1];
        if ( isNullish( input ) || isNullish( positionOrCount ) ) {
            return PolyNull.NULL;
        }
        if ( !input.isList() ) {
            throw new GenericRuntimeException( "$slice requires an array as its first argument" );
        }
        int position = sliceInteger( positionOrCount );
        if ( args.length == 2 ) {
            return sliceArray( input.asList(), null, position );
        }
        if ( isNullish( args[2] ) ) {
            return PolyNull.NULL;
        }
        int count = sliceInteger( args[2] );
        if ( count <= 0 ) {
            throw new GenericRuntimeException( "$slice requires a positive count when a position is specified" );
        }
        return sliceArray( input.asList(), position, count );
    }


    private static int sliceInteger( PolyValue value ) {
        if ( value instanceof PolyNumber number && Double.isFinite( number.doubleValue() ) ) {
            try {
                return number.bigDecimalValue().intValueExact();
            } catch ( ArithmeticException ignored ) {
                // A fractional or out-of-range value is invalid.
            }
        }
        throw new GenericRuntimeException( "$slice position and count must be 32-bit integers" );
    }


    @SuppressWarnings("unused")
    public static PolyValue projectSlices( PolyValue input, PolyValue specifications ) {
        for ( Entry<PolyString, PolyValue> specification : specifications.asDocument().entrySet() ) {
            String[] path = specification.getKey().value.split( "\\.", -1 );
            PolyList<PolyValue> args = specification.getValue().asList();
            Integer position = args.size() == 1 ? null : args.get( 0 ).asNumber().intValue();
            input = projectSlice( input, path, 0, position, args.get( args.size() - 1 ).asNumber().intValue() );
        }
        return input;
    }


    private static PolyValue projectSlice( PolyValue input, String[] path, int depth, Integer position, int count ) {
        if ( input instanceof PolyList<?> list && list.value != null ) {
            return PolyList.copyOf( list.stream().map( element -> projectSlice( element, path, depth, position, count ) ).toList() );
        }
        if ( !(input instanceof PolyDocument doc) ) {
            return input;
        }
        PolyString field = PolyString.of( path[depth] );
        PolyValue value = doc.get( field );
        PolyValue sliced = depth + 1 == path.length
                ? (value instanceof PolyList<?> list && list.value != null ? sliceArray( value.asList(), position, count ) : value)
                : projectSlice( value, path, depth + 1, position, count );
        if ( sliced == value ) {
            return input;
        }
        PolyDocument projected = new PolyDocument( doc );
        projected.put( field, sliced );
        return projected;
    }


    private static PolyList<PolyValue> sliceArray( PolyList<PolyValue> values, Integer position, int count ) {
        int size = values.size();
        int start;
        int end;
        if ( position == null ) {
            start = count < 0 ? Math.max( 0, size + count ) : 0;
            end = count < 0 ? size : Math.min( size, count );
        } else {
            start = position < 0 ? Math.max( 0, size + position ) : Math.min( size, position );
            end = (int) Math.min( size, (long) start + count );
        }
        return PolyList.copyOf( values.subList( start, end ) );
    }


    /**
     * Removes the provided filter from the doc
     *
     * @param doc the document to relScan
     * @param excluded the element to exclude
     */
    private static void excludeBson( PolyValue doc, List<List<PolyString>> excluded ) {
        if ( doc.isDocument() ) {
            List<String> firsts = excluded.stream().map( e -> e.get( 0 ).value ).collect( Collectors.toList() );
            List<PolyString> toRemove = new ArrayList<>();
            doc.asDocument().forEach( ( key, value ) -> {
                int pos = 0;
                List<Integer> matches = new ArrayList<>();
                boolean remove = false;
                for ( String first : firsts ) {
                    if ( key.value.equals( first ) ) {
                        if ( excluded.get( pos ).size() > 1 ) {
                            // the matching goes deeper
                            matches.add( pos );
                        } else {
                            // it an exact match and we exclude all underlying
                            remove = true;
                        }
                    }
                    pos++;
                }
                if ( !remove && matches.size() > 0 ) {
                    excludeBson( value.asDocument(), matches.stream().map( i -> excluded.get( i ).subList( 1, excluded.get( i ).size() ) ).collect( Collectors.toList() ) );
                } else if ( remove ) {
                    toRemove.add( key );
                }
            } );
            toRemove.forEach( r -> doc.asDocument().remove( r ) );
        }
    }


    /**
     * Transforms a provided element into it primitive form if it is not already
     *
     * @param obj the object to transform
     * @return the object as primitive, map or list
     */
    private static Object deserializeBsonIfNecessary( Object obj ) {
        if ( obj instanceof String ) {
            try {
                return transformBsonToPrimitive( BsonDocument.parse( (String) obj ) );
            } catch ( Exception e ) {
                return obj;
            }
        } else if ( obj instanceof BsonValue ) {
            return transformBsonToPrimitive( (BsonValue) obj );
        } else {
            return obj;
        }
    }


    /**
     * Tests if a specified path exists in the provided object/document
     *
     * @param obj the object/document to check
     * @param path the path, which is test in the form key1.key2.key3 {@code ->} [key1. key2, key3]
     * @return if the path exists
     */
    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docExists( PolyValue obj, PolyValue opIfExists, List<PolyString> path ) {
        if ( !opIfExists.isBoolean() ) {
            throw new GenericRuntimeException( "The second parameter must be a boolean" );
        }
        boolean exists = anyMatchPathValue( docMatchQueryValue( obj, path ), value -> !isUnsetValue( value ) );
        return PolyBoolean.of( exists == opIfExists.asBoolean().value );
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyList<?> getAsList( PolyValue value ) {
        return value != null && value.isList() ? value.asList() : PolyList.of( value );
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyNumber plus( PolyValue a, PolyValue b ) {
        return arithmetic( "$add", a, b, Math::addExact, Double::sum, BigDecimal::add, MqlFunctions::decimal128AddOperand );
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyNumber minus( PolyValue a, PolyValue b ) {
        return arithmetic( "$subtract", a, b, Math::subtractExact, ( left, right ) -> left - right,
                BigDecimal::subtract, MqlFunctions::decimal128Operand );
    }


    @SuppressWarnings("unused")
    public static PolyNumber multiply( PolyValue a, PolyValue b ) {
        return arithmetic( "$multiply", a, b, Math::multiplyExact, ( left, right ) -> left * right,
                BigDecimal::multiply, MqlFunctions::decimal128Operand );
    }


    private static BigDecimal decimal128AddOperand( PolyNumber number ) {
        // $add accumulates binary inputs before converting the subtotal to Decimal128.
        return number instanceof PolyDouble || number instanceof PolyFloat
                ? new BigDecimal( number.doubleValue(), MathContext.DECIMAL128 )
                : number.bigDecimalValue();
    }


    private static PolyNumber arithmetic( String operator, PolyValue a, PolyValue b, LongBinaryOperator integers,
            DoubleBinaryOperator doubles, BinaryOperator<BigDecimal> decimals, Function<PolyNumber, BigDecimal> decimalOperand ) {
        if ( a == null || a.isNull() || isUnsetValue( a ) || b == null || b.isNull() || isUnsetValue( b ) ) {
            return null;
        }
        if ( !(a instanceof PolyNumber left) || !(b instanceof PolyNumber right) ) {
            throw new GenericRuntimeException( operator + " requires numeric operands" );
        }
        if ( left instanceof PolyBigDecimal || right instanceof PolyBigDecimal ) {
            return PolyBigDecimal.of( decimals.apply( decimalOperand.apply( left ), decimalOperand.apply( right ) ).round( MathContext.DECIMAL128 ) );
        }
        if ( left instanceof PolyDouble || left instanceof PolyFloat || right instanceof PolyDouble || right instanceof PolyFloat ) {
            return PolyDouble.of( doubles.applyAsDouble( left.doubleValue(), right.doubleValue() ) );
        }
        try {
            long result = integers.applyAsLong( left.longValue(), right.longValue() );
            if ( left instanceof PolyInteger && right instanceof PolyInteger && result >= Integer.MIN_VALUE && result <= Integer.MAX_VALUE ) {
                return PolyInteger.of( (int) result );
            }
            return PolyLong.of( result );
        } catch ( ArithmeticException e ) {
            // MongoDB promotes overflow beyond a signed 64-bit integer to double.
            return PolyDouble.of( doubles.applyAsDouble( left.doubleValue(), right.doubleValue() ) );
        }
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docGeoIntersects( PolyValue input, PolyValue geometry ) {
        PolyGeometry geometryFilter = geometry.asGeometry();
        PolyGeometry inputGeometry = convertInputToPolyGeometry( input, geometryFilter.getSRID() );
        return inputGeometry.intersects( geometryFilter ) ? PolyBoolean.TRUE : PolyBoolean.FALSE;
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyBoolean docGeoWithin( PolyValue input, PolyValue geometry, PolyValue distance ) {
        try {
            PolyGeometry geometryFilter;
            if ( geometry.isString() ) {
                geometryFilter = PolyGeometry.of( geometry.asString().getValue() );
                if ( geometryFilter == null ) {
                    throw new GenericRuntimeException( "Cannot parse geometry string %s to type Geometry", distance );
                }
            } else if ( geometry.isGeometry() ) {
                geometryFilter = geometry.asGeometry();
            } else {
                throw new GenericRuntimeException( "Cannot parse geometry %s to type Geometry", distance );
            }
            PolyGeometry inputGeometry = convertInputToPolyGeometry( input, geometryFilter.getSRID() );
            double distanceValue;
            if ( distance.isBigDecimal() ) {
                distanceValue = distance.asBigDecimal().doubleValue();
            } else if ( distance.isDouble() ) {
                distanceValue = distance.asDouble().doubleValue();
            } else {
                throw new GenericRuntimeException( "Cannot parse distance %s to type double", distance );
            }

            if ( distanceValue > 0 ) {
                if ( geometryFilter.getSRID() != 0 ) {
                    // In the case of $centerSphere, we first have to convert radians to meters.
                    distanceValue = EARTH_RADIUS_M * distanceValue;
                }
                return inputGeometry.isWithinDistance( geometryFilter, distanceValue ) ? PolyBoolean.TRUE : PolyBoolean.FALSE;
            }
            // coveredBy also works if the input geometry lies along the edges of the filter geometry.
            // For example: A point [0,0] is inside a box [0,0 to 1,1], because it lies on a corner / edge.
            return inputGeometry.coveredBy( geometryFilter ) ? PolyBoolean.TRUE : PolyBoolean.FALSE;
        } catch ( GeometryTopologicalException e ) {
            throw new GenericRuntimeException( "$geometry could not be parsed as GeoJSON" );
        }
    }


    @SuppressWarnings("UnusedDeclaration")
    public static PolyNumber docGeoDistance( PolyValue input, PolyValue geometry, PolyValue distanceMultiplier ) {
        PolyGeometry geometryFilter = geometry.asGeometry();
        PolyGeometry inputGeometry = convertInputToPolyGeometry( input, geometryFilter.getSRID() );
        PolyNumber distance = GeoFunctions.stDistance( inputGeometry, geometryFilter );
        float distanceFloat = distance.asFloat().floatValue();

        if ( distanceMultiplier.isInteger() ) {
            int distanceMultiplierInt = distanceMultiplier.asInteger().intValue();
            return PolyFloat.of( distance.asFloat().floatValue() * distanceMultiplierInt );
        } else if ( distanceMultiplier.isFloat() ) {
            float distanceMultiplierFloat = distanceMultiplier.asFloat().floatValue();
            return PolyFloat.of( distance.asFloat().floatValue() * distanceMultiplierFloat );
        } else if ( distanceMultiplier.isDouble() ) {
            double distanceMultiplierDouble = distanceMultiplier.asDouble().doubleValue();
            return PolyFloat.of( distance.asFloat().floatValue() * distanceMultiplierDouble );
        }
        // TODO: Is this exhaustive? Is there a better way?
        throw new GenericRuntimeException( "Probably forgot to implement conersion for distanceMultiplier in docGeoDistance." );
    }

//    @SuppressWarnings("UnusedDeclaration")
//    public static PolyBoolean docNear( PolyValue input, PolyValue geometry, PolyValue minDistance, PolyValue maxDistance ) {
//        throw new GenericRuntimeException( " Something went wrong in the DocumentNearUnwrap conversion rule. This method should not be called. " );
//    }
//
//    @SuppressWarnings("UnusedDeclaration")
//    public static PolyBoolean docNearSphere( PolyValue input, PolyValue geometry, PolyValue minDistance, PolyValue maxDistance ) {
//        throw new GenericRuntimeException( " Something went wrong in the DocumentNearUnwrap conversion rule. This method should not be called. " );
//    }


    /**
     * Converts a PolyValue into a PolyGeometry type. We support the following cases:
     * 1. Legacy Coordinates:
     * - Array: The input value is a list of 2 numbers (integer, double), which represent the
     * x and y values.
     * - Embedded Document: The input value is a document with two key-value pairs. The first
     * will be the x and the second will be the y value.
     * Points are created without an SRID, which means that calculations will be done in the cartesian coordinate system by default.
     * 2. GeoJSON:
     * - A document that adheres to the GeoJSON specification.
     */
    public static PolyGeometry convertInputToPolyGeometry( PolyValue input, Integer srid ) {
        if ( input.isGeometry() ) {
            return input.asGeometry();
        }

        GeometryFactory geoFactory = new GeometryFactory( new PrecisionModel(), srid );

        // Legacy Coordinates
        if ( input.isList() ) {
            PolyList<PolyValue> inputList = input.asList();

            Function<PolyValue, Double> getDouble = ( PolyValue polyValue ) -> {
                Double result = null;
                if ( polyValue.isDouble() ) {
                    result = polyValue.asDouble().value;
                }
                if ( polyValue.isInteger() ) {
                    Integer intValue = polyValue.asInteger().value;
                    if ( intValue != null ) {
                        result = (double) intValue;
                    }
                }
                if ( result == null ) {
                    throw new GenericRuntimeException( "Legacy Coordinates needs to be of type INTEGER or DOUBLE." );
                }
                return result;
            };

            if ( inputList.size() != 2 ) {
                throw new GenericRuntimeException( "Legacy Coordinate Pairs stored as Array can only be of the form [x,y]" );
            }

            Double x = getDouble.apply( inputList.get( 0 ) );
            Double y = getDouble.apply( inputList.get( 1 ) );
            Coordinate coordinate = new Coordinate( x, y );
            Point point = geoFactory.createPoint( coordinate );
            return new PolyGeometry( point );
        }

        // Embedded Document
        if ( input.isDocument() ) {
            PolyDocument inputDocument = input.asDocument();

            if ( inputDocument.keySet().isEmpty() ) {
                // TODO: Should we detect this in each spatial function, and then just return false, if the document
                //       does not contain the field / document?
                throw new GenericRuntimeException( "Field selected in query is empty or does not exist." );
            }

            try {
                // In GeoJSON, WGS84 is assumed by default. This is also the case for MongoDB.
                return PolyGeometry.fromGeoJson( inputDocument.toJson() );
            } catch ( InvalidGeometryException e ) {

                // If the documents contain two fields that are of numeric type, then the user wanted to
                // use legacy coordinates embedded inside a document. This is currently not supported, because
                // document fields are by definition unordered, and supporting this would require a lot of changes.
                if ( inputDocument.size() == 2 && inputDocument.values().stream().allMatch( value -> PolyType.NUMERIC_TYPES.contains( value.getType() ) ) ) {
                    throw new GenericRuntimeException( "Legacy coordinates inside an embedded document is currently not supported, as document fields are not ordered.", e );
                }
                throw new GenericRuntimeException( "$geometry operand of $geoIntersects could not be parsed as GeoJSON.", e );
            }
        }

        throw new GenericRuntimeException( "Geometry type could not be determined." );
    }


    /**
     * Transforms a provided Bson object into a primitive from
     *
     * @param doc the document to transform
     * @return the document as primitive
     */
    private static Object transformBsonToPrimitive( BsonValue doc ) {
        if ( doc == null ) {
            return null;
        }
        switch ( doc.getBsonType() ) {
            case INT32:
                return doc.asInt32().getValue();
            case INT64:
                return doc.asInt64().getValue();
            case DOUBLE:
                return doc.asDouble().getValue();
            case STRING:
                return doc.asString().getValue();
            case DECIMAL128:
                return doc.asDecimal128().decimal128Value().bigDecimalValue();
            case DOCUMENT:
                return doc.asDocument().entrySet().stream().collect( Collectors.toMap( Entry::getKey, e -> transformBsonToPrimitive( e.getValue() ) ) );
            case ARRAY:
                return doc.asArray().stream().map( MqlFunctions::transformBsonToPrimitive ).collect( Collectors.toList() );
            default:
                return null;
        }
    }

}

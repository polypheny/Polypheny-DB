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

package org.polypheny.db.type.entity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexProgramBuilder;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyFloat;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.type.entity.temporal.PolyDate;
import org.polypheny.db.type.entity.temporal.PolyTimestamp;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class PolyNumberEqualityTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void numericKeysAreInterchangeableAcrossWrappers() {
        assertEquivalentKeys( List.of( PolyInteger.of( 10 ), PolyLong.of( 10 ), PolyFloat.of( 10F ),
                PolyDouble.of( 10D ), PolyBigDecimal.of( "10.000" ), PolyBigDecimal.of( "1E+1" ) ) );
        assertEquivalentKeys( List.of( PolyFloat.of( 0.1F ), PolyDouble.of( 0.1D ), PolyBigDecimal.of( "0.100" ) ) );
        assertEquivalentKeys( List.of( PolyInteger.ZERO, PolyFloat.of( -0F ), PolyDouble.of( -0D ), PolyBigDecimal.of( "0.00" ) ) );
    }


    @Test
    void documentExpressionRegistersPreserveNumericTypes() {
        DocumentType type = new DocumentType();
        RexProgramBuilder program = new RexProgramBuilder( type, new RexBuilder( AlgDataTypeFactory.DEFAULT ) );
        PolyInteger integer = PolyInteger.of( 3 );
        PolyLong bigint = PolyLong.of( 3 );
        assertNotEquals( program.registerInput( new RexLiteral( integer, type, PolyType.DOCUMENT ) ),
                program.registerInput( new RexLiteral( bigint, type, PolyType.DOCUMENT ) ) );

        PolyString field = PolyString.of( "items" );
        RexLiteral nested = new RexLiteral( new PolyDocument( field, PolyList.of( integer ) ), type, PolyType.DOCUMENT );
        assertNotEquals( program.registerInput( nested ),
                program.registerInput( new RexLiteral( new PolyDocument( field, PolyList.of( bigint ) ), type, PolyType.DOCUMENT ) ) );
        assertEquals( program.registerInput( nested ),
                program.registerInput( new RexLiteral( new PolyDocument( field, PolyList.of( PolyInteger.of( 3 ) ) ), type, PolyType.DOCUMENT ) ) );
    }


    @Test
    void distinctExactKeysSurviveMixedFloatingPointComparisons() {
        long boundary = 1L << 53;
        PolyNumber smaller = PolyLong.of( boundary );
        PolyNumber larger = PolyLong.of( boundary + 1 );
        PolyNumber floating = PolyDouble.of( (double) boundary );
        assertEquivalentKeys( List.of( smaller, floating, PolyBigDecimal.of( "9007199254740992.00" ) ) );
        assertEquivalentKeys( List.of( larger, PolyBigDecimal.of( "9007199254740993" ) ) );
        assertTrue( floating.compareTo( larger ) < 0 );
        assertTrue( larger.compareTo( floating ) > 0 );
        assertNotEquals( floating, larger );
        assertNotEquals( larger, floating );

        Set<PolyNumber> values = new HashSet<>( List.of( smaller, larger, floating ) );
        assertEquals( 2, values.size() );
        assertFalse( values.contains( PolyBigDecimal.of( "9007199254740992.1" ) ) );
    }


    @Test
    void hashingPreservesEqualityAtFloatingPointRoundingBoundaries() {
        double largeIntegral = Math.nextUp( 1E18 );
        assertEquivalentKeys( List.of( PolyDouble.of( largeIntegral ), PolyBigDecimal.of( Double.toString( largeIntegral ) ),
                PolyLong.of( BigDecimal.valueOf( largeIntegral ).longValueExact() ) ) );
        assertEquivalentKeys( List.of( PolyDouble.of( Double.MIN_VALUE ), PolyBigDecimal.of( Double.toString( Double.MIN_VALUE ) ) ) );

        PolyNumber almostOne = PolyBigDecimal.of( "0.99999999999999999" );
        assertEquivalentKeys( List.of( almostOne, PolyBigDecimal.of( "0.9999999999999999900" ) ) );
        assertEquals( 1D, almostOne.doubleValue() );
        assertNotEquals( almostOne, PolyInteger.of( 1 ) );
        assertEquals( 2, new HashSet<>( List.of( almostOne, PolyDouble.of( 1D ) ) ).size() );
    }


    @Test
    void handlesNonFiniteValuesAndTypedNulls() {
        assertEquivalentKeys( List.of( PolyFloat.of( Float.NaN ), PolyDouble.of( Double.NaN ) ) );
        assertEquivalentKeys( List.of( PolyFloat.of( Float.NEGATIVE_INFINITY ), PolyDouble.of( Double.NEGATIVE_INFINITY ) ) );
        assertEquivalentKeys( List.of( PolyFloat.of( Float.POSITIVE_INFINITY ), PolyDouble.of( Double.POSITIVE_INFINITY ) ) );
        PolyNumber huge = PolyBigDecimal.of( "1E+400" );
        assertTrue( huge.compareTo( PolyDouble.of( Double.POSITIVE_INFINITY ) ) < 0 );

        for ( PolyNumber empty : List.of( new PolyInteger( null ), new PolyLong( null ), new PolyFloat( null ),
                new PolyDouble( null ), new PolyBigDecimal( null ) ) ) {
            assertTrue( empty.isNull() );
            assertEquals( empty, empty );
            assertNotEquals( empty, PolyInteger.ZERO );
            assertNotEquals( PolyInteger.ZERO, empty );
            assertTrue( Set.of( empty ).contains( empty ) );
        }
        // Temporal wrappers also extend PolyNumber, but epoch milliseconds are not numeric keys.
        assertNotEquals( PolyLong.of( 0 ), PolyDate.of( 0L ) );
        assertNotEquals( PolyDate.of( 0L ), PolyLong.of( 0 ) );
        assertNotEquals( PolyLong.of( 0 ), PolyTimestamp.of( 0L ) );
        assertNotEquals( PolyTimestamp.of( 0L ), PolyLong.of( 0 ) );
    }


    private static void assertEquivalentKeys( List<PolyNumber> representations ) {
        for ( PolyNumber key : representations ) {
            Map<PolyNumber, String> values = new HashMap<>();
            values.put( key, "found" );
            key.getByteSize();
            for ( PolyNumber alternative : representations ) {
                assertEquals( key, alternative );
                assertEquals( 0, key.compareTo( alternative ) );
                assertEquals( key.hashCode(), alternative.hashCode() );
                assertEquals( "found", values.get( alternative ) );
            }
        }
        assertEquals( 1, new HashSet<>( representations ).size() );
    }

}

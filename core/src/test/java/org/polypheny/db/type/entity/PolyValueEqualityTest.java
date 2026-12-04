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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class PolyValueEqualityTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void comparesAndHashesBinaryValuesByTheirBytes() {
        PolyBinary zero = PolyBinary.of( new byte[]{ 0 } );
        PolyBinary otherZero = PolyBinary.of( new byte[]{ 0 }, 2 );
        PolyBinary different = PolyBinary.of( new byte[]{ 0x68 } );
        HashSet<PolyBinary> values = new HashSet<>( List.of( zero, different ) );

        zero.getByteSize();
        assertEquals( zero, otherZero );
        assertEquals( zero.hashCode(), otherZero.hashCode() );
        assertTrue( values.contains( otherZero ) );
        assertNotEquals( zero, different );
        assertEquals( 0, zero.compareTo( otherZero ) );
        assertTrue( zero.compareTo( PolyBinary.of( new byte[]{ 0, 0 } ) ) < 0 );
        assertTrue( PolyBinary.of( new byte[]{ (byte) 0x80 } ).compareTo( PolyBinary.of( new byte[]{ 0x7f } ) ) > 0 );
    }


    @Test
    void equalTextHasTheSameHashAcrossEncodings() {
        PolyString utf8 = PolyString.of( "bronx", StandardCharsets.UTF_8 );
        PolyString utf16 = PolyString.of( "bronx", StandardCharsets.UTF_16LE );

        assertEquals( utf8, utf16 );
        assertEquals( utf8.hashCode(), utf16.hashCode() );
        assertTrue( new HashSet<>( List.of( utf8 ) ).contains( utf16 ) );
    }


    @Test
    void equalDecimalsHaveTheSameHashAcrossScales() {
        PolyBigDecimal first = PolyBigDecimal.of( "10.0" );
        PolyBigDecimal second = PolyBigDecimal.of( "10.00" );
        PolyBigDecimal exponent = PolyBigDecimal.of( "1E+1" );
        HashSet<PolyBigDecimal> values = new HashSet<>( List.of( first, PolyBigDecimal.of( "10.01" ) ) );
        first.getByteSize();
        assertEquals( first, second );
        assertEquals( first, exponent );
        assertEquals( first.hashCode(), second.hashCode() );
        assertTrue( values.contains( first ) );
        assertTrue( values.contains( second ) );
        assertTrue( values.contains( exponent ) );
        values.addAll( List.of( second, exponent ) );
        assertEquals( 2, values.size() );
        assertNotEquals( PolyBigDecimal.of( (BigDecimal) null ), first );
    }

}

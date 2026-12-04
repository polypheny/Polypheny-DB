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

import io.activej.serializer.BinaryInput;
import io.activej.serializer.BinaryOutput;
import io.activej.serializer.BinarySerializer;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.type.PolySerializable;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyFloat;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.type.entity.relational.PolyMap;
import org.polypheny.db.type.entity.relational.PolyMap.MapType;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class PolyValueBinaryEncodingTest {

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


    @Test
    void preservesHexWidthsAndLegacySingleNibbleValues() {
        assertEquals( "", PolyBinary.EMPTY.toHexString() );
        assertEquals( "00", PolyBinary.of( new byte[]{ 0 } ).toHexString() );
        assertEquals( "F", PolyBinary.of( new byte[]{ 15 } ).toHexString() );
        byte[] lowBits = { 1, 0, 0 };
        assertEquals( "10000", PolyBinary.of( lowBits ).toHexString() );
        assertEquals( "010000", PolyBinary.of( lowBits, 6 ).toHexString() );
        assertEquals( "0010000", PolyBinary.of( lowBits, 7 ).toHexString() );
        assertEquals( "0000", PolyBinary.of( lowBits, 4 ).toHexString() );
        assertEquals( "", PolyBinary.of( lowBits, 0 ).toHexString() );
        assertEquals( "010001", PolyBinary.of( new byte[]{ 1, 0, 1 } ).toHexString() );
        assertEquals( "FF", PolyBinary.of( new byte[]{ -1 } ).toHexString() );
    }


    @Test
    void preservesEncodedBytes() {
        PolyString text = PolyString.of( "漢😀".repeat( 16_384 ) );
        Map<PolyString, PolyString> fields = Map.of( PolyString.of( "field" ), text );
        List<PolyValue> values = List.of( text, PolyString.of( null ), PolyNull.NULL, PolyBoolean.FALSE,
                PolyInteger.of( Integer.MIN_VALUE ), PolyLong.of( Long.MAX_VALUE ),
                PolyFloat.of( -Float.MIN_VALUE ), PolyDouble.of( Double.MAX_VALUE ),
                new PolyMap<>( fields, PolyType.INTEGER, MapType.MAP ), new PolyMap<>( fields, null, MapType.MAP ) );
        byte[] buffer = new byte[PolySerializable.BUFFER_SIZE];
        for ( PolyValue value : values ) {
            int length = PolyValue.serializer.encode( buffer, 0, value );
            assertEquals( new String( buffer, 0, length, PolySerializable.SERIALIZAION_CHARSET ), value.serialize() );
        }
    }


    @Test
    void customEncoderRetainsFullCapacityInOneCall() {
        AtomicInteger calls = new AtomicInteger();
        BinarySerializer<PolyInteger> custom = new BinarySerializer<>() {
            @Override
            public void encode( BinaryOutput out, PolyInteger item ) {
                calls.incrementAndGet();
                assertEquals( PolySerializable.BUFFER_SIZE, out.array().length );
                out.writeInt( item.value );
            }


            @Override
            public PolyInteger decode( BinaryInput in ) {
                return PolyInteger.of( in.readInt() );
            }
        };
        String encoded = PolySerializable.serialize( custom, PolyInteger.ZERO );
        assertEquals( PolyInteger.ZERO, PolySerializable.deserialize( encoded, custom ) );
        assertEquals( 1, calls.get() );
    }

}

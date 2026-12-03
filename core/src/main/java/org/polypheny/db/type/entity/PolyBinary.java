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

package org.polypheny.db.type.entity;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import lombok.Value;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.lang3.StringUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.type.PolySerializable;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.BitString;
import org.polypheny.db.util.ByteString;

@Value
public class PolyBinary extends PolyValue {

    public static final PolyBinary EMPTY = new PolyBinary( new byte[0], null );
    private static final HexFormat HEX = HexFormat.of().withUpperCase();

    @JsonProperty()
    public byte[] value;

    @JsonProperty()
    @Nullable
    public Integer count;


    /**
     * Creates a PolyBinary.
     *
     * @param value The value of the PolyBinary
     */
    @JsonCreator
    public PolyBinary( @JsonProperty("value") byte[] value, @JsonProperty("count") Integer count ) {
        super( PolyType.BINARY );
        this.value = value;
        this.count = count;
    }


    public static PolyBinary of( byte[] value, int count ) {
        return new PolyBinary( value, count );
    }


    public PolyBinary of( BitString value ) {
        return PolyBinary.of( value.getAsByteArray() );
    }


    public static PolyBinary of( ByteString value ) {
        return new PolyBinary( value.getBytes(), null );
    }


    public static PolyBinary of( byte[] value ) {
        return new PolyBinary( value, null );
    }


    public static PolyBinary ofNullable( byte[] value ) {
        return value == null ? null : PolyBinary.of( value );
    }


    @Override
    public int compareTo( @NotNull PolyValue o ) {
        return 0;
    }


    /**
     * Converts this bit string to a hex string, such as "7AB".
     */
    public String toHexString() {
        String out = HEX.formatHex( value );
        if ( count != null ) {
            return count > out.length() ? StringUtils.leftPad( out, count, "0" ) : out.substring( out.length() - count );
        }
        // Without an explicit width the original bit-set representation omits
        // the first zero nibble if only the low four bits of byte zero are set.
        if ( value.length > 0 && value[0] > 0 && value[0] < 16 ) {
            for ( int i = 1; i < value.length; i++ ) {
                if ( value[i] != 0 ) {
                    return out;
                }
            }
            return out.substring( 1 );
        }
        return out;
    }


    public String as64String() {
        return Base64.encodeBase64String( value );
    }


    @Override
    public @NotNull PolyString asString() {
        return value == null ? PolyString.of( null ) : PolyString.of( toHexString() );
    }


    @Override
    public Object toJava() {
        return value;
    }


    @Override
    public Expression asExpression() {
        return Expressions.call( PolyBinary.class, "of", Expressions.constant( value ) );
    }


    @Override
    public PolySerializable copy() {
        return null;
    }


    @Override
    public String toString() {
        return value.toString();
    }


    public int getBitCount() {
        assert value != null;
        return Math.multiplyExact( value.length, Byte.SIZE );
    }


    @Override
    public @NotNull Long deriveByteSize() {
        return (long) (value == null ? 1 : value.length);
    }


    @Override
    public boolean equals( Object o ) {
        if ( this == o ) {
            return true;
        }
        if ( o == null || getClass() != o.getClass() ) {
            return false;
        }
        if ( !super.equals( o ) ) {
            return false;
        }

        PolyBinary that = (PolyBinary) o;

        if ( Arrays.equals( value, that.value ) ) {
            return true;
        }

        return Objects.equals( new ByteString( value ).toBase64String().toUpperCase(), new ByteString( that.value ).toBase64String().toUpperCase() );
    }


    @Override
    public int hashCode() {
        int result = super.hashCode();
        result = 31 * result + (value != null ? value.hashCode() : 0);
        return result;
    }


    /**
     * Returns a byte-string padded with zero bytes to make it at least a given length,
     */
    public PolyBinary padRight( int length ) {
        if ( value == null ) {
            return PolyBinary.of( (byte[]) null );
        }
        if ( this.value.length >= length ) {
            return this;
        }
        return PolyBinary.of( new ByteString( Arrays.copyOf( value, length ) ) );
    }


    public int length() {
        return value.length;
    }


    public static class ByteStringSerializer extends StdSerializer<ByteString> {

        public ByteStringSerializer() {
            super( ByteString.class );
        }


        @Override
        public void serialize( ByteString value, JsonGenerator gen, SerializerProvider provider ) throws IOException {
            gen.writeBinary( value.getBytes() );
        }

    }


    public static class ByteStringDeserializer extends StdDeserializer<ByteString> {

        public ByteStringDeserializer() {
            super( ByteString.class );
        }


        @Override
        public ByteString deserialize( JsonParser p, DeserializationContext ctxt ) throws IOException, JacksonException {
            return new ByteString( p.getBinaryValue() );
        }

    }


}

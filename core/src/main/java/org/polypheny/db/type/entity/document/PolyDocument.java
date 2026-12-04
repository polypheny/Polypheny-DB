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

package org.polypheny.db.type.entity.document;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.jsontype.TypeDeserializer;
import com.fasterxml.jackson.databind.jsontype.TypeSerializer;
import com.google.common.collect.ImmutableMap;
import io.activej.serializer.BinaryInput;
import io.activej.serializer.BinaryOutput;
import io.activej.serializer.BinarySerializer;
import io.activej.serializer.CompatibilityLevel;
import io.activej.serializer.CorruptedDataException;
import io.activej.serializer.annotations.Deserialize;
import io.activej.serializer.def.SimpleSerializerDef;
import java.io.IOException;
import java.util.Collections;
import java.util.Formattable;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.EqualsAndHashCode;
import lombok.extern.slf4j.Slf4j;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.type.PolySerializable;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument.PolyDocumentDeserializer;
import org.polypheny.db.type.entity.document.PolyDocument.PolyDocumentSerializer;
import org.polypheny.db.type.entity.relational.PolyMap;
import org.polypheny.db.util.Pair;

@Slf4j
@EqualsAndHashCode(callSuper = true)
@JsonDeserialize(using = PolyDocumentDeserializer.class)
@JsonSerialize(using = PolyDocumentSerializer.class)
public class PolyDocument extends PolyMap<PolyString, PolyValue> {

    public static final PolyDocument EMPTY_DOCUMENT = PolyDocument.ofDocument( Map.of() );

    public boolean isUnset; // documents can contain documents and so on, additionally such a sub document, can not only be null, but also unset


    public PolyDocument( @JsonProperty("map") @Deserialize("map") Map<PolyString, PolyValue> value, @JsonProperty("isUnset") @Deserialize("isUnset") boolean isUnset ) {
        super( value, PolyType.DOCUMENT, MapType.DOCUMENT, true );
        this.isUnset = isUnset;
    }


    public PolyDocument( Map<PolyString, PolyValue> value ) {
        this( value, false );
    }


    public PolyDocument( PolyString key, PolyValue value ) {
        this( Collections.singletonMap( key, value ) );
    }


    public static PolyDocument ofUnset() {
        return new PolyDocument( Map.of(), true );
    }


    public static PolyDocument ofDocument( Map<PolyString, PolyValue> value ) {
        return new PolyDocument( value );
    }


    @SafeVarargs
    public PolyDocument( Pair<PolyString, PolyValue>... value ) {
        this( ImmutableMap.copyOf( List.of( value ) ) );
    }


    public static PolyDocument convert( @Nullable PolyValue value ) {
        if ( value == null ) {
            return null;
        }

        if ( value.isDocument() ) {
            return value.asDocument();
        }

        throw new GenericRuntimeException( getConvertError( value, PolyDocument.class ) );
    }


    @Override
    public Expression asExpression() {
        return Expressions.new_( PolyDocument.class, mapExpression(), Expressions.constant( isUnset ) );
    }


    @Override
    public @NotNull String toTypedJson() {
        try {
            return JSON_WRAPPER.writerFor( new TypeReference<PolyDocument>() {
            } ).writeValueAsString( this );
        } catch ( JsonProcessingException e ) {
            log.warn( "Error on serializing typed JSON." );
            return PolyNull.NULL.toTypedJson();
        }
    }


    @Override
    public PolySerializable copy() {
        return PolySerializable.deserialize( serialize(), PolyDocument.class );
    }


    public static class PolyDocumentSerializerDef extends SimpleSerializerDef<PolyDocument> {

        @Override
        protected BinarySerializer<PolyDocument> createSerializer( int version, CompatibilityLevel compatibilityLevel ) {
            return new BinarySerializer<>() {
                @Override
                public void encode( BinaryOutput out, PolyDocument item ) {
                    out.writeBoolean( item.isUnset );
                    if ( item.isUnset ) {
                        return;
                    }
                    out.writeLong( item.size() );
                    for ( Entry<PolyString, PolyValue> entry : item.entrySet() ) {
                        out.writeUTF8( PolySerializable.serialize( serializer, entry.getKey() ) );
                        out.writeUTF8( PolySerializable.serialize( serializer, entry.getValue() ) );
                    }
                }


                @Override
                public PolyDocument decode( BinaryInput in ) throws CorruptedDataException {
                    if ( in.readBoolean() ) {
                        return PolyDocument.ofUnset();
                    }
                    Map<PolyString, PolyValue> map = new LinkedHashMap<>();
                    long size = in.readLong();
                    for ( long i = 0; i < size; i++ ) {
                        map.put(
                                PolySerializable.deserialize( in.readUTF8(), serializer ).asString(),
                                PolySerializable.deserialize( in.readUTF8(), serializer ) );
                    }
                    return PolyDocument.ofDocument( map );
                }
            };
        }

    }


    @Override
    public String toString() {
        StringBuilder text = new StringBuilder( "{" );
        for ( Map.Entry<PolyString, PolyValue> field : map.entrySet() ) {
            if ( text.length() > 1 ) {
                text.append( ',' );
            }
            PolyValue value = field.getValue();
            if ( value instanceof Formattable ) {
                text.append( String.format( "%s:%s", field.getKey(), value ) );
            } else {
                text.append( field.getKey() ).append( ':' ).append( value );
            }
        }
        return text.append( '}' ).toString();
    }


    static class PolyDocumentSerializer extends JsonSerializer<PolyDocument> {


        @Override
        public void serializeWithType( PolyDocument value, JsonGenerator gen, SerializerProvider serializers, TypeSerializer typeSer ) throws IOException {
            serialize( value, gen, serializers );
        }


        /**
         * [{_k:{}, _v{}},{_k:{}, _v{}},...]
         */
        @Override
        public void serialize( PolyDocument value, JsonGenerator gen, SerializerProvider serializers ) throws IOException {
            gen.writeStartObject();
            gen.writeFieldName( "@type" );
            gen.writeString( value.mapType.name() );
            gen.writeFieldName( "_ps" );
            gen.writeStartArray();
            for ( Entry<PolyString, PolyValue> pair : value.entrySet() ) {
                gen.writeStartArray();
                gen.writeString( pair.getKey().value );
                serializers.findValueSerializer( pair.getValue().getClass() ).serializeWithType( pair.getValue(), gen, serializers, serializers.findTypeSerializer( JSON_WRAPPER.constructType( pair.getValue().getClass() ) ) );
                gen.writeEndArray();
            }
            gen.writeEndArray();
            gen.writeEndObject();
        }

    }


    static class PolyDocumentDeserializer extends StdDeserializer<PolyDocument> {


        public static final String KEY_VALUE_KEY = "_ps";


        protected PolyDocumentDeserializer() {
            super( PolyMap.class );
        }


        @Override
        public Object deserializeWithType( JsonParser p, DeserializationContext ctxt, TypeDeserializer typeDeserializer ) throws IOException {
            return deserialize( p, ctxt );
        }


        @Override
        public PolyDocument deserialize( JsonParser p, DeserializationContext ctxt ) throws IOException {
            LinkedHashMap<PolyString, PolyValue> values = null;
            JsonToken token = p.hasToken( JsonToken.START_OBJECT ) ? p.nextToken() : p.currentToken();
            while ( token == JsonToken.FIELD_NAME ) {
                String field = p.currentName();
                p.nextToken();
                if ( KEY_VALUE_KEY.equals( field ) ) {
                    values = readPairs( p, ctxt );
                } else {
                    p.skipChildren();
                }
                token = p.nextToken();
            }
            if ( token != JsonToken.END_OBJECT ) {
                ctxt.reportWrongTokenException( PolyDocument.class, JsonToken.END_OBJECT, "Expected a typed document object" );
            }
            if ( values == null ) {
                return ctxt.reportInputMismatch( PolyDocument.class, "Missing document entries field '%s'", KEY_VALUE_KEY );
            }
            return new PolyDocument( values );
        }


        private LinkedHashMap<PolyString, PolyValue> readPairs( JsonParser p, DeserializationContext ctxt ) throws IOException {
            if ( !p.hasToken( JsonToken.START_ARRAY ) ) {
                ctxt.reportWrongTokenException( PolyDocument.class, JsonToken.START_ARRAY, "Expected an array of document entries" );
            }
            LinkedHashMap<PolyString, PolyValue> values = new LinkedHashMap<>();
            JsonToken token;
            while ( (token = p.nextToken()) == JsonToken.START_ARRAY ) {
                if ( p.nextToken() == JsonToken.END_ARRAY ) {
                    return ctxt.reportInputMismatch( PolyDocument.class, "Missing document entry key" );
                }
                PolyString key = PolyString.of( ctxt.readTree( p ).asText() );
                if ( p.nextToken() == JsonToken.END_ARRAY ) {
                    return ctxt.reportInputMismatch( PolyDocument.class, "Missing value for document key '%s'", key );
                }
                values.put( key, readTypedJsonValue( p, ctxt ) );
                while ( p.nextToken() != JsonToken.END_ARRAY ) {
                    if ( p.currentToken() == null ) {
                        return ctxt.reportInputMismatch( PolyDocument.class, "Incomplete entry for document key '%s'", key );
                    }
                    p.skipChildren();
                }
            }
            if ( token != JsonToken.END_ARRAY ) {
                ctxt.reportWrongTokenException( PolyDocument.class, JsonToken.END_ARRAY, "Expected a document entry pair or the end of the entries array" );
            }
            return values;
        }

    }

}

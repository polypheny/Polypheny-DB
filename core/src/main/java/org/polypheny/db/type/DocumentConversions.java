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

package org.polypheny.db.type;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;

public final class DocumentConversions {

    private static final Set<PolyType> DOCUMENT_SOURCE_TYPES = EnumSet.of( PolyType.CHAR, PolyType.VARCHAR, PolyType.TEXT, PolyType.JSON );
    private static final ObjectReader JSON_READER = JsonMapper.builder()
            .enable( DeserializationFeature.FAIL_ON_TRAILING_TOKENS, DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS ).build().reader();


    private DocumentConversions() {
    }


    public static boolean supports( AlgDataType source ) {
        return !source.isStruct() && source.getComponentType() == null && DOCUMENT_SOURCE_TYPES.contains( source.getPolyType() );
    }


    public static PolyValue convert( PolyValue value, PolyType source ) {
        if ( ScalarConversions.isNull( value ) ) {
            return PolyNull.NULL;
        }
        if ( !DOCUMENT_SOURCE_TYPES.contains( source ) ) {
            throw new IllegalArgumentException( "Document conversion requires a text source." );
        }
        try {
            JsonNode json = JSON_READER.readTree( value.asString().value );
            if ( json == null || !json.isObject() ) {
                throw new IllegalArgumentException( "Expected a JSON object." );
            }
            return documentValue( json );
        } catch ( JsonProcessingException e ) {
            throw new IllegalArgumentException( "Enter valid JSON with an object at the root.", e );
        }
    }


    private static PolyValue documentValue( JsonNode json ) {
        return switch ( json.getNodeType() ) {
            case OBJECT -> {
                Map<PolyString, PolyValue> fields = new LinkedHashMap<>();
                json.fields().forEachRemaining( field -> fields.put( PolyString.of( field.getKey() ), documentValue( field.getValue() ) ) );
                yield PolyDocument.ofDocument( fields );
            }
            case ARRAY -> {
                var values = new ArrayList<PolyValue>( json.size() );
                json.forEach( element -> values.add( documentValue( element ) ) );
                yield PolyList.copyOf( values );
            }
            case STRING -> PolyString.of( json.textValue() );
            case BOOLEAN -> PolyBoolean.of( json.booleanValue() );
            case NULL -> PolyNull.NULL;
            case NUMBER -> json.isIntegralNumber() && json.canConvertToInt() ? PolyInteger.of( json.intValue() )
                    : json.isIntegralNumber() && json.canConvertToLong() ? PolyLong.of( json.longValue() ) : PolyBigDecimal.of( json.decimalValue() );
            default -> throw new IllegalArgumentException( "Unsupported JSON value." );
        };
    }

}

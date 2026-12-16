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

package org.polypheny.db.webui.models.mapping;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;

public final class MappingValueConverter {

    private static final ObjectMapper VALUE_MAPPER = new ObjectMapper();


    private MappingValueConverter() {
    }

    /**
     * Converts PolyValue to JsonNode.
     */
    public static JsonNode toJsonValue( PolyValue value ) {
        if ( value == null ) {
            return null;
        }
        try {
            return VALUE_MAPPER.readTree( value.isString() ? value.asString().toQuotedJson() : value.toJson() );
        } catch ( JsonProcessingException e ) {
            throw new IllegalStateException( "Cannot serialize a mapping scalar value.", e );
        }
    }


    /**
     * Converts json node to PolyValue.
     */
    public static PolyValue toPolyValue( JsonNode value, String key ) {
        if ( value == null || value.isMissingNode() ) {
            return null;
        }
        if ( (value.isDouble() || value.isFloat()) && !Double.isFinite( value.doubleValue() ) ) {
            throw MappingError.Validation.fields( Map.of( key, "Enter a finite mapping value." ) );
        }
        if ( value.isNull() ) {
            return PolyNull.NULL;
        }
        if ( value.isTextual() ) {
            return PolyString.of( value.textValue() );
        }
        if ( value.isBoolean() ) {
            return PolyBoolean.of( value.booleanValue() );
        }
        if ( value.isIntegralNumber() ) {
            if ( value.canConvertToInt() ) {
                return PolyInteger.of( value.intValue() );
            }
            if ( value.canConvertToLong() ) {
                return PolyLong.of( value.longValue() );
            }
        }
        if ( value.isNumber() ) {
            return PolyBigDecimal.of( value.decimalValue() );
        }
        throw MappingError.Validation.fields( Map.of( key, "Supply a scalar mapping value." ) );
    }


}

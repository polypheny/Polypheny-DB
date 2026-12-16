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

package org.polypheny.db.algebra.mapping;

import java.util.List;
import java.util.Map;
import org.polypheny.db.catalog.entity.mapping.rules.MappingValueType;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyValue;

/**
 * Checks whether a backend PolyValue is valid for a rule.
 * Validates:
 * - Constant values in relational and document mappings.
 * - Default values in document Copy and Convert rules.
 */
public final class MappingValueValidator {

    private MappingValueValidator() {
    }


    /**
     * Check that value provided and value type is supported
     */
    public static void validateValue( PolyValue value, List<MappingValueType> supportedTypes, String valueName, String ruleName, String key, Map<String, String> errors ) {
        if ( value == null ) {
            errors.put( key, "Specify a " + valueName + " value, including null if intended." );
        } else if ( valueType( value ) == null || !supportedTypes.contains( valueType( value ) ) ) {
            errors.put( key, "Choose a supported " + valueName + " value type for " + ruleName + "." );
        } else if ( PolyType.APPROX_TYPES.contains( value.type ) && !ScalarConversions.isNull( value ) && !Double.isFinite( value.asNumber().doubleValue() ) ) {
            errors.put( key, "Enter a finite number for " + ruleName + "." );
        }
    }

    // helper
    private static MappingValueType valueType( PolyValue value ) {
        return value.isNull() ? MappingValueType.NULL
                : value.isString() ? MappingValueType.STRING
                : value.isNumber() ? MappingValueType.NUMBER
                : value.isBoolean() ? MappingValueType.BOOLEAN : null;
    }

}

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

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.entity.mapping.rules.MappingValueType;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.PolyTypeUtil;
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
     * Converts the supplied default into the target type and checks that it fits the column’s constraints.
     * Returns the default converted to the target type
     */
    public static PolyValue convertRelationalDefault( PolyValue value, AlgDataType target ) {
        if ( ScalarConversions.isNull( value ) ) {
            if ( !target.isNullable() ) {
                throw new IllegalArgumentException( "The default cannot be NULL for a non-nullable target." );
            }
            return null;
        }
        int precision = PolyTypeUtil.resolvePrecision( target.getPolyType(), target.getPrecision() < 0 ? null : target.getPrecision() );
        int scale = PolyTypeUtil.resolveScale( target.getPolyType(), target.getScale() < 0 ? null : target.getScale() );
        if ( List.of( PolyType.CHAR, PolyType.VARCHAR, PolyType.TEXT ).contains( target.getPolyType() ) && precision >= 0 ) {
            var text = ScalarConversions.convert( value, value.type, target.getPolyType(), -1, scale, null ).asString();
            if ( text.value.length() > precision ) {
                throw new IllegalArgumentException( "The default exceeds the target length." );
            }
        }
        if ( PolyType.BINARY_TYPES.contains( target.getPolyType() ) && precision >= 0 ) {
            var binary = ScalarConversions.convert( value, value.type, target.getPolyType(), -1, scale, null ).asBinary();
            if ( binary.value.length > precision ) {
                throw new IllegalArgumentException( "The default exceeds the target length." );
            }
        }
        if ( target.getPolyType() == PolyType.DECIMAL ) {
            BigDecimal number = value.isNumber() ? value.asNumber().bigDecimalValue()
                    : value.isString() ? new BigDecimal( value.asString().value.trim() ) : null;
            if ( number != null && number.stripTrailingZeros().scale() > scale ) {
                throw new IllegalArgumentException( "The default exceeds the target scale of " + scale + "." );
            }
        }
        PolyValue converted = ScalarConversions.convert( value, value.type, target.getPolyType(), precision, scale, null );
        if ( List.of( PolyType.TIME, PolyType.TIMESTAMP ).contains( target.getPolyType() ) && precision >= 0
                && !converted.equals( ScalarConversions.convert( value, value.type, target.getPolyType(), -1, scale, null ) ) ) {
            throw new IllegalArgumentException( "The default exceeds the target precision of " + precision + "." );
        }
        return converted;
    }


    /**
     * Collects user-facing validation errors, then calls convertRelationalDefault()
     * wrapper function
     */
    public static void validateRelationalDefault( PolyValue value, AlgDataType target, List<MappingValueType> supportedTypes,
            String ruleName, String key, Map<String, String> errors ) {
        if ( value == null ) {
            return;
        }
        validateValue( value, supportedTypes, "default", ruleName, key, errors );
        if ( !errors.containsKey( key ) ) {
            try {
                convertRelationalDefault( value, target );
            } catch ( RuntimeException e ) {
                errors.put( key, "Enter a default matching " + target + ": " + e.getMessage() );
            }
        }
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

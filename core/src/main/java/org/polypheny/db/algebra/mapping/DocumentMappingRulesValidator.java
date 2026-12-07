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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.polypheny.db.algebra.type.AlgDataTypeSystem;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.PolyTypeUtil;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyValue;

/**
 * Validates whether the document configured rules form a valid rule set
 */
public final class DocumentMappingRulesValidator {

    public static final List<PolyType> TARGET_TYPES = List.of( PolyType.BOOLEAN, PolyType.INTEGER, PolyType.BIGINT, PolyType.DECIMAL,
            PolyType.DOUBLE, PolyType.VARCHAR, PolyType.DATE, PolyType.TIME, PolyType.TIMESTAMP );


    private DocumentMappingRulesValidator() {
    }


    public static void validate( List<MappingRule> rules ) {
        if ( rules == null || rules.size() > 1000 ) {
            throw MappingError.Validation.fields( Map.of( "rules", "Specify at most 1000 document rules." ) );
        }
        Map<String, String> errors = new LinkedHashMap<>();
        boolean entire = SchemaMapping.hasRule( rules, DocumentCopyEntireMappingRule.class );
        if ( rules.stream().filter( DocumentCopyEntireMappingRule.class::isInstance ).count() > 1 ) {
            errors.put( "rules", "Choose the entire-document mode only once." );
        }
        List<List<String>> targets = new ArrayList<>();
        List<List<String>> expansions = new ArrayList<>();
        for ( int i = 0; i < rules.size(); i++ ) {
            MappingRule rule = rules.get( i );
            String key = "rules." + i;
            if ( rule instanceof DocumentCopyEntireMappingRule ) {
                continue;
            }
            if ( !(rule instanceof DocumentFieldMappingRule field) || RuleRepository.definitionFor( rule.getClass() ).isEmpty() ) {
                errors.put( key, "Choose a supported document field rule." );
                continue;
            }
            List<String> sourcePath = field.sourcePath();
            List<String> targetPath = field.targetPath();
            if ( field instanceof DocumentUnwindFieldMappingRule unwind ) {
                validateDocumentUnwindFieldMappingRule( unwind, expansions, key, errors );
                expansions.add( sourcePath );
            }
            if ( field.supportsSourcePath() ) {
                validatePath( sourcePath, key + ".sourcePath", errors );
            }
            if ( field instanceof DocumentUnwindFieldMappingRule && (sourcePath.contains( "*" ) || targetPath.contains( "*" )) ) {
                errors.put( key + ".sourcePath", "Unwind requires a field path without array traversal." );
            }
            if ( targetPath.stream().filter( "*"::equals ).count() > sourcePath.stream().filter( "*"::equals ).count() ) {
                errors.put( key + ".targetPath", "A target cannot traverse more arrays than its source." );
            }
            if ( field instanceof DocumentConstantMappingRule constant ) {
                validateDocumentConstantMappingRule( constant, key, errors );
            }
            if ( field instanceof DocumentCopyFieldMappingRule copy ) {
                validateDocumentCopyFieldMappingRule( copy, key, errors );
            }
            if ( !field.supportsTargetPath() ) {
                if ( !entire ) {
                    errors.put( key + ".type", "Exclude is only available in entire-document mode." );
                }
            } else {
                validatePath( targetPath, key + ".targetPath", errors );
                if ( rule instanceof DocumentConvertFieldMappingRule conversion ) {
                    validateDocumentConvertFieldMappingRule( conversion, key, errors );
                }
                for ( var other : targets ) {
                    if ( overlaps( targetPath, other ) ) {
                        errors.put( key + ".targetPath", "Target paths must not overlap another field rule's target." );
                    }
                }
                targets.add( targetPath );
            }
        }
        if ( !errors.isEmpty() ) {
            throw MappingError.Validation.fields( errors );
        }
    }


    private static void validatePath( List<String> path, String key, Map<String, String> errors ) {
        if ( path.isEmpty() || path.size() > 32 || path.stream().anyMatch( segment -> segment.isEmpty() || segment.length() > 255
                || segment.indexOf( '\0' ) >= 0 || segment.matches( "[0-9]+" ) ) || path.get( 0 ).equals( "*" ) ) {
            errors.put( key, "Enter a field path with 1–32 nonempty segments. Use [] to traverse an array." );
        }
    }


    private static void validateDocumentUnwindFieldMappingRule( DocumentUnwindFieldMappingRule rule, List<List<String>> expansions, String key, Map<String, String> errors ) {
        for ( var other : expansions ) {
            if ( !rule.sourcePath().equals( other ) && overlaps( rule.sourcePath(), other ) ) {
                errors.put( key + ".sourcePath", "Expansion paths must not overlap another expansion path." );
            }
        }
    }


    private static void validateDocumentConstantMappingRule( DocumentConstantMappingRule rule, String key, Map<String, String> errors ) {
        validateValue( rule.value(), "constant", "Constant", key + ".value", errors );
    }


    private static void validateDocumentCopyFieldMappingRule( DocumentCopyFieldMappingRule rule, String key, Map<String, String> errors ) {
        if ( rule.defaultValue() != null ) {
            validateValue( rule.defaultValue(), "default", "Copy", key + ".defaultValue", errors );
        }
    }


    private static void validateValue( PolyValue value, String valueName, String ruleName, String key, Map<String, String> errors ) {
        if ( value == null ) {
            errors.put( key, "Specify a " + valueName + " value, including null if intended." );
        } else if ( !value.isString() && !value.isNumber() && !value.isBoolean() && !value.isNull() ) {
            errors.put( key, "Choose a string, number, boolean or null " + valueName + " value." );
        } else if ( PolyType.APPROX_TYPES.contains( value.type ) && !ScalarConversions.isNull( value ) && !Double.isFinite( value.asNumber().doubleValue() ) ) {
            errors.put( key, "Enter a finite number for " + ruleName + "." );
        }
    }


    private static void validateDocumentConvertFieldMappingRule( DocumentConvertFieldMappingRule field, String key, Map<String, String> errors ) {
        if ( field.errorAsDefault() && field.defaultValue() != null ) {
            errors.put( key + ".defaultValue", "Choose either a default value or the conversion error." );
        }
        if ( field.defaultValue() != null ) {
            validateValue( field.defaultValue(), "default", "Convert", key + ".defaultValue", errors );
        }
        PolyType type = field.targetType();
        if ( type == null ) {
            errors.put( key + ".targetType", "Choose a target type for Convert." );
            if ( field.precision() != null || field.scale() != null ) {
                errors.put( key + ".targetType", "Choose a target type before setting its parameters." );
            }
            return;
        }
        if ( !TARGET_TYPES.contains( type ) ) {
            errors.put( key + ".targetType", "Choose a supported scalar target type." );
            return;
        }
        var system = AlgDataTypeSystem.DEFAULT;
        int precision = PolyTypeUtil.resolvePrecision( type, field.precision() );
        int minimum = type == PolyType.TIME || type == PolyType.TIMESTAMP ? 0 : 1;
        if ( field.precision() != null && (!type.allowsPrec() || precision < minimum || precision > system.getMaxPrecision( type )) ) {
            errors.put( key + ".precision", "Enter a valid precision or length for the target type." );
        }
        if ( field.scale() != null && (type != PolyType.DECIMAL || field.scale() < 0 || field.scale() > precision
                || field.scale() > system.getMaxScale( type )) ) {
            errors.put( key + ".scale", "Enter a decimal scale between zero and the precision." );
        }
    }


    private static boolean overlaps( List<String> left, List<String> right ) {
        if ( left.isEmpty() || right.isEmpty() ) {
            return false;
        }
        for ( int i = 0; i < Math.min( left.size(), right.size() ); i++ ) {
            if ( !left.get( i ).equals( right.get( i ) ) ) {
                return left.get( i ).equals( "*" ) || right.get( i ).equals( "*" );
            }
        }
        return true;
    }

}

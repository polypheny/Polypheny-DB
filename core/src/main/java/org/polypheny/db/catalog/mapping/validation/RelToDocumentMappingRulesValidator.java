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

package org.polypheny.db.catalog.mapping.validation;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.AlgDataTypeSystem;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RuleFieldsAccessor;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.PolyTypeUtil;

/**
 * Validates rule definitions without requiring a live catalog or reading source records.
 */
public final class RelToDocumentMappingRulesValidator {

    private static final Set<Class<? extends MappingRule>> SUPPORTED_RULES = Set.of(
            RelToDocumentCopyColumnMappingRule.class, RelToDocumentConvertColumnMappingRule.class, DocumentConstantMappingRule.class );

    private RelToDocumentMappingRulesValidator() {
    }


    public static void validateMapping( SchemaMapping mapping ) {
        if ( mapping.kind() != MappingKind.PHYSICAL_TO_LOGICAL || mapping.sourceModel() != DataModel.RELATIONAL || mapping.targetModel() != DataModel.DOCUMENT ) {
            throw MappingError.Unsupported.models( mapping.id(), mapping.sourceModel(), mapping.targetModel() );
        }
        if ( mapping.sourceAllocationId() == null ) {
            throw MappingError.Missing.explicitSourceAllocation( mapping.id() );
        }
        if ( !mapping.includeEmptyDocuments() || !mapping.excludedColumnRules().isEmpty() ) {
            throw MappingError.Validation.fields( Map.of( "rules", "Relational-to-document mappings preserve every source row and use explicit output rules." ) );
        }
        validate( mapping.rules() );
    }


    public static void validate( List<MappingRule> rules ) {
        if ( rules == null || rules.size() > 1000 ) {
            throw MappingError.Validation.fields( Map.of( "rules", "Specify at most 1000 relational-to-document rules." ) );
        }
        Map<String, String> errors = new LinkedHashMap<>();
        List<List<String>> targets = new ArrayList<>();
        for ( int i = 0; i < rules.size(); i++ ) {
            MappingRule rule = rules.get( i );
            String key = "rules." + i;
            if ( rule == null || !SUPPORTED_RULES.contains( rule.getClass() ) ) {
                errors.put( key + ".type", "Choose a relational column Copy, Convert or Constant rule." );
                continue;
            }
            List<String> target = RuleFieldsAccessor.getTargetPath( rule );
            if ( rule instanceof RelToDocumentConvertColumnMappingRule convert ) {
                validateConversion( convert, key, errors );
            } else if ( rule instanceof RelToDocumentCopyColumnMappingRule copy && copy.defaultValue() != null ) {
                MappingValueValidator.validateValue( copy.defaultValue(), RelToDocumentCopyColumnMappingRule.DEFINITION.supportedDefaultTypes(),
                        "default", "Copy", key + ".defaultValue", errors );
            } else if ( rule instanceof DocumentConstantMappingRule constant ) {
                MappingValueValidator.validateValue( constant.value(), DocumentConstantMappingRule.DEFINITION.supportedConstantTypes(),
                        "constant", "Constant", key + ".value", errors );
            }
            if ( rule instanceof RelToDocumentColumnMappingRule column && column.sourceColumnId() < 0 ) {
                errors.put( key + ".sourceColumnId", "Choose a registered source column." );
            }
            MappingDocumentPathValidator.validate( target, key + ".targetPath", errors );
            if ( target.contains( "*" ) ) {
                errors.put( key + ".targetPath", "Use an object field path without array traversal." );
            }
            if ( targets.stream().anyMatch( other -> MappingDocumentPathValidator.conflicts( other, target ) ) ) {
                errors.put( key + ".targetPath", "Target paths must not conflict with another field rule's target." );
            }
            targets.add( target );
        }
        if ( !errors.isEmpty() ) {
            throw MappingError.Validation.fields( errors );
        }
    }


    public static void validateSource( List<MappingRule> rules, Map<Long, AlgDataType> columns, AlgDataTypeFactory factory ) {
        validate( rules );
        Map<String, String> errors = new LinkedHashMap<>();
        for ( int i = 0; i < rules.size(); i++ ) {
            if ( !(rules.get( i ) instanceof RelToDocumentColumnMappingRule column) ) {
                continue;
            }
            String key = "rules." + i;
            AlgDataType source = columns.get( column.sourceColumnId() );
            if ( source == null ) {
                errors.put( key + ".sourceColumnId", "Choose a column from the selected source allocation." );
                continue;
            }
            if ( rules.get( i ) instanceof RelToDocumentConvertColumnMappingRule conversion ) {
                AlgDataType target = conversion.targetDataType( factory );
                if ( !RelToDocumentConversions.supports( source, target ) ) {
                    errors.put( key + ".targetType", "Choose a supported conversion from " + source + "." );
                }
            } else if ( !RelToDocumentCopyColumnMappingRule.SUPPORTED_SOURCE_TYPES.contains( source.getPolyType() ) ) {
                errors.put( key + ".sourceColumnId", "This source type is not supported for document field copying: " + source + "." );
            }
        }
        if ( !errors.isEmpty() ) {
            throw MappingError.Validation.fields( errors );
        }
    }


    private static void validateConversion( RelToDocumentConvertColumnMappingRule rule, String key, Map<String, String> errors ) {
        var definition = RelToDocumentConvertColumnMappingRule.DEFINITION;
        if ( rule.errorAsDefault() && rule.defaultValue() != null ) {
            errors.put( key + ".defaultValue", "Choose either a default value or the conversion error." );
        }
        if ( rule.defaultValue() != null ) {
            MappingValueValidator.validateValue( rule.defaultValue(), definition.supportedDefaultTypes(), "default", "Convert", key + ".defaultValue", errors );
        }
        PolyType type = rule.targetType();
        if ( type == null || !definition.supportedTargetTypes().contains( type ) ) {
            errors.put( key + ".targetType", "Choose a supported target type." );
            return;
        }
        var system = AlgDataTypeSystem.DEFAULT;
        int precision = PolyTypeUtil.resolvePrecision( type, rule.precision() );
        int minimum = type == PolyType.TIME || type == PolyType.TIMESTAMP ? 0 : 1;
        if ( rule.precision() != null && (!type.allowsPrec() || precision < minimum || precision > system.getMaxPrecision( type )) ) {
            errors.put( key + ".precision", "Enter a valid precision or length for the target type." );
        }
        if ( rule.scale() != null && (type != PolyType.DECIMAL || rule.scale() < 0 || rule.scale() > precision
                || rule.scale() > system.getMaxScale( type )) ) {
            errors.put( key + ".scale", "Enter a decimal scale between zero and the precision." );
        }
    }

}


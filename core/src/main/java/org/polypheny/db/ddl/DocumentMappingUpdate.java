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

package org.polypheny.db.ddl;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.polypheny.db.catalog.mapping.validation.DocumentMappingRulesValidator;
import org.polypheny.db.catalog.mapping.validation.MappingValueValidator;
import org.polypheny.db.algebra.mapping.RuleRepository;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingValueType;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;

/**
 * DocumentMappingUpdate is the backend request to create or edit a document mapping.
 * It carries the requested mapping and logical collection names, the expected revision,
 * and the IDs needed to identify the mapping, its source allocation, and its target.
 */
public record DocumentMappingUpdate( long adapterId, long mappingId, String expectedRevision, String mappingName,
                                     String logicalCollectionName, Long targetNamespaceId, Long existingTargetEntityId, Long sourceAllocationId, Rules documentRules ) {

    public DocumentMappingUpdate( long adapterId, long mappingId, String expectedRevision, String mappingName,
            String logicalCollectionName, Long targetNamespaceId, Long existingTargetEntityId, Long sourceAllocationId ) {
        this( adapterId, mappingId, expectedRevision, mappingName, logicalCollectionName, targetNamespaceId, existingTargetEntityId, sourceAllocationId, null );
    }


    public enum Mode {
        ENTIRE_DOCUMENT, SELECTED_FIELDS
    }


    public record Rules( Mode mode, List<Field> fields, Boolean includeEmptyDocuments ) {

        public Rules {
            includeEmptyDocuments = includeEmptyDocuments == null || includeEmptyDocuments;
        }

        public List<MappingRule> toMappingRules() {
            if ( mode == null || fields == null || fields.stream().anyMatch( java.util.Objects::isNull ) ) {
                throw MappingError.Validation.fields( Map.of( "rules", "Choose a document mode and provide its field rules." ) );
            }
            List<MappingRule> rules = new ArrayList<>();
            if ( mode == Mode.ENTIRE_DOCUMENT ) {
                rules.add( new DocumentCopyEntireMappingRule() );
            }
            for ( var field : fields ) {
                rules.add( field.toMappingRule( rules.size() ) );
            }
            DocumentMappingRulesValidator.validate( rules );
            return List.copyOf( rules );
        }


        public static Rules from( SchemaMapping mapping ) {
            return from( mapping.rules(), mapping.includeEmptyDocuments() );
        }


        public static Rules from( List<MappingRule> rules ) {
            return from( rules, true );
        }


        public static Rules from( List<MappingRule> rules, boolean includeEmptyDocuments ) {
            return new Rules( SchemaMapping.hasRule( rules, DocumentCopyEntireMappingRule.class ) ? Mode.ENTIRE_DOCUMENT : Mode.SELECTED_FIELDS,
                    rules.stream().filter( DocumentFieldMappingRule.class::isInstance ).map( Field::from ).toList(), includeEmptyDocuments );
        }
    }

    /**
     * Describes a proposed document field rule using backend values.
     */
    public record Field( String type, List<String> sourcePath, List<String> targetPath,
                         PolyType targetType, Integer precision, Integer scale,
                         PolyValue value, PolyValue defaultValue, Boolean errorAsDefault ) {

        public Field( String type, List<String> sourcePath, List<String> targetPath, PolyType targetType, Integer precision, Integer scale ) {
            this( type, sourcePath, targetPath, targetType, precision, scale, null, null );
        }


        public Field( String type, List<String> sourcePath, List<String> targetPath, PolyType targetType, Integer precision, Integer scale, PolyValue value ) {
            this( type, sourcePath, targetPath, targetType, precision, scale, value, null );
        }


        public Field( String type, List<String> sourcePath, List<String> targetPath, PolyType targetType, Integer precision, Integer scale, PolyValue value, PolyValue defaultValue ) {
            this( type, sourcePath, targetPath, targetType, precision, scale, value, defaultValue, false );
        }


        public Field {
            sourcePath = sourcePath == null ? List.of() : List.copyOf( sourcePath );
            targetPath = targetPath == null ? List.of() : List.copyOf( targetPath );
            errorAsDefault = Boolean.TRUE.equals( errorAsDefault );
        }


        /**
         * Builds a validated mapping rule from the proposed field definition.
         */
        public MappingRule toMappingRule( int index ) {
            validate( index );
            var definition = RuleRepository.definitionForId( type ).orElse( null );
            if ( DocumentCopyFieldMappingRule.DEFINITION.equals( definition ) ) {
                return new DocumentCopyFieldMappingRule( sourcePath, targetPath, defaultValue );
            }
            if ( DocumentConvertFieldMappingRule.DEFINITION.equals( definition ) ) {
                return new DocumentConvertFieldMappingRule( sourcePath, targetPath, targetType, precision, scale, defaultValue, errorAsDefault );
            }
            if ( DocumentUnwindFieldMappingRule.DEFINITION.equals( definition ) ) {
                return new DocumentUnwindFieldMappingRule( sourcePath, targetPath );
            }
            if ( DocumentConstantMappingRule.DEFINITION.equals( definition ) ) {
                return new DocumentConstantMappingRule( targetPath, value );
            }
            return new DocumentExcludeFieldMappingRule( sourcePath );
        }

        /**
         * Creates a command field definition from an existing mapping rule.
         */
        public static Field from( MappingRule rule ) {
            if ( !(rule instanceof DocumentFieldMappingRule field) ) {
                throw MappingError.Validation.fields( Map.of( "rules", "Choose a supported document field rule." ) );
            }
            var definition = RuleRepository.definitionFor( rule.getClass() )
                    .orElseThrow( () -> MappingError.Validation.fields( Map.of( "rules", "Choose a supported document field rule." ) ) );
            if ( rule instanceof DocumentConvertFieldMappingRule conversion ) {
                return new Field( definition.id(), field.sourcePath(), field.targetPath(), conversion.targetType(), conversion.precision(), conversion.scale(),
                        null, conversion.defaultValue(), conversion.errorAsDefault() );
            }
            if ( rule instanceof DocumentConstantMappingRule constant ) {
                return new Field( definition.id(), List.of(), field.targetPath(), null, null, null, constant.value() );
            }
            if ( rule instanceof DocumentCopyFieldMappingRule copy ) {
                return new Field( definition.id(), field.sourcePath(), field.targetPath(), null, null, null,
                        null, copy.defaultValue() );
            }
            return new Field( definition.id(), field.sourcePath(), field.targetPath(), null, null, null );
        }


        private void validate( int index ) {
            String key = "rules." + index;
            Map<String, String> errors = new LinkedHashMap<>();
            var definition = RuleRepository.definitionForId( type ).orElse( null );
            boolean copy = DocumentCopyFieldMappingRule.DEFINITION.equals( definition );
            boolean convert = DocumentConvertFieldMappingRule.DEFINITION.equals( definition );
            boolean exclude = DocumentExcludeFieldMappingRule.DEFINITION.equals( definition );
            boolean unwind = DocumentUnwindFieldMappingRule.DEFINITION.equals( definition );
            boolean constant = DocumentConstantMappingRule.DEFINITION.equals( definition );
            if ( !copy && !convert && !exclude && !unwind && !constant ) {
                errors.put( key + ".type", "Choose Copy, Convert, Exclude, Unwind or Constant." );
            } else if ( definition.supportedTargetTypes().isEmpty() && (targetType != null || precision != null || scale != null) ) {
                errors.put( key + ".targetType", "This rule does not accept a target type or conversion parameters." );
            } else if ( targetType != null && !definition.supportedTargetTypes().contains( targetType ) ) {
                errors.put( key + ".targetType", "Choose a supported target type for " + definition.label() + "." );
            } else if ( exclude && (!targetPath.isEmpty() || targetType != null || precision != null || scale != null) ) {
                errors.put( key, "Excluded fields cannot have a target path or conversion." );
            }
            if ( constant ) {
                if ( !sourcePath.isEmpty() ) {
                    errors.put( key + ".sourcePath", "Constant does not accept a source path." );
                }
                if ( targetType != null || precision != null || scale != null ) {
                    errors.put( key + ".targetType", "Constant uses the value's type and cannot have a conversion." );
                }
                MappingValueValidator.validateValue( value, definition.supportedConstantTypes(), "constant", definition.label(), key + ".value", errors );
            } else if ( value != null ) {
                errors.put( key + ".value", "Only Constant accepts a value." );
            }
            if ( errorAsDefault && (definition == null || !definition.supportedDefaultTypes().contains( MappingValueType.ERROR )) ) {
                errors.put( key + ".defaultValue", "Only Convert can return an error as its default." );
            } else if ( errorAsDefault && defaultValue != null ) {
                errors.put( key + ".defaultValue", "Choose either a default value or the conversion error." );
            }
            if ( defaultValue != null ) {
                if ( definition == null || definition.supportedDefaultTypes().isEmpty() ) {
                    errors.put( key + ".defaultValue", "This rule does not accept a default value." );
                } else {
                    MappingValueValidator.validateValue( defaultValue, definition.supportedDefaultTypes(), "default", definition.label(), key + ".defaultValue", errors );
                }
            }
            if ( !errors.isEmpty() ) {
                throw MappingError.Validation.fields( errors );
            }
        }
    }

}

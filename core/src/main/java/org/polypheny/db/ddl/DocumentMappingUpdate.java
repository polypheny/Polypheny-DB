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

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.polypheny.db.algebra.mapping.DocumentMappingRulesValidator;
import org.polypheny.db.algebra.mapping.RuleRepository;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;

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


    public record Rules( @JsonProperty Mode mode, @JsonProperty List<Field> fields, @JsonProperty Boolean includeEmptyDocuments ) {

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
     * handles the API conversion
     */
    public record Field( @JsonProperty String type, @JsonProperty List<String> sourcePath, @JsonProperty List<String> targetPath,
                         @JsonProperty PolyType targetType, @JsonProperty Integer precision, @JsonProperty Integer scale,
                         @JsonProperty @JsonInclude(JsonInclude.Include.NON_NULL) JsonNode value,
                         @JsonProperty @JsonInclude(JsonInclude.Include.NON_NULL) JsonNode defaultValue,
                         @JsonProperty @JsonInclude(JsonInclude.Include.NON_DEFAULT) Boolean errorAsDefault ) {

        private static final ObjectMapper VALUE_MAPPER = new ObjectMapper();


        public Field( String type, List<String> sourcePath, List<String> targetPath, PolyType targetType, Integer precision, Integer scale ) {
            this( type, sourcePath, targetPath, targetType, precision, scale, null, null );
        }


        public Field( String type, List<String> sourcePath, List<String> targetPath, PolyType targetType, Integer precision, Integer scale, JsonNode value ) {
            this( type, sourcePath, targetPath, targetType, precision, scale, value, null );
        }


        public Field( String type, List<String> sourcePath, List<String> targetPath, PolyType targetType, Integer precision, Integer scale, JsonNode value, JsonNode defaultValue ) {
            this( type, sourcePath, targetPath, targetType, precision, scale, value, defaultValue, false );
        }


        public Field {
            sourcePath = sourcePath == null ? List.of() : List.copyOf( sourcePath );
            targetPath = targetPath == null ? List.of() : List.copyOf( targetPath );
            errorAsDefault = Boolean.TRUE.equals( errorAsDefault );
        }


        /**
         * converts a field definition received from the UI/API into the corresponding backend rule object.
         */
        public MappingRule toMappingRule( int index ) {
            validate( index );
            var definition = RuleRepository.definitionForId( type ).orElse( null );
            if ( DocumentCopyFieldMappingRule.DEFINITION.equals( definition ) ) {
                return new DocumentCopyFieldMappingRule( sourcePath, targetPath, defaultValue == null ? null : toPolyValue( defaultValue ) );
            }
            if ( DocumentConvertFieldMappingRule.DEFINITION.equals( definition ) ) {
                return new DocumentConvertFieldMappingRule( sourcePath, targetPath, targetType, precision, scale, defaultValue == null ? null : toPolyValue( defaultValue ), errorAsDefault );
            }
            if ( DocumentUnwindFieldMappingRule.DEFINITION.equals( definition ) ) {
                return new DocumentUnwindFieldMappingRule( sourcePath, targetPath );
            }
            if ( DocumentConstantMappingRule.DEFINITION.equals( definition ) ) {
                return new DocumentConstantMappingRule( targetPath, toPolyValue( value ) );
            }
            return new DocumentExcludeFieldMappingRule( sourcePath );
        }

        /**
         * create the editor/API representation from existing backend mapping rules
         */
        public static Field from( MappingRule rule ) {
            if ( !(rule instanceof DocumentFieldMappingRule field) ) {
                throw MappingError.Validation.fields( Map.of( "rules", "Choose a supported document field rule." ) );
            }
            var definition = RuleRepository.definitionFor( rule.getClass() )
                    .orElseThrow( () -> MappingError.Validation.fields( Map.of( "rules", "Choose a supported document field rule." ) ) );
            if ( rule instanceof DocumentConvertFieldMappingRule conversion ) {
                return new Field( definition.id(), field.sourcePath(), field.targetPath(), conversion.targetType(), conversion.precision(), conversion.scale(),
                        null, conversion.defaultValue() == null ? null : toJsonValue( conversion.defaultValue() ), conversion.errorAsDefault() );
            }
            if ( rule instanceof DocumentConstantMappingRule constant ) {
                return new Field( definition.id(), List.of(), field.targetPath(), null, null, null, toJsonValue( constant.value() ) );
            }
            if ( rule instanceof DocumentCopyFieldMappingRule copy ) {
                return new Field( definition.id(), field.sourcePath(), field.targetPath(), null, null, null,
                        null, copy.defaultValue() == null ? null : toJsonValue( copy.defaultValue() ) );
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
            } else if ( (copy || unwind) && (targetType != null || precision != null || scale != null) ) {
                errors.put( key + ".targetType", copy ? "Copy preserves the source type. Choose Convert to change it."
                        : "Unwind preserves the element type. Choose Convert to change it." );
            } else if ( exclude && (!targetPath.isEmpty() || targetType != null || precision != null || scale != null) ) {
                errors.put( key, "Excluded fields cannot have a target path or conversion." );
            }
            if ( constant ) {
                if ( !sourcePath.isEmpty() ) {
                    errors.put( key + ".sourcePath", "Constant does not accept a source path." );
                }
                if ( targetType != null || precision != null || scale != null ) {
                    errors.put( key + ".targetType", "Constant uses the value's JSON type and cannot have a conversion." );
                }
                validateValue( value, "constant", "Constant", key + ".value", errors );
            } else if ( value != null ) {
                errors.put( key + ".value", "Only Constant accepts a value." );
            }
            if ( errorAsDefault && !convert ) {
                errors.put( key + ".defaultValue", "Only Convert can return an error as its default." );
            } else if ( errorAsDefault && defaultValue != null ) {
                errors.put( key + ".defaultValue", "Choose either a default value or the conversion error." );
            }
            if ( defaultValue != null ) {
                if ( !copy && !convert ) {
                    errors.put( key + ".defaultValue", "Only Copy and Convert accept a default value." );
                } else {
                    validateValue( defaultValue, "default", copy ? "Copy" : "Convert", key + ".defaultValue", errors );
                }
            }
            if ( !errors.isEmpty() ) {
                throw MappingError.Validation.fields( errors );
            }
        }


        private static void validateValue( JsonNode value, String valueName, String ruleName, String key, Map<String, String> errors ) {
            if ( value == null || value.isMissingNode() ) {
                errors.put( key, "Specify a " + valueName + " value, including null if intended." );
            } else if ( !value.isTextual() && !value.isNumber() && !value.isBoolean() && !value.isNull() ) {
                errors.put( key, "Choose a string, number, boolean or null " + valueName + " value." );
            } else if ( (value.isDouble() || value.isFloat()) && !Double.isFinite( value.doubleValue() ) ) {
                errors.put( key, "Enter a finite number for " + ruleName + "." );
            }
        }


        /**
         * Converts a configured field value into its JSON representation for the UI/API.
         */
        private static JsonNode toJsonValue( PolyValue value ) {
            try {
                return VALUE_MAPPER.readTree( value.isString() ? value.asString().toQuotedJson() : value.toJson() );
            } catch ( JsonProcessingException e ) {
                throw new IllegalStateException( "Cannot serialize a document field value.", e );
            }
        }


        private static PolyValue toPolyValue( JsonNode value ) {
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
            return PolyBigDecimal.of( value.decimalValue() );
        }
    }

}

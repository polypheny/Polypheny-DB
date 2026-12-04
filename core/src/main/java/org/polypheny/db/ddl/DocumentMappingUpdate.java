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

import com.fasterxml.jackson.annotation.JsonProperty;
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
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.type.PolyType;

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


    public record Rules( @JsonProperty Mode mode, @JsonProperty List<Field> fields ) {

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


        public static Rules from( List<MappingRule> rules ) {
            return new Rules( SchemaMapping.hasRule( rules, DocumentCopyEntireMappingRule.class ) ? Mode.ENTIRE_DOCUMENT : Mode.SELECTED_FIELDS,
                    rules.stream().filter( DocumentFieldMappingRule.class::isInstance ).map( Field::from ).toList() );
        }
    }

    /**
     * handles the API conversion
     */
    public record Field( @JsonProperty String type, @JsonProperty List<String> sourcePath, @JsonProperty List<String> targetPath,
                         @JsonProperty PolyType targetType, @JsonProperty Integer precision, @JsonProperty Integer scale ) {

        public Field {
            sourcePath = sourcePath == null ? List.of() : List.copyOf( sourcePath );
            targetPath = targetPath == null ? List.of() : List.copyOf( targetPath );
        }


        public MappingRule toMappingRule( int index ) {
            String key = "rules." + index;
            Map<String, String> errors = new LinkedHashMap<>();
            var definition = RuleRepository.definitionForId( type ).orElse( null );
            boolean copy = DocumentCopyFieldMappingRule.DEFINITION.equals( definition );
            boolean convert = DocumentConvertFieldMappingRule.DEFINITION.equals( definition );
            boolean exclude = DocumentExcludeFieldMappingRule.DEFINITION.equals( definition );
            boolean unwind = DocumentUnwindFieldMappingRule.DEFINITION.equals( definition );
            if ( !copy && !convert && !exclude && !unwind ) {
                errors.put( key + ".type", "Choose Copy, Convert, Exclude or Unwind." );
            } else if ( (copy || unwind) && (targetType != null || precision != null || scale != null) ) {
                errors.put( key + ".targetType", copy ? "Copy preserves the source type. Choose Convert to change it."
                        : "Unwind preserves the element type. Choose Convert to change it." );
            } else if ( exclude && (!targetPath.isEmpty() || targetType != null || precision != null || scale != null) ) {
                errors.put( key, "Excluded fields cannot have a target path or conversion." );
            }
            if ( !errors.isEmpty() ) {
                throw MappingError.Validation.fields( errors );
            }
            if ( copy ) {
                return new DocumentCopyFieldMappingRule( sourcePath, targetPath );
            }
            if ( convert ) {
                return new DocumentConvertFieldMappingRule( sourcePath, targetPath, targetType, precision, scale );
            }
            if ( unwind ) {
                return new DocumentUnwindFieldMappingRule( sourcePath, targetPath );
            }
            return new DocumentExcludeFieldMappingRule( sourcePath );
        }


        public static Field from( MappingRule rule ) {
            if ( !(rule instanceof DocumentFieldMappingRule field) ) {
                throw MappingError.Validation.fields( Map.of( "rules", "Choose a supported document field rule." ) );
            }
            var definition = RuleRepository.definitionFor( rule.getClass() )
                    .orElseThrow( () -> MappingError.Validation.fields( Map.of( "rules", "Choose a supported document field rule." ) ) );
            if ( rule instanceof DocumentConvertFieldMappingRule conversion ) {
                return new Field( definition.id(), field.sourcePath(), field.targetPath(), conversion.targetType(), conversion.precision(), conversion.scale() );
            }
            return new Field( definition.id(), field.sourcePath(), field.targetPath(), null, null, null );
        }
    }

}

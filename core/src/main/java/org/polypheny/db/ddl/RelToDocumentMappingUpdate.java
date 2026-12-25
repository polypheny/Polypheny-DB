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
import java.util.List;
import java.util.Map;
import org.polypheny.db.catalog.mapping.validation.RelToDocumentMappingRulesValidator;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RuleFieldsAccessor;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;

/**
 * A complete proposed row-to-document mapping, including its fixed physical source.
 */
public record RelToDocumentMappingUpdate( long adapterId, long mappingId, String expectedRevision, String mappingName,
                                          String logicalCollectionName, Long targetNamespaceId, long sourceAllocationId,
                                          List<ColumnField> columns, List<DocumentConstantMappingRule> constants ) {

    public List<MappingRule> toMappingRules() {
        if ( columns == null || constants == null || columns.stream().anyMatch( java.util.Objects::isNull )
                || constants.stream().anyMatch( java.util.Objects::isNull ) ) {
            throw MappingError.Validation.fields( Map.of( "rules", "Provide the column fields and constants, including empty lists if intended." ) );
        }
        List<MappingRule> rules = new ArrayList<>();
        for ( var column : columns ) {
            if ( !column.excluded() ) {
                if ( column.targetType() == null ) {
                    if ( column.precision() != null || column.scale() != null || column.errorAsDefault() ) {
                        throw MappingError.Validation.fields( Map.of( "rules", "Copy does not accept conversion parameters or conversion errors as defaults." ) );
                    }
                    rules.add( new RelToDocumentCopyColumnMappingRule( column.sourceColumnId(), column.targetPath(), column.defaultValue() ) );
                } else {
                    rules.add( new RelToDocumentConvertColumnMappingRule( column.sourceColumnId(), column.targetPath(), column.targetType(),
                            column.precision(), column.scale(), column.defaultValue(), column.errorAsDefault() ) );
                }
            }
        }
        rules.addAll( constants );
        RelToDocumentMappingRulesValidator.validate( rules );
        return List.copyOf( rules );
    }


    public static List<ColumnField> columnsFrom( List<MappingRule> rules ) {
        return rules.stream().filter( RelToDocumentColumnMappingRule.class::isInstance ).map( rule -> {
            var column = (RelToDocumentColumnMappingRule) rule;
            if ( rule instanceof RelToDocumentConvertColumnMappingRule convert ) {
                return new ColumnField( column.sourceColumnId(), column.targetPath(), false, convert.targetType(), convert.precision(),
                        convert.scale(), convert.defaultValue(), convert.errorAsDefault() );
            }
            return new ColumnField( column.sourceColumnId(), column.targetPath(), false, null, null, null, RuleFieldsAccessor.getDefaultValue( rule ), false );
        } ).toList();
    }


    public static List<DocumentConstantMappingRule> constantsFrom( List<MappingRule> rules ) {
        return rules.stream().filter( DocumentConstantMappingRule.class::isInstance ).map( DocumentConstantMappingRule.class::cast ).toList();
    }


    public record ColumnField( long sourceColumnId, List<String> targetPath, boolean excluded, PolyType targetType,
                               Integer precision, Integer scale, PolyValue defaultValue, boolean errorAsDefault ) {

        public ColumnField( long sourceColumnId, List<String> targetPath ) {
            this( sourceColumnId, targetPath, false, null, null, null, null, false );
        }

    }

}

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
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import org.polypheny.db.catalog.mapping.validation.MappingValueValidator;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.mapping.rules.RelConstantColumnMappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;


/**
 * Backend command object carrying the user’s requested mapping changes.
 * */
public record RelMappingUpdate(
        long adapterId,
        long mappingId,
        String expectedRevision,
        String mappingName,
        String logicalTableName,
        List<ColumnUpdate> columns,
        Long targetNamespaceId,
        Long existingTargetEntityId,
        Long sourceAllocationId,
        List<ConstantColumn> constants ) {

    public RelMappingUpdate {
        constants = constants == null ? null : Collections.unmodifiableList( new ArrayList<>( constants ) );
    }

    public RelMappingUpdate( long adapterId, long mappingId, String expectedRevision, String mappingName, String logicalTableName,
            List<ColumnUpdate> columns, Long targetNamespaceId, Long existingTargetEntityId, Long sourceAllocationId ) {
        this( adapterId, mappingId, expectedRevision, mappingName, logicalTableName, columns, targetNamespaceId, existingTargetEntityId, sourceAllocationId, null );
    }

    public record ConstantColumn( Long logicalColumnId, String logicalName, PolyValue value ) {

        public ConstantColumn {
            // Normalize numbers so saving a value again does not change the inferred SQL schema.
            if ( value != null && value.isNumber() && !ScalarConversions.isNull( value )
                    && (!PolyType.APPROX_TYPES.contains( value.type ) || Double.isFinite( value.asNumber().doubleValue() )) ) {
                var number = value.asNumber().bigDecimalValue().stripTrailingZeros();
                if ( number.scale() <= 0 && number.compareTo( BigDecimal.valueOf( Long.MIN_VALUE ) ) >= 0
                        && number.compareTo( BigDecimal.valueOf( Long.MAX_VALUE ) ) <= 0 ) {
                    long integer = number.longValueExact();
                    value = integer >= Integer.MIN_VALUE && integer <= Integer.MAX_VALUE
                            ? PolyInteger.of( (int) integer ) : PolyLong.of( integer );
                } else {
                    value = PolyBigDecimal.of( number );
                }
            }
        }

        public PolyValue validatedValue( String key ) {
            var errors = new LinkedHashMap<String, String>();
            MappingValueValidator.validateValue( value, RelConstantColumnMappingRule.DEFINITION.supportedConstantTypes(), "constant", "Constant", key + ".value", errors );
            if ( !errors.isEmpty() ) {
                throw MappingError.Validation.fields( errors );
            }
            return value;
        }

        public PolyType type() {
            // SQL NULL still needs a concrete nullable column type.
            return value.isNull() ? PolyType.VARCHAR : value.type;
        }

        public Integer precision() {
            if ( type() != PolyType.DECIMAL ) {
                return null;
            }
            var number = value.asNumber().bigDecimalValue();
            return Math.max( 1, Math.max( number.precision() - Math.min( 0, number.scale() ), number.scale() ) );
        }

        public Integer scale() {
            return type() == PolyType.DECIMAL ? Math.max( 0, value.asNumber().bigDecimalValue().scale() ) : null;
        }

        public static ConstantColumn from( RelConstantColumnMappingRule rule, LogicalColumn column ) {
            return new ConstantColumn( column.id, column.name, rule.value() );
        }
    }

    public RelMappingUpdate( long adapterId, long mappingId, String expectedRevision, String mappingName, String logicalTableName,
            List<ColumnUpdate> columns, Long targetNamespaceId ) {
        this( adapterId, mappingId, expectedRevision, mappingName, logicalTableName, columns, targetNamespaceId, null, null );
    }

    public RelMappingUpdate( long adapterId, long mappingId, String expectedRevision, String mappingName, String logicalTableName, List<ColumnUpdate> columns ) {
        this( adapterId, mappingId, expectedRevision, mappingName, logicalTableName, columns, null );
    }

    public record ColumnUpdate( @JsonProperty(value = "logicalColumnId", required = true) long logicalColumnId,
                              @JsonProperty(value = "logicalName", required = true) String logicalName,
                              Boolean included, PolyType targetType, Boolean targetNullable, Integer targetPrecision, Integer targetScale, String ruleType, PolyValue defaultValue, boolean errorAsDefault ) {

        public ColumnUpdate( long logicalColumnId, String logicalName, Boolean included, PolyType targetType, Boolean targetNullable,
                Integer targetPrecision, Integer targetScale ) {
            this( logicalColumnId, logicalName, included, targetType, targetNullable, targetPrecision, targetScale, null, null, false );
        }

        public ColumnUpdate( long logicalColumnId, String logicalName, Boolean included, PolyType targetType, Boolean targetNullable ) {
            this( logicalColumnId, logicalName, included, targetType, targetNullable, null, null );
        }

        public ColumnUpdate( long logicalColumnId, String logicalName, Boolean included ) {
            this( logicalColumnId, logicalName, included, null, null );
        }

        public ColumnUpdate( long logicalColumnId, String logicalName ) {
            this( logicalColumnId, logicalName, null );
        }

        public boolean changesTypeOrNullability() {
            return targetType != null || targetNullable != null;
        }
    }

}

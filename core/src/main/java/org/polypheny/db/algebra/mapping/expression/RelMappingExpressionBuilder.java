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

package org.polypheny.db.algebra.mapping.expression;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import lombok.Getter;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.RelColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.catalog.mapping.binding.RelMappingBinding;


/**
 * The context resolves a source field by column ID within the selected allocation’s input.
 * It uses:
 * - Allocation metadata from RelMappingBinding to validate the column.
 * - The actual input schema to determine the column’s position and type.
 */
public final class RelMappingExpressionBuilder {

    @Getter
    private final SchemaMapping mapping;
    @Getter
    private final RelMappingBinding binding;
    @Getter
    private final RexBuilder rexBuilder;
    private final Map<Long, AlgDataTypeField> inputFields;
    private final Snapshot snapshot;
    private final AlgDataType targetType;
    private final Map<Long, AlgDataTypeField> targetFields;
    @Getter
    private final List<RelColumnMappingRule> fieldRules;


    public RelMappingExpressionBuilder( SchemaMapping mapping, RelMappingBinding binding, AlgDataType inputType, RexBuilder rexBuilder, Snapshot snapshot ) {
        this( mapping, binding, inputType, null, rexBuilder, snapshot );
    }


    public RelMappingExpressionBuilder( SchemaMapping mapping, RelMappingBinding binding, AlgDataType inputType, AlgDataType targetType,
            RexBuilder rexBuilder, Snapshot snapshot ) {
        binding.validate( mapping );
        this.mapping = mapping;
        this.binding = binding;
        this.rexBuilder = rexBuilder;
        this.snapshot = snapshot;
        Map<Long, AlgDataTypeField> fields = new HashMap<>();
        for ( AlgDataTypeField field : inputType.getFields() ) {
            if ( field.getId() == null ) {
                throw MappingError.Missing.fieldId( mapping.id(), field.getName(), binding.allocationId() );
            }
            if ( fields.putIfAbsent( field.getId(), field ) != null ) {
                throw MappingError.Duplicate.inputFieldId( mapping.id(), field.getId(), binding.allocationId() );
            }
        }
        inputFields = Map.copyOf( fields );
        this.targetType = targetType;
        if ( targetType == null ) {
            targetFields = Map.of();
            fieldRules = List.of();
            return;
        }
        Map<Long, AlgDataTypeField> targets = new HashMap<>();
        for ( var field : targetType.getFields() ) {
            if ( field.getId() != null ) {
                targets.put( field.getId(), field );
            }
        }
        targetFields = Map.copyOf( targets );
        Map<Long, RelColumnMappingRule> rules = new LinkedHashMap<>();
        for ( var rule : mapping.rules() ) {
            if ( !(rule instanceof RelColumnMappingRule columnRule) ) {
                throw MappingError.Unsupported.rule( mapping.id(), rule.getClass().getName() );
            }
            if ( rules.putIfAbsent( columnRule.targetLogicalColumnId(), columnRule ) != null ) {
                throw MappingError.Duplicate.logicalColumn( mapping.id(), columnRule.targetLogicalColumnId() );
            }
        }
        fieldRules = List.copyOf( rules.values() );
    }


    public AlgDataTypeField resolveTargetField( long columnId ) {
        return targetFields.get( columnId );
    }


    /** Orders expressions supplied in mapping-rule order into logical target-column order. */
    public List<RexNode> project( List<RexNode> fields ) {
        Objects.requireNonNull( targetType, "Relational projections require a target type." );
        var projectedRules = fieldRules.stream().filter( rule -> targetFields.containsKey( rule.targetLogicalColumnId() ) ).toList();
        if ( fields.size() != projectedRules.size() ) {
            throw new IllegalArgumentException( "Each requested mapping rule must produce one field expression." );
        }
        Map<Long, RexNode> expressions = new HashMap<>();
        for ( int i = 0; i < fields.size(); i++ ) {
            expressions.put( projectedRules.get( i ).targetLogicalColumnId(), fields.get( i ) );
        }

        List<RexNode> projects = new ArrayList<>();
        for ( AlgDataTypeField targetField : targetType.getFields() ) {
            RexNode expression = targetField.getId() == null ? null : expressions.get( targetField.getId() );
            if ( expression == null ) {
                throw MappingError.Missing.requestedColumnRule( mapping.id(), binding.allocationId() );
            }
            projects.add( expression );
        }
        return projects;
    }


    public String getTargetTableName() {
        Objects.requireNonNull( snapshot, "Mapping conversions require a catalog snapshot." );
        var table = snapshot.rel().getTable( mapping.targetEntityId() )
                .orElseThrow( () -> MappingError.Missing.target( mapping.id(), mapping.targetEntityId() ) );
        return snapshot.getNamespace( table.namespaceId )
                .orElseThrow( () -> MappingError.Missing.namespace( mapping.id(), table.namespaceId ) ).name + "." + table.name;
    }

    /**
     * Finds the requested column in the actual input
     */
    public AlgDataTypeField resolveSourceField( long columnId ) {
        PhysicalColumn registered = binding.columns().get( columnId );
        AlgDataTypeField field = inputFields.get( columnId );
        if ( registered == null || field == null ) {
            throw MappingError.Missing.sourceField( mapping.id(), columnId, binding.allocationId() );
        }
        if ( !Objects.equals( registered.logicalName, field.getName() )
                || !registered.getAlgDataType( rexBuilder.getTypeFactory() ).equals( field.getType() ) ) {
            throw MappingError.Algebra.sourceFieldMismatch( mapping.id(), columnId, binding.allocationId() );
        }
        return field;
    }


    /**
     * Checks adapter field names before the input is registered with the planner.
     */
    public void validatePhysicalNames() {
        for ( AlgDataTypeField field : inputFields.values() ) {
            PhysicalColumn registered = binding.columns().get( field.getId() );
            if ( registered != null && !Objects.equals( registered.name, field.getPhysicalName() ) ) {
                throw MappingError.Algebra.physicalNameMismatch( mapping.id(), field.getPhysicalName(), registered.name, field.getId(), binding.allocationId() );
            }
        }
    }

}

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
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.catalog.entity.mapping.rules.RelConvertColumnMappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.PolyTypeUtil;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.algebra.mapping.expression.RelMappingExpressionBuilder;
import org.polypheny.db.catalog.mapping.validation.MappingValueValidator;

/**
 * Turns a column conversion rule into an expression the query can execute.
 */
public final class RelConvertColumnTransformer implements RelColumnMappingTransformer<RelConvertColumnMappingRule> {

    @Override
    public RexNode transform( RelConvertColumnMappingRule rule, AlgDataTypeField targetField, RelMappingExpressionBuilder expressionBuilder ) {
        AlgDataTypeField source = expressionBuilder.resolveSourceField( rule.targetLogicalColumnId() );
        AlgDataType targetType = targetField.getType();
        if ( !RelConvertColumnMappingRule.supports( source.getType(), targetType ) ) {
            throw MappingError.Unsupported.conversion( expressionBuilder.getMapping().id(), targetField.getName(), source.getType(), targetType );
        }
        return project( source, targetField, rule.defaultValue(), expressionBuilder );
    }


    static RexNode project( AlgDataTypeField source, AlgDataTypeField target, PolyValue defaultValue, RelMappingExpressionBuilder expressionBuilder ) {
        var rex = expressionBuilder.getRexBuilder();
        RexNode input = rex.makeInputRef( source.getType(), source.getIndex() );
        // build REL_MAPPING_CONVERT expression, that planner adds to projection
        var factory = rex.getTypeFactory();
        var defaultType = factory.createArrayType( factory.createTypeWithNullability( factory.createPolyType( PolyType.ANY ), true ), -1 );
        PolyValue converted = defaultValue == null ? null : MappingValueValidator.convertRelationalDefault( defaultValue, target.getType() );
        return rex.makeCall( target.getType(), OperatorRegistry.get( OperatorName.REL_MAPPING_CONVERT ), input, rex.makeLiteral( target.getName() ),
                rex.makeLiteral( expressionBuilder.getMapping().name() ), rex.makeLiteral( expressionBuilder.getTargetTableName() ),
                rex.makeArray( defaultType, defaultValue == null ? List.of() : List.of( converted == null ? PolyNull.NULL : converted ) ) );
    }


    public static PolyValue convert( PolyValue value, PolyString column, String mappingName, String targetTableName, String sourceType, String targetType,
            PolyType source, PolyType target, int precision, int scale, boolean sameType, boolean nullable, PolyList<PolyValue> defaultValue, DataContext context ) {
        if ( ScalarConversions.isNull( value ) ) {
            if ( !nullable ) {
                if ( !defaultValue.isEmpty() ) {
                    return defaultValue.get( 0 );
                }
                throw MappingError.Execution.nullNotAllowed( mappingName, targetTableName, column.value, sourceType, targetType );
            }
            return null;
        }
        if ( sameType ) {
            return value;
        }
        try {
            return ScalarConversions.convert( value, source, target, precision, scale, context );
        } catch ( RuntimeException e ) {
            if ( !defaultValue.isEmpty() ) {
                return ScalarConversions.isNull( defaultValue.get( 0 ) ) ? null : defaultValue.get( 0 );
            }
            throw MappingError.Execution.conversionFailed( mappingName, targetTableName, column.value, value, sourceType, targetType, e );
        }
    }


    public static PolyValue convert( PolyValue value, PolyString column, String mappingName, String targetTableName, AlgDataType source, AlgDataType target,
            PolyList<PolyValue> defaultValue, DataContext context ) {
        return convert( value, column, mappingName, targetTableName, source.toString(), target.toString(),
                source.getPolyType(), target.getPolyType(), target.getPrecision(), target.getScale(),
                PolyTypeUtil.equalSansNullability( context.getTypeFactory(), source, target ), target.isNullable(), defaultValue, context );
    }

}

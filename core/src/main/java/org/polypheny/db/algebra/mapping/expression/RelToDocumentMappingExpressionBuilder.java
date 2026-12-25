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
import java.util.List;
import java.util.Objects;
import lombok.Getter;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.PolyTypeUtil;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentConstructOperator;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentConvertOperator;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentCopyOperator;
import org.polypheny.db.algebra.mapping.RelToDocumentFieldTransformers;
import org.polypheny.db.catalog.mapping.binding.RelToDocumentMappingBinding;
import org.polypheny.db.catalog.mapping.validation.RelToDocumentMappingRulesValidator;

/**
 * Compiles source column references directly into a single document projection.
 */
public final class RelToDocumentMappingExpressionBuilder {

    private final SchemaMapping mapping;
    private final RelToDocumentMappingBinding binding;
    private final AlgDataType inputType;
    @Getter
    private final RexBuilder rexBuilder;


    public RelToDocumentMappingExpressionBuilder( SchemaMapping mapping, RelToDocumentMappingBinding binding, AlgDataType inputType, RexBuilder rexBuilder ) {
        RelToDocumentMappingRulesValidator.validateMapping( mapping );
        if ( mapping.id() != binding.mappingId() || !Objects.equals( mapping.sourceAllocationId(), binding.allocationId() ) ) {
            throw MappingError.Algebra.allocationMismatch( mapping.id(), binding.allocationId() );
        }
        this.mapping = mapping;
        this.binding = binding;
        this.inputType = inputType;
        this.rexBuilder = rexBuilder;
        var types = new HashMap<Long, AlgDataType>();
        binding.columns().forEach( ( id, column ) -> types.put( id, column.getAlgDataType( rexBuilder.getTypeFactory() ) ) );
        RelToDocumentMappingRulesValidator.validateSource( mapping.rules(), types, rexBuilder.getTypeFactory() );
    }


    public RexNode readColumn( long columnId ) {
        var field = resolveSourceField( binding, columnId, inputType, rexBuilder.getTypeFactory() );
        return rexBuilder.makeInputRef( field.getType(), field.getIndex() );
    }


    public static AlgDataTypeField resolveSourceField( RelToDocumentMappingBinding binding, long columnId, AlgDataType inputType, AlgDataTypeFactory factory ) {
        var column = binding.columns().get( columnId );
        var matches = inputType.getFields().stream().filter( field -> Objects.equals( field.getId(), columnId ) ).toList();
        if ( column == null || matches.size() != 1 ) {
            throw MappingError.Missing.sourceField( binding.mappingId(), columnId, binding.allocationId() );
        }
        var field = matches.get( 0 );
        if ( !Objects.equals( column.logicalName, field.getName() ) || !column.getAlgDataType( factory ).equals( field.getType() ) ) {
            throw MappingError.Algebra.sourceFieldMismatch( binding.mappingId(), columnId, binding.allocationId() );
        }
        return field;
    }


    public RexNode convert( RelToDocumentConvertColumnMappingRule rule ) {
        RexNode input = readColumn( rule.sourceColumnId() );
        var column = binding.columns().get( rule.sourceColumnId() );
        var factory = rexBuilder.getTypeFactory();
        var defaultsType = factory.createArrayType( factory.createTypeWithNullability( factory.createPolyType( PolyType.ANY ), true ), -1 );
        return rexBuilder.makeCall( factory.createTypeWithNullability( factory.createPolyType( PolyType.ANY ), true ),
                RelToDocumentConvertOperator.INSTANCE,
                input, rexBuilder.makeLiteral( input.getType().getPolyType().name() ), rexBuilder.makeLiteral( rule.targetType().name() ),
                rexBuilder.makeLiteral( PolyInteger.of( PolyTypeUtil.resolvePrecision( rule.targetType(), rule.precision() ) ) ),
                rexBuilder.makeLiteral( PolyInteger.of( PolyTypeUtil.resolveScale( rule.targetType(), rule.scale() ) ) ),
                rexBuilder.makeLiteral( mapping.name() ), rexBuilder.makeLiteral( column.logicalName ),
                rexBuilder.makeLiteral( String.join( ".", rule.targetPath() ) ),
                rexBuilder.makeArray( defaultsType, rule.defaultValue() == null ? List.of() : List.of( rule.defaultValue() ) ),
                rexBuilder.makeLiteral( rule.errorAsDefault() ) );
    }


    public RexNode copy( RelToDocumentCopyColumnMappingRule rule ) {
        RexNode input = readColumn( rule.sourceColumnId() );
        if ( rule.defaultValue() == null ) {
            return input;
        }
        RexNode fallback = ScalarConversions.isNull( rule.defaultValue() ) ? rexBuilder.constantNull() : rexBuilder.makeLiteral( rule.defaultValue() );
        var outputType = rexBuilder.getTypeFactory().createTypeWithNullability( rexBuilder.getTypeFactory().createPolyType( PolyType.ANY ), true );
        return rexBuilder.makeCall( outputType, RelToDocumentCopyOperator.INSTANCE, input, fallback );
    }


    public RexNode project() {
        var fields = mapping.rules().stream().map( rule -> RelToDocumentFieldTransformers.DEFAULT.transform( rule, this ) ).toList();
        var factory = rexBuilder.getTypeFactory();
        var pathType = factory.createArrayType( factory.createPolyType( PolyType.VARCHAR, 255 ), -1 );
        var pathsType = factory.createArrayType( pathType, -1 );
        var paths = fields.stream().<PolyValue>map( field -> PolyList.copyOf( field.targetPath().stream().map( PolyString::of ).toList() ) ).toList();
        List<RexNode> operands = new ArrayList<>( List.of( rexBuilder.makeArray( pathsType, paths ) ) );
        fields.forEach( field -> operands.add( field.value() ) );
        return rexBuilder.makeCall( DocumentType.ofId().getFields().get( 0 ).getType(), RelToDocumentConstructOperator.INSTANCE, operands );
    }

}


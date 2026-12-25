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
import java.util.Comparator;
import java.util.List;
import lombok.Getter;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.PolyTypeUtil;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.algebra.mapping.DocumentFieldMappingTransformationResult;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingConvertOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingCopyOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingProjectOperator;
import org.polypheny.db.catalog.mapping.binding.DocumentMappingBinding;


/**
 * Provides shared context and helpers for building document field expressions
 * and assembling the final mapped document projection.
 */
public final class DocumentMappingExpressionBuilder {

    @Getter
    private final SchemaMapping mapping;
    @Getter
    private final RexBuilder rexBuilder;
    @Getter
    private final AlgDataType fieldType;
    private final RexNode source;
    private final AlgDataType pathType;


    public DocumentMappingExpressionBuilder( SchemaMapping mapping, AlgDataType inputType, RexBuilder rexBuilder ) {
        DocumentMappingBinding.validateRules( mapping );
        this.mapping = mapping;
        this.rexBuilder = rexBuilder;
        // document containing the data
        source = rexBuilder.makeInputRef( inputType.getFields().get( 0 ).getType(), 0 );
        var factory = rexBuilder.getTypeFactory();
        fieldType = factory.createArrayType( factory.createTypeWithNullability( factory.createPolyType( PolyType.ANY ), true ), -1 );
        pathType = factory.createArrayType( factory.createPolyType( PolyType.VARCHAR, 255 ), -1 );
    }


    public RexNode readSourceField( List<String> path ) {
        var operands = new ArrayList<>( List.of( source, path( path ), rexBuilder.makeArray( fieldType, List.of() ) ) );
        if ( mapping.hasRule( DocumentCopyEntireMappingRule.class ) ) {
            operands.add( rexBuilder.makeLiteral( true ) );
        }
        return rexBuilder.makeCall( fieldType, DocumentMappingCopyOperator.INSTANCE, operands );
    }


    public RexNode readFieldOrDocument( List<String> path ) {
        var fallback = rexBuilder.makeCall( fieldType, OperatorRegistry.get( OperatorName.ARRAY_VALUE_CONSTRUCTOR ), List.of( source ) );
        var value = rexBuilder.makeCall( fieldType, DocumentMappingCopyOperator.INSTANCE, source, path( path ), fallback );
        return rexBuilder.makeCall( source.getType(), OperatorRegistry.get( OperatorName.ITEM ),
                List.of( value, rexBuilder.makeLiteral( PolyInteger.of( 1 ) ) ) );
    }


    public RexNode copy( DocumentCopyFieldMappingRule rule ) {
        return copy( rule.sourcePath(), rule.defaultValue() );
    }


    private RexNode copy( List<String> path, PolyValue defaultValue ) {
        return rexBuilder.makeCall( fieldType, DocumentMappingCopyOperator.INSTANCE,
                source, path( path ), rexBuilder.makeArray( fieldType, defaultValue == null ? List.of() : List.of( defaultValue ) ) );
    }


    public RexNode exclude() {
        return rexBuilder.makeArray( fieldType, List.of() );
    }


    public RexNode convert( DocumentConvertFieldMappingRule rule ) {
        return rexBuilder.makeCall( fieldType, DocumentMappingConvertOperator.INSTANCE,
                readSourceField( rule.sourcePath() ), path( rule.sourcePath() ), rexBuilder.makeLiteral( rule.targetType().name() ),
                rexBuilder.makeLiteral( PolyInteger.of( PolyTypeUtil.resolvePrecision( rule.targetType(), rule.precision() ) ) ),
                rexBuilder.makeLiteral( PolyInteger.of( PolyTypeUtil.resolveScale( rule.targetType(), rule.scale() ) ) ),
                rexBuilder.makeLiteral( mapping.name() ),
                rexBuilder.makeArray( fieldType, rule.defaultValue() == null ? List.of() : List.of( rule.defaultValue() ) ),
                rexBuilder.makeLiteral( rule.errorAsDefault() ) );
    }


    public RexNode project( List<DocumentFieldMappingTransformationResult> fields ) {
        boolean entire = mapping.hasRule( DocumentCopyEntireMappingRule.class );
        if ( entire && fields.isEmpty() ) {
            return source;
        }
        List<List<String>> pathsToRemove = new ArrayList<>();
        for ( var field : fields ) {
            pathsToRemove.addAll( field.pathsToRemove() );
        }
        // orders writes by target-path depth: parent fields first, child fields afterward
        fields = fields.stream().sorted( Comparator.comparingInt( field -> field.targetPath().size() ) ).toList();
        var targetPaths = fields.stream().map( DocumentFieldMappingTransformationResult::targetPath ).toList();
        var sortedPathsToRemove = pathsToRemove.stream().distinct().sorted( Comparator.comparingInt( List::size ) ).toList();
        List<RexNode> operands = new ArrayList<>( List.of( source, rexBuilder.makeLiteral( entire ),
                paths( sortedPathsToRemove ), paths( targetPaths ), rexBuilder.makeLiteral( mapping.name() ) ) );
        operands.addAll( fields.stream().map( DocumentFieldMappingTransformationResult::expression ).toList() );
        return rexBuilder.makeCall( source.getType(), DocumentMappingProjectOperator.INSTANCE, operands );
    }


    private RexNode path( List<String> path ) {
        return rexBuilder.makeArray( pathType, path.stream().<PolyValue>map( PolyString::of ).toList() );
    }


    private RexNode paths( List<List<String>> paths ) {
        var type = rexBuilder.getTypeFactory().createArrayType( pathType, -1 );
        return rexBuilder.makeArray( type, paths.stream().<PolyValue>map( path -> PolyList.copyOf( path.stream().map( PolyString::of ).toList() ) ).toList() );
    }

}


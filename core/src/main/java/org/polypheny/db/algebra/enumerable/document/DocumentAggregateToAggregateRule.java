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

package org.polypheny.db.algebra.enumerable.document;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.core.LaxAggregateCall;
import org.polypheny.db.algebra.core.document.DocumentAggregate.OutputMode;
import org.polypheny.db.algebra.enumerable.EnumerableConvention;
import org.polypheny.db.algebra.enumerable.EnumerableProject;
import org.polypheny.db.algebra.logical.document.LogicalDocumentAggregate;
import org.polypheny.db.algebra.logical.document.LogicalDocumentProject;
import org.polypheny.db.algebra.logical.relational.LogicalRelAggregate;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.plan.AlgOptRule;
import org.polypheny.db.plan.AlgOptRuleCall;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNameRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.util.ImmutableBitSet;

public class DocumentAggregateToAggregateRule extends AlgOptRule {

    public static final DocumentAggregateToAggregateRule INSTANCE = new DocumentAggregateToAggregateRule();


    public DocumentAggregateToAggregateRule() {
        super( operand( LogicalDocumentAggregate.class, any() ), DocumentAggregateToAggregateRule.class.getSimpleName() );
    }


    /**
     * Replaces a doc aggregate with the project + aggregate + project
     *
     * @param call Rule call
     */
    @Override
    public void onMatch( AlgOptRuleCall call ) {
        LogicalDocumentAggregate alg = call.alg( 0 );
        if ( alg.getOutputMode() == OutputMode.GROUP
                && alg.aggCalls.stream().allMatch( EnumerableDocumentAggregate::supports ) ) {
            var traits = alg.getTraitSet().replace( EnumerableConvention.INSTANCE );
            AlgNode input = convert( alg.getInput(), alg.getInput().getTraitSet().replace( EnumerableConvention.INSTANCE ) );
            call.transformTo( new EnumerableDocumentAggregate( alg.getCluster(), traits, input, alg.getGroup().orElse( null ), alg.aggCalls ) );
            return;
        }

        AlgBuilder builder = call.builder();
        List<RexNode> nodes = new ArrayList<>();
        List<String> names = new ArrayList<>();
        RexIndexRef parent = builder.getRexBuilder().makeInputRef( alg.getInput(), 0 );

        ImmutableBitSet groupSet = ImmutableBitSet.of();
        if ( alg.getGroup().isPresent() ) {
            groupSet = ImmutableBitSet.of( List.of( 0 ) );
            String groupKey = alg.getGroup().get().getName();
            RexNode node = builder.getRexBuilder().makeCall(
                    DocumentType.ofId(),
                    OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_QUERY_VALUE ),
                    parent,
                    builder.getRexBuilder().makeArray( builder.getTypeFactory().createArrayType( builder.getTypeFactory().createPolyType( PolyType.CHAR, 255 ), -1 ),
                            PolyList.copyOf( Arrays.stream( groupKey.split( "\\." ) ).map( o -> (PolyValue) PolyString.of( o ) ).toList() ) ) );
            nodes.add( node );
            names.add( DocumentType.DOCUMENT_ID );
        } else if ( alg.getOutputMode() != OutputMode.GLOBAL ) {
            // A constant group key makes an empty input produce no group. A global COUNT still returns zero.
            groupSet = ImmutableBitSet.of( 0 );
            nodes.add( new RexLiteral( PolyDocument.ofUnset(), DocumentType.ofDoc(), PolyType.DOCUMENT ) );
            names.add( alg.getOutputMode() == OutputMode.GROUP ? DocumentType.DOCUMENT_ID : "$group" );
        }

        for ( LaxAggregateCall agg : alg.aggCalls ) {
            RexNode node = RexIndexRef.of( 0, DocumentType.ofDoc() );
            if ( agg.getInput().isPresent() ) {
                node = builder.getRexBuilder().makeCall(
                        DocumentType.ofDoc(),
                        OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_QUERY_VALUE ),
                        parent,
                        builder.getRexBuilder().makeArray( builder.getTypeFactory().createArrayType( builder.getTypeFactory().createPolyType( PolyType.CHAR, 255 ), -1 ),
                                PolyList.copyOf( agg.getInput().map( r -> r.unwrap( RexNameRef.class ).map( n -> n.names.stream().map( o -> (PolyValue) PolyString.of( o ) ) ).orElseThrow() ).orElseThrow().toList() ) ) );
            }

            Kind kind = agg.function.getKind();
            var castType = agg.requiresCast( alg.getCluster() );
            if ( castType.isPresent() && (kind == Kind.SUM || kind == Kind.SUM0 || kind == Kind.AVG) ) {
                node = builder.getRexBuilder().makeCall(
                        castType.get(),
                        OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_AGG_NUMERIC ), node );
            } else if ( castType.isPresent() ) {
                node = builder.getRexBuilder().makeAbstractCast( castType.get(), node );
            }

            if ( node.getType().getPolyType() != PolyType.DOCUMENT ) {
                node = builder.getRexBuilder().makeAbstractCast( node.getType(), node );
            }

            nodes.add( node );
            names.add( agg.name );
        }

        LogicalRelProject project = (LogicalRelProject) LogicalRelProject.create( alg.getInput(), nodes, names ).copy( alg.getInput().getTraitSet().replace( ModelTrait.DOCUMENT ), alg.getInputs() );

        EnumerableProject enumerableProject = new EnumerableProject( project.getCluster(), alg.getInput().getTraitSet().replace( ModelTrait.DOCUMENT ).replace( EnumerableConvention.INSTANCE ), convert( project.getInput(), EnumerableConvention.INSTANCE ), project.getProjects(), project.getTupleType() );

        builder.push( enumerableProject );

        builder.push( LogicalRelAggregate.create( builder.build(), groupSet, null, alg.aggCalls.stream().map( a -> a.toAggCall( project.getTupleType(), alg.getCluster() ) ).toList() ) );

        AlgNode aggregate = builder.build();

        AlgNode enumerableAggregate = aggregate.copy( aggregate.getTraitSet().replace( ModelTrait.DOCUMENT ), aggregate.getInputs() );

        Map<String, RexNode> docs = enumerableAggregate.getTupleType().getFields().stream()
                .filter( field -> alg.getOutputMode() != OutputMode.COUNT_STAGE || field.getIndex() != 0 )
                .collect( Collectors.toMap( AlgDataTypeField::getName, field ->
                        field.getIndex() == 0 && alg.getOutputMode() == OutputMode.GROUP
                                ? builder.getRexBuilder().makeCall( DocumentType.ofDoc(),
                                        OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_NOT_UNSET ),
                                        builder.getRexBuilder().makeInputRef( DocumentType.ofDoc(), field.getIndex() ) )
                                : builder.getRexBuilder().makeInputRef( DocumentType.ofDoc(), field.getIndex() ) ) );

        call.transformTo( LogicalDocumentProject.create( enumerableAggregate, docs, List.of(), Map.of() ) );
    }

}

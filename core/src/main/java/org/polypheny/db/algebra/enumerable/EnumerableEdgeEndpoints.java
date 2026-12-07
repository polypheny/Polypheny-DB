/*
 * Copyright 2026 The Polypheny Project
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

package org.polypheny.db.algebra.enumerable;

import java.util.List;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.SingleAlg;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.polyalg.arguments.StringArg;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.GraphType;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgOptRule;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;


/** Checks graph label equality after a relational store's collation-dependent candidate joins. */
public final class EnumerableEdgeEndpoints extends SingleAlg implements EnumerableAlg {

    private final String sourceLabel;
    private final String targetLabel;


    private EnumerableEdgeEndpoints( AlgTraitSet traits, AlgNode input, String sourceLabel, String targetLabel ) {
        super( input.getCluster(), traits, input );
        this.sourceLabel = sourceLabel;
        this.targetLabel = targetLabel;
    }


    public static EnumerableEdgeEndpoints create( AlgNode rows, String sourceLabel, String targetLabel ) {
        AlgNode input = AlgOptRule.convert( rows, rows.getTraitSet().replace( EnumerableConvention.INSTANCE ) );
        return new EnumerableEdgeEndpoints( rows.getCluster().traitSetOf( EnumerableConvention.INSTANCE ).replace( ModelTrait.RELATIONAL ), input, sourceLabel, targetLabel );
    }


    public static EnumerableEdgeEndpoints create( PolyAlgArgs args, List<AlgNode> inputs, AlgCluster cluster ) {
        return new EnumerableEdgeEndpoints( cluster.traitSetOf( EnumerableConvention.INSTANCE ).replace( ModelTrait.RELATIONAL ), inputs.get( 0 ),
                args.getArg( "sourceLabel", StringArg.class ).getArg(), args.getArg( "targetLabel", StringArg.class ).getArg() );
    }


    @Override
    public AlgDataType deriveRowType() {
        return GraphType.ofRelationalEdgeEndpoints();
    }


    @Override
    public AlgNode copy( AlgTraitSet traits, List<AlgNode> inputs ) {
        return new EnumerableEdgeEndpoints( traits, sole( inputs ), sourceLabel, targetLabel );
    }


    @Override
    public AlgWriter explainTerms( AlgWriter writer ) {
        return super.explainTerms( writer ).item( "sourceLabel", sourceLabel ).item( "targetLabel", targetLabel );
    }


    @Override
    public PolyAlgArgs bindArguments() {
        return new PolyAlgArgs( getPolyAlgDeclaration() )
                .put( "sourceLabel", StringArg.quoted( sourceLabel ) )
                .put( "targetLabel", StringArg.quoted( targetLabel ) );
    }


    @Override
    public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
        BlockBuilder builder = new BlockBuilder();
        Result child = implementor.visitChild( this, 0, (EnumerableAlg) input, Prefer.ARRAY );
        Expression rows = builder.append( "edgeCandidates", child.block() );
        Expression result = Expressions.call( EnumerableEdgeEndpoints.class, "matching", rows,
                Expressions.constant( sourceLabel ), Expressions.constant( targetLabel ) );
        builder.add( Expressions.return_( null, result ) );
        return implementor.result( PhysTypeImpl.of( implementor.getTypeFactory(), getTupleType(), JavaTupleFormat.ARRAY ), builder.toBlock() );
    }


    public static Enumerable<PolyValue[]> matching( Enumerable<PolyValue[]> rows, String sourceLabel, String targetLabel ) {
        PolyString source = PolyString.of( sourceLabel );
        PolyString target = PolyString.of( targetLabel );
        // (src, tgt, relationship type, edge ID, source node label, target node label).
        // String values already use PolyString, including the physically TEXT-encoded relationship type.
        return rows.where( row -> source.equals( row[4] ) && target.equals( row[5] ) )
                .select( row -> new PolyValue[]{ row[0], row[1], row[2], row[3] } );
    }

}

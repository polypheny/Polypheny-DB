/*
 * Copyright 2019-2025 The Polypheny Project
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

package org.polypheny.db.algebra.logical.lpg;

import java.util.List;
import lombok.Getter;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgShuttle;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.core.lpg.LpgMatch;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.polyalg.arguments.BooleanArg;
import org.polypheny.db.algebra.polyalg.arguments.ListArg;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.polyalg.arguments.RexArg;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.graph.PolyPath;


public class LogicalLpgMatch extends LpgMatch {

    @Getter
    private final boolean enumerableOnly;


    /**
     * Subclass of {@link LpgMatch} not targeted at any particular engine or calling convention.
     */
    public LogicalLpgMatch( AlgCluster cluster, AlgTraitSet traits, AlgNode input, List<RexCall> matches, List<PolyString> names ) {
        this( cluster, traits, input, matches, names, false );
    }


    public LogicalLpgMatch( AlgCluster cluster, AlgTraitSet traits, AlgNode input, List<RexCall> matches, List<PolyString> names, boolean enumerableOnly ) {
        super( cluster, traits, input, matches, names );
        this.enumerableOnly = enumerableOnly;
    }


    public boolean matchesOnlyNodes() {
        return matches.stream().allMatch( call -> call.op.getOperatorName() == OperatorName.CYPHER_NODE_MATCH
                || call.op.getOperatorName() == OperatorName.CYPHER_NODE_EXTRACT );
    }


    /** Every candidate contains an edge, so isolated nodes cannot contribute. */
    public boolean requiresIncidentNodes() {
        return matches.stream().allMatch( call -> call.op.getOperatorName() == OperatorName.CYPHER_PATH_MATCH && call.operands.size() == 2
                && call.operands.get( 1 ) instanceof RexLiteral literal && literal.value instanceof PolyPath path
                && path.getEdges().stream().anyMatch( edge -> edge.getMinLength() > 0 ) );
    }


    public static LogicalLpgMatch create( AlgNode input, List<RexCall> matches, List<PolyString> names ) {
        return new LogicalLpgMatch( input.getCluster(), input.getTraitSet(), input, matches, names );
    }


    public static LogicalLpgMatch create( PolyAlgArgs args, List<AlgNode> children, AlgCluster cluster ) {
        ListArg<RexArg> matchesArg = args.getListArg( "matches", RexArg.class );
        List<RexCall> matches = matchesArg.map( r -> (RexCall) r.getNode() );
        List<PolyString> names = matchesArg.map( r -> PolyString.of( r.getAlias() ) );
        AlgNode input = children.get( 0 );
        boolean enumerableOnly = args.getArg( "enumerableOnly", BooleanArg.class ).toBool();
        return new LogicalLpgMatch( input.getCluster(), input.getTraitSet(), input, matches, names, enumerableOnly );
    }


    @Override
    public AlgNode copy( AlgTraitSet traitSet, List<AlgNode> inputs ) {
        return new LogicalLpgMatch( inputs.get( 0 ).getCluster(), traitSet, inputs.get( 0 ), matches, names, enumerableOnly );
    }


    @Override
    protected LogicalLpgMatch copyWithMatches( List<RexCall> matches ) {
        return new LogicalLpgMatch( getCluster(), traitSet, input, matches, names, enumerableOnly );
    }


    @Override
    public AlgWriter explainTerms( AlgWriter writer ) {
        return super.explainTerms( writer ).itemIf( "enumerableOnly", true, enumerableOnly );
    }


    @Override
    public PolyAlgArgs bindArguments() {
        return super.bindArguments().put( "enumerableOnly", new BooleanArg( enumerableOnly ) );
    }


    @Override
    public AlgNode accept( AlgShuttle shuttle ) {
        return shuttle.visit( this );
    }


}

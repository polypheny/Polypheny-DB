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
import java.util.Set;
import lombok.Getter;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgShuttle;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.core.JoinAlgType;
import org.polypheny.db.algebra.core.lpg.LpgScan;
import org.polypheny.db.algebra.core.relational.RelationalTransformable;
import org.polypheny.db.algebra.logical.relational.LogicalRelJoin;
import org.polypheny.db.algebra.logical.relational.LogicalRelScan;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.polyalg.arguments.BooleanArg;
import org.polypheny.db.algebra.polyalg.arguments.EntityArg;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.Entity;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.schema.trait.ModelTrait;


public class LogicalLpgScan extends LpgScan<Entity> implements RelationalTransformable {

    /** The consumer only reads nodes, so adapters may omit the edges of this graph. */
    @Getter
    private final boolean nodesOnly;


    /**
     * Subclass of {@link LpgScan} not targeted at any particular engine or calling convention.
     */
    public LogicalLpgScan( AlgCluster cluster, AlgTraitSet traitSet, Entity graph, AlgDataType rowType ) {
        this( cluster, traitSet, graph, rowType, false );
    }


    public LogicalLpgScan( AlgCluster cluster, AlgTraitSet traitSet, Entity graph, AlgDataType rowType, boolean nodesOnly ) {
        super( cluster, traitSet.plus( ModelTrait.GRAPH ), graph );
        this.nodesOnly = nodesOnly;
        this.rowType = rowType;
    }


    public static LogicalLpgScan create( AlgCluster cluster, final Entity entity ) {
        return new LogicalLpgScan( cluster, cluster.traitSet(), entity, entity.getTupleType() );
    }


    public static LogicalLpgScan create( PolyAlgArgs args, List<AlgNode> children, AlgCluster cluster ) {
        Entity entity = args.getArg( 0, EntityArg.class ).getEntity();
        boolean nodesOnly = args.getArg( "nodesOnly", BooleanArg.class ).toBool();
        return new LogicalLpgScan( cluster, cluster.traitSet(), entity, entity.getTupleType(), nodesOnly );
    }


    @Override
    public List<AlgNode> getRelationalEquivalent( List<AlgNode> inputs, List<Entity> entities, Snapshot snapshot ) {
        assert !entities.isEmpty();
        AlgTraitSet out = getTraitSet().replace( ModelTrait.RELATIONAL );
        LogicalRelScan nodes = new LogicalRelScan( getCluster(), out, entities.get( 0 ) );
        LogicalRelScan nodesProperty = new LogicalRelScan( getCluster(), out, entities.get( 1 ) );

        RexBuilder builder = getCluster().getRexBuilder();

        RexNode nodeCondition = builder.makeCall(
                OperatorRegistry.get( OperatorName.EQUALS ),
                builder.makeInputRef( nodes.getTupleType().getFields().get( 0 ).getType(), 0 ),
                builder.makeInputRef( nodesProperty.getTupleType().getFields().get( 0 ).getType(), nodes.getTupleType().getFields().size() ) );

        LogicalRelJoin nodeJoin = new LogicalRelJoin( getCluster(), out, nodes, nodesProperty, nodeCondition, Set.of(), JoinAlgType.LEFT, false );

        if ( nodesOnly || entities.size() == 2 ) {
            return List.of( nodeJoin );
        }

        LogicalRelScan edges = new LogicalRelScan( getCluster(), out, entities.get( 2 ) );
        LogicalRelScan edgesProperty = new LogicalRelScan( getCluster(), out, entities.get( 3 ) );

        RexNode edgeCondition = builder.makeCall(
                OperatorRegistry.get( OperatorName.EQUALS ),
                builder.makeInputRef( edges.getTupleType().getFields().get( 0 ).getType(), 0 ),
                builder.makeInputRef( edgesProperty.getTupleType().getFields().get( 0 ).getType(), edges.getTupleType().getFields().size() ) );

        LogicalRelJoin edgeJoin = new LogicalRelJoin( getCluster(), out, edges, edgesProperty, edgeCondition, Set.of(), JoinAlgType.LEFT, false );

        return List.of( nodeJoin, edgeJoin );
    }


    @Override
    public AlgNode copy( AlgTraitSet traitSet, List<AlgNode> inputs ) {
        return new LogicalLpgScan( getCluster(), traitSet, entity, rowType, nodesOnly );
    }


    @Override
    public AlgNode accept( AlgShuttle shuttle ) {
        return shuttle.visit( this );
    }


    @Override
    public AlgWriter explainTerms( AlgWriter writer ) {
        return super.explainTerms( writer ).itemIf( "nodesOnly", true, nodesOnly );
    }


    @Override
    public PolyAlgArgs bindArguments() {

        PolyAlgArgs args = new PolyAlgArgs( getPolyAlgDeclaration() );
        return args.put( 0, new EntityArg( entity, Catalog.snapshot(), DataModel.GRAPH ) )
                .put( "nodesOnly", new BooleanArg( nodesOnly ) );
    }

}

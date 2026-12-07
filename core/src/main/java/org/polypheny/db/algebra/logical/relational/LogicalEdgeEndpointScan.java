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

package org.polypheny.db.algebra.logical.relational;

import java.util.List;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.polyalg.arguments.EntityArg;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.polyalg.arguments.StringArg;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.GraphType;
import org.polypheny.db.catalog.entity.allocation.AllocationGraph;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.Convention;


/** A property-free relational edge scan over one graph allocation. */
public final class LogicalEdgeEndpointScan extends LogicalRelScan {

    public final String sourceLabel;
    public final String targetLabel;


    public LogicalEdgeEndpointScan( AlgCluster cluster, AllocationGraph graph, String sourceLabel, String targetLabel ) {
        super( cluster, cluster.traitSetOf( Convention.NONE ), graph );
        this.sourceLabel = sourceLabel;
        this.targetLabel = targetLabel;
    }


    @Override
    public AlgDataType deriveRowType() {
        return GraphType.ofRelationalEdgeEndpoints();
    }


    @Override
    public AlgWriter explainTerms( AlgWriter writer ) {
        return super.explainTerms( writer ).item( "sourceLabel", sourceLabel ).item( "targetLabel", targetLabel );
    }


    @Override
    public PolyAlgArgs bindArguments() {
        return new PolyAlgArgs( getPolyAlgDeclaration() )
                .put( "entity", new EntityArg( entity, getCluster().getSnapshot(), DataModel.GRAPH ) )
                .put( "sourceLabel", StringArg.quoted( sourceLabel ) )
                .put( "targetLabel", StringArg.quoted( targetLabel ) );
    }


    public static LogicalEdgeEndpointScan create( PolyAlgArgs args, List<AlgNode> inputs, AlgCluster cluster ) {
        return new LogicalEdgeEndpointScan( cluster, args.getArg( "entity", EntityArg.class ).getEntity().unwrapOrThrow( AllocationGraph.class ),
                args.getArg( "sourceLabel", StringArg.class ).getArg(), args.getArg( "targetLabel", StringArg.class ).getArg() );
    }

}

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

package org.polypheny.db.routing.routers;

import java.util.List;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.algebra.AlgFieldTrimmer;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.logical.lpg.LogicalLpgScan;
import org.polypheny.db.algebra.logical.relational.LogicalEdgeEndpointScan;
import org.polypheny.db.algebra.logical.relational.LogicalRelFilter;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.logical.relational.LogicalRelScan;
import org.polypheny.db.catalog.entity.allocation.AllocationGraph;
import org.polypheny.db.catalog.entity.logical.LogicalGraph.EdgeTable;
import org.polypheny.db.plan.AlgOptUtil;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexShuttle;
import org.polypheny.db.rex.RexUtil;
import org.polypheny.db.routing.RoutingContext;
import org.polypheny.db.tools.AlgBuilder;


/** Use an adapter's endpoint relation when the consumer cannot observe the edge property map. */
final class DirectEdgeTable {

    private DirectEdgeTable() {
    }


    static AlgNode trimInputs( AlgNode root, RoutingContext context ) {
        if ( !containsEdgeScan( root ) ) {
            return root;
        }
        // Expose the fields requested by joins, aggregates and EXISTS at the edge-table leaf.
        // The trimmer accounts for join predicates, correlated references and duplicate semantics.
        return new AlgFieldTrimmer( null, AlgBuilder.create( context.getStatement(), context.getCluster() ) ).trim( root );
    }


    private static boolean containsEdgeScan( AlgNode node ) {
        return node instanceof LogicalRelScan scan && scan.entity instanceof EdgeTable
                || node.getInputs().stream().anyMatch( DirectEdgeTable::containsEdgeScan );
    }


    static @Nullable AlgNode project( LogicalRelProject project, BaseRouter router, RoutingContext context ) {
        var filter = project.getInput() instanceof LogicalRelFilter f ? f : null;
        AlgNode input = filter == null ? project.getInput() : filter.getInput();
        if ( !(input instanceof LogicalRelScan scan) || !(scan.entity instanceof EdgeTable edge)
                || RexUtil.SubQueryFinder.containsSubQuery( project ) || (filter != null && RexUtil.SubQueryFinder.containsSubQuery( filter )) ) {
            return null;
        }
        RexNode condition = filter == null ? null : filter.getCondition();
        if ( AlgOptUtil.InputFinder.bits( project.getProjects(), condition ).get( 3 ) ) {
            return null;
        }
        // Select the same placement as a normal graph scan; replicas must never add occurrences.
        AlgBuilder builder = AlgBuilder.create( context.getStatement(), context.getCluster() );
        var scanGraph = (LogicalLpgScan) builder.lpgScan( edge.id, false ).build();
        AlgNode routed = router.handleGraphScan( scanGraph, context.getStatement(), null, null );
        if ( !(routed.getEntity() instanceof AllocationGraph allocation) ) {
            return null;
        }
        var adapter = AdapterManager.getInstance().getAdapter( allocation.adapterId ).orElseThrow();
        if ( !adapter.supportsGraphEdgeScan( edge.sourceLabel, edge.targetLabel ) ) {
            return null;
        }
        AlgNode endpoints = new LogicalEdgeEndpointScan( context.getCluster(), allocation, edge.sourceLabel, edge.targetLabel );
        var rex = context.getCluster().getRexBuilder();
        // The adapter returns (src, tgt, label, _id), omitting the fourth virtual column (properties).
        var remap = new RexShuttle() {
            @Override
            public RexNode visitIndexRef( RexIndexRef ref ) {
                int index = ref.getIndex() == 4 ? 3 : ref.getIndex();
                return rex.ensureType( ref.getType(), rex.makeInputRef( endpoints, index ), false );
            }
        };
        AlgNode filtered = filter == null ? endpoints : filter.copy( filter.getTraitSet(), endpoints, condition.accept( remap ) );
        List<RexNode> fields = project.getProjects().stream().map( expr -> expr.accept( remap ) ).toList();
        return project.copy( project.getTraitSet(), filtered, fields, project.getTupleType() );
    }

}

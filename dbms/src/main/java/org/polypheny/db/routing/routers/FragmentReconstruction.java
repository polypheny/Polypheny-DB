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


import java.util.ArrayList;
import java.util.List;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.StatisticsManager;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.adapter.BatchedKeyLookup;
import org.polypheny.db.adapter.FragmentReadCosts;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.JoinAlgType;
import org.polypheny.db.algebra.core.JoinInfo;
import org.polypheny.db.algebra.logical.lpg.LogicalLpgFilter;
import org.polypheny.db.algebra.logical.relational.LogicalBatchLookupJoin;
import org.polypheny.db.algebra.logical.relational.LogicalRelJoin;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.logical.relational.LogicalRelScan;
import org.polypheny.db.algebra.logical.relational.LogicalRelUnion;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.config.RuntimeConfig.LateReconstruction;
import org.polypheny.db.plan.AlgOptUtil;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexUtil;
import org.polypheny.db.util.ImmutableBitSet;


/** Moves an exact Cypher match to its owning fragment of a routed table view. */
final class FragmentReconstruction {

    private FragmentReconstruction() {
    }


    /** Each branch must retain its row type and bag semantics, including empty partitions. */
    static @Nullable AlgNode apply( AlgNode rows, RexNode condition, LateReconstruction mode ) {
        if ( rows instanceof LogicalRelProject project && directProject( project ) ) {
            AlgNode input = apply( project.getInput(), AlgOptUtil.pushPastProject( condition, project ), mode );
            return input == null ? null : project.copy( project.getTraitSet(), List.of( input ) );
        }
        if ( rows instanceof LogicalRelUnion union && union.all ) {
            List<AlgNode> inputs = new ArrayList<>();
            for ( AlgNode input : union.getInputs() ) {
                AlgNode branch = apply( input, condition, mode );
                if ( branch == null ) {
                    return null;
                }
                inputs.add( branch );
            }
            return union.copy( union.getTraitSet(), inputs );
        }
        if ( !(rows instanceof LogicalRelJoin join) || join.getJoinType() != JoinAlgType.INNER ) {
            return null;
        }
        return filterJoin( join, condition, mode );
    }


    private static @Nullable AlgNode filterJoin( LogicalRelJoin join, RexNode condition, LateReconstruction mode ) {
        int leftWidth = join.getLeft().getTupleType().getFieldCount();
        ImmutableBitSet refs = AlgOptUtil.InputFinder.bits( condition );
        if ( refs.isEmpty() || (refs.nextSetBit( 0 ) < leftWidth && refs.length() > leftWidth) ) {
            return null;
        }
        boolean driveRight = refs.nextSetBit( 0 ) >= leftWidth;
        AlgNode driver = driveRight ? join.getRight() : join.getLeft();
        AlgNode payload = driveRight ? join.getLeft() : join.getRight();
        Fragment driverFragment = Fragment.of( driver );
        Fragment payloadFragment = Fragment.of( payload );
        if ( driverFragment == null || payloadFragment == null || driverFragment.table.logicalId != payloadFragment.table.logicalId
                || driverFragment.table.partitionId != payloadFragment.table.partitionId || driverFragment.table.placementId == payloadFragment.table.placementId ) {
            return null;
        }
        JoinInfo keys = join.analyzeCondition();
        if ( !keys.isEqui() || keys.leftKeys.size() != 1 ) {
            return null;
        }
        int driverKey = (driveRight ? keys.rightKeys : keys.leftKeys).get( 0 );
        int payloadKey = (driveRight ? keys.leftKeys : keys.rightKeys).get( 0 );
        var snapshot = join.getCluster().getSnapshot();
        var table = snapshot.rel().getTable( driverFragment.table.logicalId ).orElseThrow();
        Long key = driverFragment.columns.get( driverKey );
        if ( table.primaryKey == null || key == null || !key.equals( payloadFragment.columns.get( payloadKey ) )
                || !snapshot.rel().getPrimaryKey( table.primaryKey ).orElseThrow().fieldIds.equals( List.of( key ) ) ) {
            return null;
        }
        AlgNode filtered = LogicalLpgFilter.create( driver, driveRight ? RexUtil.shift( condition, -leftWidth ) : condition );
        if ( mode == LateReconstruction.FILTER_ONLY ) {
            return filteredJoin( join, filtered, payload, driveRight );
        }
        var adapter = AdapterManager.getInstance().getAdapter( payloadFragment.table.adapterId ).orElseThrow();
        var physicals = adapter.getCatalog().getPhysicalsFromAllocs( payloadFragment.table.id );
        if ( physicals == null || physicals.size() != 1 || !(physicals.get( 0 ) instanceof PhysicalTable target) || !(target instanceof BatchedKeyLookup capable) ) {
            return mode == LateReconstruction.AUTO ? filteredJoin( join, filtered, payload, driveRight ) : null;
        }
        List<Long> physicalIds = target.getColumnIds();
        List<Integer> ordinals = payloadFragment.columns.stream().map( physicalIds::indexOf ).toList();
        if ( ordinals.contains( -1 ) || !capable.supportsKeyLookup( ordinals, payloadKey ) ) {
            return mode == LateReconstruction.AUTO ? filteredJoin( join, filtered, payload, driveRight ) : null;
        }
        AlgNode lookup;
        if ( mode == LateReconstruction.AUTO ) {
            if ( !(capable instanceof BatchedKeyLookup.Scannable) ) {
                return filteredJoin( join, filtered, payload, driveRight );
            }
            int partitions = snapshot.alloc().getPartitionsFromLogical( table.id ).size();
            Long rows = StatisticsManager.getInstance().tupleCountPerEntity( table.id );
            int threshold = FragmentReadCosts.fromSettings( snapshot.getAdapter( target.adapterId ).orElseThrow().settings ).threshold( rows, partitions );
            lookup = LogicalBatchLookupJoin.createAdaptive( filtered, payload, target, driverKey, payloadKey, ordinals, threshold );
        } else {
            lookup = LogicalBatchLookupJoin.create( filtered, payload, target, driverKey, payloadKey, ordinals );
        }
        if ( !driveRight ) {
            return lookup;
        }
        // The lookup emits driver fields first. Restore the original left/right ordinals and aliases.
        List<RexNode> ordered = new ArrayList<>();
        int rightWidth = driver.getTupleType().getFieldCount();
        for ( int i = 0; i < join.getTupleType().getFieldCount(); i++ ) {
            int index = i < leftWidth ? i + rightWidth : i - leftWidth;
            ordered.add( join.getCluster().getRexBuilder().makeInputRef( lookup, index ) );
        }
        return LogicalRelProject.create( lookup, ordered, join.getTupleType() );
    }


    private static AlgNode filteredJoin( LogicalRelJoin join, AlgNode filtered, AlgNode payload, boolean driveRight ) {
        return join.copy( join.getTraitSet(), driveRight ? List.of( payload, filtered ) : List.of( filtered, payload ) );
    }


    private static boolean directProject( LogicalRelProject project ) {
        return project.getProjects().stream().allMatch( RexIndexRef.class::isInstance );
    }


    /** Resolve projection ordinals to logical column identifiers before aliasing or physical renaming. */
    private record Fragment( AllocationTable table, List<Long> columns ) {

        private static @Nullable Fragment of( AlgNode node ) {
            if ( node instanceof LogicalRelScan scan && scan.entity instanceof AllocationTable table ) {
                return new Fragment( table, scan.getTupleType().getFields().stream().map( AlgDataTypeField::getId ).toList() );
            }
            if ( node instanceof LogicalRelProject project && directProject( project ) ) {
                Fragment input = of( project.getInput() );
                if ( input != null ) {
                    return new Fragment( input.table, project.getProjects().stream()
                            .map( ref -> input.columns.get( ((RexIndexRef) ref).getIndex() ) ).toList() );
                }
            }
            return null;
        }

    }

}

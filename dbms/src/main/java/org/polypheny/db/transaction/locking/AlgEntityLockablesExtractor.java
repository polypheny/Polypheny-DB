/*
 * Copyright 2019-2024 The Polypheny Project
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

package org.polypheny.db.transaction.locking;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import lombok.Getter;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgVisitor;
import org.polypheny.db.algebra.core.relational.RelAlg;
import org.polypheny.db.algebra.logical.lpg.LogicalLpgMatch;
import org.polypheny.db.algebra.logical.lpg.LogicalLpgScan;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.Entity;
import org.polypheny.db.catalog.entity.logical.LogicalGraph.SubstitutionGraph;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.partition.properties.PartitionProperty;
import org.polypheny.db.routing.RelationalGraphInputs;
import org.polypheny.db.transaction.locking.Lockable.LockType;

@Getter
public class AlgEntityLockablesExtractor extends AlgVisitor {

    Map<Lockable, Lockable.LockType> result;


    public AlgEntityLockablesExtractor() {
        this.result = new HashMap<>();
    }


    @Override
    public void visit( AlgNode currentNode, int ordinal, AlgNode parentNode ) {
        super.visit( currentNode, ordinal, parentNode );
        Entity entity = currentNode.getEntity();
        if ( entity == null ) {
            return;
        }
        Snapshot snapshot = currentNode.getCluster().getSnapshot();
        if ( currentNode instanceof LogicalLpgScan scan && entity instanceof SubstitutionGraph graph
                && snapshot.getNamespace( graph.namespaceId ).orElseThrow().dataModel == DataModel.RELATIONAL ) {
            LogicalLpgMatch match = parentNode instanceof LogicalLpgMatch m ? m : null;
            boolean nodesOnly = scan.isNodesOnly() || (match != null && match.matchesOnlyNodes());
            boolean onlyIncidentNodes = match != null && match.requiresIncidentNodes();
            RelationalGraphInputs.tables( snapshot, graph, nodesOnly, onlyIncidentNodes )
                    .forEach( table -> LockableUtils.updateMapEntry( table, LockType.SHARED, result ) );
            return;
        }
        if ( currentNode instanceof RelAlg ) {
            if ( entity instanceof SubstitutionGraph view ) {
                // SQL node and edge views share the stored graph's lock with native graph readers and writers.
                entity = snapshot.graph().getGraph( view.id ).orElseThrow();
            } else if ( RuntimeConfig.FOREIGN_KEY_ENFORCEMENT.getBoolean() ) {
                entity.unwrap( LogicalTable.class ).ifPresent( this::extractWriteConstraints );
            }
        }
        LockType lockType = currentNode.isDataModifying() ? LockType.EXCLUSIVE : LockType.SHARED;
        LockableUtils.updateMapEntry( entity, lockType, result );
    }


    private void extractWriteConstraints( LogicalTable logicalTable ) {
        logicalTable.getConstraintIds().stream()
                .flatMap( constraintTableId -> {
                    PartitionProperty property = Catalog.snapshot().alloc().getPartitionProperty( logicalTable.id ).orElseThrow();
                    return property.partitionIds.stream()
                            .map( constraintPartitionId -> Catalog.snapshot().rel().getTable( constraintPartitionId ) )
                            .filter( Optional::isPresent )
                            .map( Optional::get );
                } )
                .forEach( entry -> {
                    LockableUtils.updateMapEntry( entry, LockType.SHARED, result );
                } );
    }

}

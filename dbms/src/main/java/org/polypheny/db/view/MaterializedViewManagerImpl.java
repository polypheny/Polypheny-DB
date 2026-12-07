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

package org.polypheny.db.view;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.adapter.DataStore;
import org.polypheny.db.algebra.AbstractAlgNode;
import org.polypheny.db.algebra.AlgCollation;
import org.polypheny.db.algebra.AlgCollationTraitDef;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.algebra.BiAlg;
import org.polypheny.db.algebra.SingleAlg;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.logical.relational.LogicalRelViewScan;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.MaterializedCriteria;
import org.polypheny.db.catalog.entity.MaterializedCriteria.CriteriaType;
import org.polypheny.db.catalog.entity.allocation.AllocationColumn;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.logical.LogicalMaterializedView;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.plan.Convention;
import org.polypheny.db.processing.DataMigrator;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.transaction.PolyXid;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.transaction.TransactionManager;
import org.polypheny.db.transaction.locking.Lockable;
import org.polypheny.db.transaction.locking.Lockable.LockType;
import org.polypheny.db.transaction.locking.LockablesRegistry;
import org.polypheny.db.util.background.BackgroundTask.TaskPriority;
import org.polypheny.db.util.background.BackgroundTask.TaskSchedulingType;
import org.polypheny.db.util.background.BackgroundTaskManager;


@Slf4j
public class MaterializedViewManagerImpl extends MaterializedViewManager {

    @Getter
    private final Map<Long, MaterializedCriteria> materializedInfo;

    @Getter
    private final TransactionManager transactionManager;

    @Getter
    private final List<Long> intervalToUpdate;

    private final Map<PolyXid, Set<Long>> updateCandidates = new ConcurrentHashMap<>();


    public MaterializedViewManagerImpl( TransactionManager transactionManager ) {
        this.transactionManager = transactionManager;
        this.materializedInfo = new ConcurrentHashMap<>();
        this.intervalToUpdate = Collections.synchronizedList( new ArrayList<>() );
        registerFreshnessLoop();
    }


    /**
     * Updates the materialized Info
     *
     * @return updated materializedInfo
     */
    public synchronized Map<Long, MaterializedCriteria> updateMaterializedViewInfo() {
        List<Long> toRemove = new ArrayList<>();
        for ( long id : materializedInfo.keySet() ) {
            if ( Catalog.snapshot().getLogicalEntity( id ).isEmpty() ) {
                toRemove.add( id );
            }
        }
        toRemove.forEach( this::deleteMaterializedViewFromInfo );
        return materializedInfo;
    }


    /**
     * Removes a materialized view from the materializedInfo
     *
     * @param materializedId id from materialized view
     */
    @Override
    public synchronized void deleteMaterializedViewFromInfo( long materializedId ) {
        materializedInfo.remove( materializedId );
    }


    /**
     * Records the last refresh time in the catalog.
     *
     * @param materializedId id from materialized view
     */
    @Override
    public void updateMaterializedTime( Transaction transaction, long materializedId ) {
        transaction.acquireCatalogWriteLock();
        transaction.getSnapshot().rel().getTable( materializedId )
                .flatMap( table -> table.unwrap( LogicalMaterializedView.class ) )
                .ifPresent( view -> Catalog.getInstance().getLogicalRel( view.namespaceId ).updateMaterializedViewRefreshTime( materializedId ) );
    }


    /**
     * Add materialized view to materializedInfo
     *
     * @param materializedId id from materialized view
     * @param matViewCriteria information about the materialized view
     */
    @Override
    public synchronized void addMaterializedInfo( long materializedId, MaterializedCriteria matViewCriteria ) {
        materializedInfo.putIfAbsent( materializedId, matViewCriteria.copy() );
    }


    @Override
    public void notifyModifiedEntities( Transaction transaction, Collection<Long> entityIds ) {
        for ( long entityId : entityIds ) {
            for ( var view : transaction.getSnapshot().rel().getConnectedViews( entityId ) ) {
                if ( view instanceof LogicalMaterializedView mv && mv.materializedCriteria.getCriteriaType() == CriteriaType.UPDATE ) {
                    updateCandidates.computeIfAbsent( transaction.getXid(), key -> ConcurrentHashMap.newKeySet() ).add( mv.id );
                }
            }
        }
    }


    @Override
    public void discardRolledBackXid( PolyXid xid ) {
        updateCandidates.remove( xid );
    }


    @Override
    public void updateCommittedXid( PolyXid xid ) {
        Set<Long> views = updateCandidates.remove( xid );
        if ( views != null ) {
            views.forEach( viewId -> refreshAfterUpdate( viewId, xid ) );
        }
    }


    private void refreshAfterUpdate( long viewId, PolyXid xid ) {
        MaterializedCriteria criteria = materializedInfo.get( viewId );
        if ( criteria == null || criteria.getCriteriaType() != CriteriaType.UPDATE ) {
            return;
        }
        // Count each committed transaction once. The refresh acquires database locks, so
        // release this monitor before refreshing or interacting with catalog operations.
        synchronized ( criteria ) {
            int updates = criteria.getTimesUpdated() + 1;
            if ( updates < criteria.getInterval() ) {
                criteria.setTimesUpdated( updates );
                return;
            }
            criteria.setTimesUpdated( 0 );
        }
        isUpdatingMaterialized = true;
        try {
            prepareToUpdate( viewId );
        } catch ( RuntimeException failure ) {
            synchronized ( criteria ) {
                criteria.setTimesUpdated( criteria.getInterval() - 1 );
            }
            // Adapter writes are already durable. Refresh the other views and retry this
            // view on the next transaction that changes one of its sources.
            log.error( "Could not refresh materialized view {} after committed transaction {}", viewId, xid, failure );
        } finally {
            isUpdatingMaterialized = false;
        }
    }


    /**
     * Register the freshnessLoop as BackgroundTask to update Materialized Views
     */
    private void registerFreshnessLoop() {
        BackgroundTaskManager.INSTANCE.registerTask(
                MaterializedViewManagerImpl.this::updatingIntervalMaterialized,
                "Update materialized views with freshness type interval if required",
                TaskPriority.MEDIUM,
                (TaskSchedulingType) RuntimeConfig.MATERIALIZED_VIEW_LOOP.getEnum() );
    }


    /**
     * Update Materialized Views with freshness type interval if it is time to update them
     */
    private void updatingIntervalMaterialized() {
        Map<Long, MaterializedCriteria> materializedViewInfo;
        materializedViewInfo = ImmutableMap.copyOf( updateMaterializedViewInfo() );
        for ( Entry<Long, MaterializedCriteria> entry : materializedViewInfo.entrySet() ) {
            Long k = entry.getKey();
            MaterializedCriteria v = entry.getValue();
            Optional<LogicalMaterializedView> view = Catalog.snapshot().rel().getTable( k ).flatMap( table -> table.unwrap( LogicalMaterializedView.class ) );
            if ( view.isPresent() && v.getCriteriaType() == CriteriaType.INTERVAL
                    && view.get().getMaterializedCriteria().getLastUpdate().getTime() + v.getTimeInMillis() < System.currentTimeMillis()
                    && !isDroppingMaterialized
                    && !isCreatingMaterialized
                    && !isUpdatingMaterialized ) {

                prepareToUpdate( k );
            }
        }
    }


    /**
     * Refreshes a materialized view under its entity lock and the catalog write lock.
     *
     * @param materializedId of materialized view, which is updated
     */
    public void prepareToUpdate( long materializedId ) {
        Catalog catalog = Catalog.getInstance();
        var entity = catalog.getSnapshot().rel().getTable( materializedId );
        if ( entity.isEmpty() ) {
            return;
        }

        Transaction transaction = getTransactionManager().startTransaction(
                Catalog.defaultUserId,
                null,
                "Materialized View" );

        try {
            Lockable lmvLockable = LockablesRegistry.INSTANCE.getOrCreateLockable( entity.orElseThrow() );
            transaction.acquireLockable( lmvLockable, LockType.EXCLUSIVE );
            transaction.acquireCatalogWriteLock();
            if ( transaction.getSnapshot().rel().getTable( materializedId ).isEmpty() ) {
                transaction.rollback( null );
                return;
            }
            updateData( transaction, materializedId );
            updateMaterializedTime( transaction, materializedId );
            transaction.commit();
        } catch ( RuntimeException failure ) {
            transaction.rollback( "Materialized view refresh failed." );
            throw failure;
        }
    }


    /**
     * Is used if a materialized view is created in order to add the data from the underlying tables to the materialized view
     */
    @Override
    public void addData( Transaction transaction, @Nullable List<DataStore<?>> stores, @NonNull AlgRoot algRoot, @NonNull LogicalMaterializedView materializedView ) {

        DataMigrator dataMigrator = transaction.getDataMigrator();
        for ( AllocationEntity allocation : transaction.getSnapshot().alloc().getFromLogical( materializedView.id ) ) {
            Statement sourceStatement = transaction.createStatement();
            prepareSourceAlg( sourceStatement, Catalog.snapshot().rel().getCollationInfo( materializedView.id ), algRoot.alg );
            Statement targetStatement = transaction.createStatement();

            if ( allocation.unwrap( AllocationTable.class ).isPresent() ) {
                List<AllocationColumn> allocColumns = Catalog.snapshot().alloc().getColumns( allocation.placementId );

                // If partitions should be allowed for materialized views this needs to be changed that all partitions are considered
                AlgRoot targetAlg = dataMigrator.buildInsertStatement( targetStatement, allocColumns, allocation );

                dataMigrator.executeQuery( allocColumns, algRoot, sourceStatement, targetStatement, targetAlg, true, materializedView.isOrdered() );
            } else {
                throw new GenericRuntimeException( "MaterializedViews are only supported for relational entites at the moment." );
            }
        }

        addMaterializedInfo( materializedView.id, materializedView.getMaterializedCriteria() );
    }


    /**
     * Deletes all the data from a materialized view and adds the newest data to the materialized view
     *
     * @param transaction that is used
     * @param materializedId id from materialized view
     */
    @Override
    public void updateData( Transaction transaction, long materializedId ) {

        DataMigrator dataMigrator = transaction.getDataMigrator();

        List<AllocationColumn> columnPlacements = new ArrayList<>();

        if ( Catalog.snapshot().getLogicalEntity( materializedId ).isPresent() && materializedInfo.containsKey( materializedId ) ) {
            LogicalMaterializedView materializedView = Catalog.snapshot().getLogicalEntity( materializedId ).flatMap( e -> e.unwrap( LogicalMaterializedView.class ) ).orElseThrow();

            Catalog.snapshot().rel().getColumns( materializedId );

            for ( AllocationEntity allocation : Catalog.snapshot().alloc().getFromLogical( materializedId ) ) {
                Statement deleteStatement = transaction.createStatement();

                // Build {@link AlgNode} to build delete Statement from materialized view
                AlgBuilder deleteAlgBuilder = AlgBuilder.create( deleteStatement );
                AlgNode deleteAlg = deleteAlgBuilder.relScan( materializedView ).build();

                // Build {@link AlgNode} to build insert Statement from materialized view
                Statement targetStatementDelete = transaction.createStatement();
                // Delete all data
                AlgRoot targetAlg = dataMigrator.buildDeleteStatement(
                        targetStatementDelete,
                        columnPlacements,
                        allocation );

                dataMigrator.executeQuery(
                        Catalog.snapshot().alloc().getColumns( allocation.id ),
                        AlgRoot.of( deleteAlg, Kind.SELECT ),
                        deleteStatement,
                        targetStatementDelete,
                        targetAlg,
                        true,
                        materializedView.isOrdered() );

            }

            addData(
                    transaction,
                    List.of(),
                    AlgRoot.of( Catalog.snapshot().rel().getNodeInfo( materializedId ), Kind.SELECT ),
                    Catalog.snapshot().rel().getTable( materializedId ).orElseThrow().unwrapOrThrow( LogicalMaterializedView.class ) );
        }
    }


    private void prepareSourceAlg( Statement sourceStatement, AlgCollation algCollation, AlgNode sourceAlg ) {
        AlgCluster cluster = AlgCluster.create(
                sourceStatement.getQueryProcessor().getPlanner(),
                new RexBuilder( sourceStatement.getTransaction().getTypeFactory() ), null, sourceStatement.getDataContext().getSnapshot() );

        prepareNode( sourceAlg, cluster, algCollation );
    }


    public void prepareNode( AlgNode viewLogicalRoot, AlgCluster algCluster, AlgCollation algCollation ) {
        if ( viewLogicalRoot instanceof AbstractAlgNode abstractAlgNode ) {
            abstractAlgNode.setCluster( algCluster );

            List<AlgCollation> algCollations = new ArrayList<>();
            algCollations.add( algCollation );
            AlgTraitSet traitSetTest =
                    algCluster.traitSetOf( Convention.NONE )
                            .replaceIfs(
                                    AlgCollationTraitDef.INSTANCE,
                                    () -> {
                                        if ( algCollation != null ) {
                                            return algCollations;
                                        }
                                        return ImmutableList.of();
                                    } );

            abstractAlgNode.setTraitSet( traitSetTest );
        }
        if ( viewLogicalRoot instanceof BiAlg biAlg ) {
            prepareNode( biAlg.getLeft(), algCluster, algCollation );
            prepareNode( biAlg.getRight(), algCluster, algCollation );
        } else if ( viewLogicalRoot instanceof SingleAlg singleAlg ) {
            prepareNode( singleAlg.getInput(), algCluster, algCollation );
        }
        if ( viewLogicalRoot instanceof LogicalRelViewScan scan ) {
            prepareNode( scan.getAlgNode(), algCluster, algCollation );
        }
    }

}

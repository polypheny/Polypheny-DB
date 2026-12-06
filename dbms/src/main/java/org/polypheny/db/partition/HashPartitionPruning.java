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

package org.polypheny.db.partition;

import com.google.common.collect.MapMaker;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentMap;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.logical.relational.LogicalRelModify;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.Entity;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.catalog.logistic.PartitionType;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.partition.properties.PartitionProperty;
import org.polypheny.db.rex.RexDynamicParam;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.locking.Lockable.LockType;
import org.polypheny.db.transaction.locking.LockableUtils;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.graph.PolyNode;


/** Tracks layouts for which the physical partition is known to agree with the stored string key. */
public final class HashPartitionPruning {

    // Weak keys compare by identity: rollback, catalog restore and ID reuse cannot grant a new layout trust.
    // FALSE means redistribution is pending. Removing the entry revokes eligibility even if the DDL later finishes.
    private static final ConcurrentMap<PartitionProperty, Boolean> layouts = new MapMaker().weakKeys().makeMap();


    private HashPartitionPruning() {
    }


    public static void beginRedistribution( PartitionProperty property ) {
        if ( property.partitionType == PartitionType.HASH ) {
            layouts.putIfAbsent( property, false );
        }
    }


    public static void finishRedistribution( PartitionProperty property ) {
        layouts.replace( property, false, true );
    }


    public static void invalidate( PartitionProperty property ) {
        layouts.remove( property );
    }


    public static Optional<Long> matchingPartition( LogicalTable table, PolyString label, @Nullable PolyNode pattern, int fieldCount, Statement statement ) {
        Snapshot snapshot = statement.getTransaction().getSnapshot();
        // One-field table-to-node conversion stringifies the row. Only multi-field rows retain typed properties.
        if ( pattern == null || fieldCount < 2 || pattern.labels.size() != 1 || !label.equals( pattern.labels.get( 0 ) ) ) {
            return Optional.empty();
        }
        PartitionProperty layout = snapshot.alloc().getPartitionProperty( table.id ).orElse( null );
        if ( layout == null || !Boolean.TRUE.equals( layouts.get( layout ) ) ) {
            return Optional.empty();
        }
        LogicalColumn key = snapshot.rel().getColumn( layout.partitionColumnId ).orElse( null );
        if ( key == null || key.type != PolyType.VARCHAR || key.collectionsType != null
                || !(pattern.properties.get( PolyString.of( key.name ) ) instanceof PolyString value) || value.value == null ) {
            return Optional.empty();
        }
        // The Cypher scan locks its substitution graph. Also pin the underlying layout against writes until execution finishes.
        statement.getTransaction().acquireLockable( LockableUtils.deriveLockable( table ), LockType.SHARED );
        if ( !Boolean.TRUE.equals( layouts.get( layout ) ) || Catalog.snapshot().alloc().getPartitionProperty( table.id ).orElse( null ) != layout ) {
            return Optional.empty();
        }
        PartitionManager manager = PartitionManagerFactory.getInstance().getPartitionManager( layout.partitionType );
        return Optional.of( manager.getTargetPartitionId( table, layout, value.value ) );
    }


    /** Submitted allocation and physical plans can write to a particular partition without going through DML routing. */
    public static void beforeExplicitPlan( AlgNode node, Statement statement ) {
        if ( layouts.isEmpty() ) {
            return;
        }
        Entity entity = node.getEntity();
        if ( entity != null && node.isDataModifying() ) {
            long logicalId = entity instanceof AllocationEntity alloc ? alloc.logicalId
                    : entity instanceof PhysicalEntity physical ? physical.logicalId : entity.id;
            Snapshot snapshot = Catalog.snapshot();
            snapshot.alloc().getPartitionProperty( logicalId ).filter( layouts::containsKey ).ifPresent( layout ->
                    lockAndInvalidate( snapshot.rel().getTable( logicalId ).orElseThrow(), layout, statement ) );
        }
        node.getInputs().forEach( input -> beforeExplicitPlan( input, statement ) );
    }


    /** Invalidate before any write that can route by something other than the final stored key. */
    public static void beforeWrite( LogicalRelModify modify, LogicalTable table, PartitionProperty layout, List<LogicalColumn> columns, Statement statement ) {
        if ( !layouts.containsKey( layout ) || modify.isDelete() ) {
            return;
        }
        LogicalColumn key = columns.stream().filter( c -> c.id == layout.partitionColumnId ).findFirst().orElse( null );
        if ( key != null ) {
            if ( modify.isUpdate() && !modify.getUpdateColumns().contains( key.name ) ) {
                return;
            }
            if ( modify.isInsert() && preservesKey( modify, key, columns.indexOf( key ), statement ) ) {
                return;
            }
        }
        lockAndInvalidate( table, layout, statement );
    }


    private static void lockAndInvalidate( LogicalTable table, PartitionProperty layout, Statement statement ) {
        statement.getTransaction().acquireLockable( LockableUtils.deriveLockable( table ), LockType.EXCLUSIVE );
        invalidate( layout );
    }


    private static boolean preservesKey( LogicalRelModify modify, LogicalColumn key, int index, Statement statement ) {
        if ( key.type != PolyType.VARCHAR || key.collectionsType != null ) {
            return false;
        }
        if ( modify.getInput() instanceof LogicalRelValues values ) {
            // DmlRouterImpl indexes VALUES tuples by the logical column position.
            return index < values.getTupleType().getFieldCount() && values.getTupleType().getFieldNames().get( index ).equals( key.name )
                    && values.getTuples().stream().allMatch( row -> {
                        PolyValue value = row.get( index ).value;
                        return fitsColumn( value, key ) && (value == null || value.isNull() || value.toString().equals( value.toJson().replace( "'", "" ) ));
                    } );
        }
        if ( modify.getInput() instanceof LogicalRelProject project && project.getInput() instanceof LogicalRelValues ) {
            int field = project.getTupleType().getFieldNames().indexOf( key.name );
            if ( field < 0 ) {
                return false;
            }
            RexNode expression = project.getProjects().get( field );
            if ( expression instanceof RexDynamicParam parameter ) {
                // Bound parameters route by their raw value. A store-side assignment must preserve that value.
                var rows = statement.getDataContext().getParameterValues();
                return !rows.isEmpty() && rows.stream().allMatch( row -> row.containsKey( parameter.getIndex() )
                        && fitsColumn( row.get( parameter.getIndex() ), key ) );
            }
            if ( expression instanceof RexLiteral literal && literal.value instanceof PolyString string && fitsColumn( string, key ) ) {
                // Legacy projected literals route by the Rex digest, which can include a cast or type suffix.
                return string.value != null && string.value.equals( expression.toString().replace( "'", "" ) );
            }
        }
        return false;
    }


    private static boolean fitsColumn( @Nullable PolyValue value, LogicalColumn key ) {
        return value == null || value.isNull()
                || value instanceof PolyString string && (key.length == null || string.value.length() <= key.length);
    }

}

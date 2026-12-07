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

package org.polypheny.db.adapter;

import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Getter;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.JoinAlgType;
import org.polypheny.db.algebra.enumerable.EnumerableEdgeEndpoints;
import org.polypheny.db.catalog.catalogs.RelAdapterCatalog;
import org.polypheny.db.catalog.entity.allocation.AllocationCollection;
import org.polypheny.db.catalog.entity.allocation.AllocationGraph;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.allocation.AllocationTableWrapper;
import org.polypheny.db.catalog.entity.logical.LogicalCollection;
import org.polypheny.db.catalog.entity.logical.LogicalGraph;
import org.polypheny.db.catalog.entity.logical.LogicalTableWrapper;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.prepare.Context;
import org.polypheny.db.tools.AlgBuilder;

@AllArgsConstructor
public class RelationalScanDelegate implements Scannable {

    public final Scannable scannable;

    @Getter
    public final RelAdapterCatalog catalog;


    @Override
    public AlgNode getGraphScan( long allocId, AlgBuilder builder ) {
        return Scannable.getGraphScanSubstitute( scannable, allocId, builder );
    }


    @Override
    public AlgNode getGraphNodeScan( long allocId, AlgBuilder builder ) {
        return Scannable.getGraphScanSubstitute( scannable, allocId, builder, true );
    }


    @Override
    public boolean supportsGraphEdgeScan( String sourceLabel, String targetLabel ) {
        // "$" marks unlabeled nodes in the relational encoding and is hidden by the graph constructor.
        return !sourceLabel.equals( "$" ) && !targetLabel.equals( "$" );
    }


    @Override
    public AlgNode getGraphEdgeScan( long allocId, String sourceLabel, String targetLabel, AlgBuilder builder ) {
        List<PhysicalEntity> tables = catalog.getPhysicalsFromAllocs( allocId );
        PhysicalEntity nodeLabels = tables.get( 0 );
        builder.relScan( tables.get( 2 ) ); // (edge ID, type, source ID, target ID), one row per edge
        joinEndpoint( builder, nodeLabels, sourceLabel, 2 );
        joinEndpoint( builder, nodeLabels, targetLabel, 3 );

        // A store's collation can match similar labels. Pass both original labels to the coordinator.
        builder.project( List.of( builder.field( 2 ), builder.field( 3 ), builder.field( 1 ), builder.field( 0 ), builder.field( 5 ), builder.field( 7 ) ),
                List.of( "src", "tgt", "label", "_id", "sourceLabel", "targetLabel" ) );
        return EnumerableEdgeEndpoints.create( builder.build(), sourceLabel, targetLabel );
    }


    private static void joinEndpoint( AlgBuilder builder, PhysicalEntity nodes, String label, int endpoint ) {
        builder.relScan( nodes );
        builder.filter( builder.equals( builder.field( 1 ), builder.literal( label ) ) );
        // (id, label) is the key of the node-label table. Multilabeled nodes cannot multiply an edge.
        builder.join( JoinAlgType.INNER, builder.equals( builder.field( 2, 0, endpoint ), builder.field( 2, 1, 0 ) ) );
    }


    @Override
    public AlgNode getDocumentScan( long allocId, AlgBuilder builder ) {
        return Scannable.getDocumentScanSubstitute( scannable, allocId, builder );
    }


    @Override
    public List<PhysicalEntity> createTable( Context context, LogicalTableWrapper logical, AllocationTableWrapper allocation ) {
        return scannable.createTable( context, logical, allocation );
    }


    @Override
    public void restoreTable( AllocationTable alloc, List<PhysicalEntity> entities, Context context ) {
        scannable.restoreTable( alloc, entities, context );
    }


    @Override
    public void restoreGraph( AllocationGraph alloc, List<PhysicalEntity> entities, Context context ) {
        Scannable.restoreGraphSubstitute( scannable, alloc, entities, context );
    }


    @Override
    public void restoreCollection( AllocationCollection alloc, List<PhysicalEntity> entities, Context context ) {
        Scannable.restoreCollectionSubstitute( scannable, alloc, entities, context );
    }


    @Override
    public void dropTable( Context context, long allocId ) {
        scannable.dropTable( context, allocId );
    }


    @Override
    public List<PhysicalEntity> createGraph( Context context, LogicalGraph logical, AllocationGraph allocation ) {
        return Scannable.createGraphSubstitute( scannable, context, logical, allocation );
    }


    @Override
    public void dropGraph( Context context, AllocationGraph allocation ) {
        Scannable.dropGraphSubstitute( scannable, context, allocation );
    }


    @Override
    public List<PhysicalEntity> createCollection( Context context, LogicalCollection logical, AllocationCollection allocation ) {
        return Scannable.createCollectionSubstitute( scannable, context, logical, allocation );
    }


    @Override
    public void dropCollection( Context context, AllocationCollection allocation ) {
        Scannable.dropCollectionSubstitute( scannable, context, allocation );
    }


    @Override
    public void renameLogicalColumn( long id, String newColumnName ) {
        scannable.renameLogicalColumn( id, newColumnName );
    }

}

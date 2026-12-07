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

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.polypheny.db.adapter.BatchedKeyLookup;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.SingleAlg;
import org.polypheny.db.algebra.core.JoinAlgType;
import org.polypheny.db.algebra.core.relational.RelAlg;
import org.polypheny.db.algebra.polyalg.arguments.EntityArg;
import org.polypheny.db.algebra.polyalg.arguments.IntArg;
import org.polypheny.db.algebra.polyalg.arguments.ListArg;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.polyalg.arguments.StringArg;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.Entity;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.plan.Convention;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.util.ValidatorUtil;


/** Inner reconstruction join with a primary-key lookup on the right allocation. */
public class LogicalBatchLookupJoin extends SingleAlg implements RelAlg {

    public final PhysicalTable target;
    public final int leftKey;
    public final int rightKey;
    // -1 preserves the fixed lookup operator and its existing PolyAlgebra representation.
    public final int scanThreshold;
    public final List<Integer> rightOrdinals;
    public final List<String> rightNames;


    protected LogicalBatchLookupJoin( AlgTraitSet traits, AlgNode left, PhysicalTable target, int leftKey, int rightKey, List<Integer> rightOrdinals, List<String> rightNames, int scanThreshold ) {
        super( left.getCluster(), traits, left );
        if ( !(target instanceof BatchedKeyLookup lookup) || !lookup.supportsKeyLookup( rightOrdinals, rightKey )
                || leftKey < 0 || leftKey >= left.getTupleType().getFieldCount() || rightNames.size() != rightOrdinals.size()
                || left.getTupleType().getFields().get( leftKey ).getType().getPolyType() != target.columns.get( rightOrdinals.get( rightKey ) ).type ) {
            throw new IllegalArgumentException( "Invalid fragment lookup key or projection" );
        }
        if ( scanThreshold < -1 || scanThreshold > BatchedKeyLookup.MAX_SCAN_THRESHOLD || (scanThreshold >= 0 && !(target instanceof BatchedKeyLookup.Scannable)) ) {
            throw new IllegalArgumentException( "Unsupported adaptive fragment scan or threshold" );
        }
        this.scanThreshold = scanThreshold;
        this.target = target;
        this.leftKey = leftKey;
        this.rightKey = rightKey;
        this.rightOrdinals = List.copyOf( rightOrdinals );
        this.rightNames = List.copyOf( rightNames );
    }


    public static LogicalBatchLookupJoin create( AlgNode left, AlgNode right, PhysicalTable target, int leftKey, int rightKey, List<Integer> rightOrdinals ) {
        return new LogicalBatchLookupJoin( left.getCluster().traitSetOf( Convention.NONE ).replace( ModelTrait.RELATIONAL ), left, target, leftKey, rightKey, rightOrdinals, right.getTupleType().getFieldNames(), -1 );
    }


    public static LogicalBatchLookupJoin createAdaptive( AlgNode left, AlgNode right, PhysicalTable target, int leftKey, int rightKey, List<Integer> rightOrdinals, int threshold ) {
        if ( threshold < 0 ) {
            throw new IllegalArgumentException( "Adaptive threshold must be nonnegative" );
        }
        return new LogicalBatchLookupJoin( left.getCluster().traitSetOf( Convention.NONE ).replace( ModelTrait.RELATIONAL ), left, target, leftKey, rightKey, rightOrdinals, right.getTupleType().getFieldNames(), threshold );
    }


    public static LogicalBatchLookupJoin create( PolyAlgArgs args, List<AlgNode> inputs, AlgCluster cluster ) {
        Entity entity = args.getArg( "target", EntityArg.class ).getEntity();
        if ( entity instanceof AllocationTable alloc ) {
            var physical = Catalog.getInstance().getAdapterCatalog( alloc.adapterId ).orElseThrow().getPhysicalsFromAllocs( alloc.id );
            if ( physical == null || physical.size() != 1 ) {
                throw new IllegalArgumentException( "Lookup target must identify one physical table" );
            }
            entity = physical.get( 0 );
        }
        return new LogicalBatchLookupJoin( cluster.traitSetOf( Convention.NONE ).replace( ModelTrait.RELATIONAL ), inputs.get( 0 ), entity.unwrapOrThrow( PhysicalTable.class ),
                args.getArg( "leftKey", IntArg.class ).getArg(), args.getArg( "rightKey", IntArg.class ).getArg(),
                args.getListArg( "rightOrdinals", IntArg.class ).map( IntArg::getArg ), args.getListArg( "rightNames", StringArg.class ).map( StringArg::getArg ),
                args.getArg( "scanThreshold", IntArg.class ).getArg() );
    }


    @Override
    public AlgNode copy( AlgTraitSet traits, List<AlgNode> inputs ) {
        return new LogicalBatchLookupJoin( traits, inputs.get( 0 ), target, leftKey, rightKey, rightOrdinals, rightNames, scanThreshold );
    }


    @Override
    protected AlgDataType deriveRowType() {
        var factory = getCluster().getTypeFactory();
        var result = factory.builder();
        var fields = target.getTupleType().getFields();
        for ( int i = 0; i < rightOrdinals.size(); i++ ) {
            var field = fields.get( rightOrdinals.get( i ) );
            result.add( field.getId(), rightNames.get( i ), field.getPhysicalName(), field.getType() );
        }
        return ValidatorUtil.deriveJoinRowType( input.getTupleType(), result.build(), JoinAlgType.INNER, factory, null );
    }


    @Override
    public boolean isDataModifying() {
        return false;
    }


    @Override
    public boolean containsJoin() {
        return true;
    }


    @Override
    public Entity getEntity() {
        return getConvention() == Convention.NONE ? Catalog.getInstance().getAdapterCatalog( target.adapterId ).orElseThrow().getAlloc( target.allocationId ) : target;
    }


    @Override
    public Set<Entity> getEntities() {
        Set<Entity> entities = new HashSet<>( input.getEntities() );
        entities.add( getEntity() );
        return entities;
    }


    @Override
    public AlgWriter explainTerms( AlgWriter writer ) {
        return super.explainTerms( writer ).item( "target", target.id ).item( "adapter", target.adapterId )
                .item( "leftKey", leftKey ).item( "rightKey", rightKey ).item( "rightOrdinals", rightOrdinals ).item( "rightNames", rightNames )
                .itemIf( "scanThreshold", scanThreshold, scanThreshold >= 0 );
    }


    @Override
    public PolyAlgArgs bindArguments() {
        return new PolyAlgArgs( getPolyAlgDeclaration() )
                .put( "target", new EntityArg( getEntity(), Catalog.snapshot(), DataModel.RELATIONAL ) )
                .put( "leftKey", new IntArg( leftKey ) ).put( "rightKey", new IntArg( rightKey ) )
                .put( "rightOrdinals", new ListArg<>( rightOrdinals, IntArg::new ) )
                .put( "rightNames", new ListArg<>( rightNames, StringArg::quoted ) ).put( "scanThreshold", new IntArg( scanThreshold ) );
    }

}

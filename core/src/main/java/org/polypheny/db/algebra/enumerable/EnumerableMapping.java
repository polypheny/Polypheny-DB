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

package org.polypheny.db.algebra.enumerable;


import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expressions;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.runtime.mapping.MappingEnumerable;
import org.polypheny.db.algebra.polyalg.MappingPlanDisplay;
import org.polypheny.db.algebra.metadata.AlgMetadataQuery;
import org.polypheny.db.algebra.polyalg.PolyAlgMetadata;
import org.polypheny.db.algebra.polyalg.PolyAlgMetadata.GlobalStats;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentConvertOperator;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.plan.AlgOptCost;
import org.polypheny.db.plan.AlgPlanner;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexProgram;
import org.polypheny.db.schema.trait.ModelTrait;


/**
 * Shared execution, display and costing for direction-specific schema mappings.
 */
public abstract class EnumerableMapping extends EnumerableCalc {

    private static final double CPU_PER_CONVERSION = 10;
    private final long conversionCount;


    protected EnumerableMapping( AlgTraitSet traits, AlgNode input, RexProgram program, ModelTrait sourceModel, ModelTrait targetModel ) {
        super( input.getCluster(), traits.replace( EnumerableConvention.INSTANCE ).plus( targetModel ), input, program );
        if ( input.getModel() != sourceModel.dataModel() ) {
            throw new IllegalArgumentException( getClass().getSimpleName() + " requires " + sourceModel + " input." );
        }
        conversionCount = program.getExprList().stream().filter( expression -> expression.isA( Kind.MAPPING_CONVERSION )
                || expression instanceof RexCall call && call.getOperator() == RelToDocumentConvertOperator.INSTANCE ).count();
    }


    protected static AlgNode mappingInput( List<AlgNode> inputs ) {
        if ( inputs.size() != 1 ) {
            throw MappingError.Algebra.inputCount( inputs.size() );
        }
        return inputs.get( 0 );
    }


    @Override
    public abstract EnumerableMapping copy( AlgTraitSet traitSet, AlgNode child, RexProgram program );


    @Override
    public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
        Result result = super.implement( implementor, pref );
        var builder = new BlockBuilder();
        var mapped = builder.append( "mapped", result.block() );
        builder.add( Expressions.return_( null, Expressions.new_( MappingEnumerable.class, mapped ) ) );
        return implementor.result( result.physType(), builder.toBlock() );
    }


    @Override
    public ObjectNode serializePolyAlgebra( ObjectMapper mapper, GlobalStats gs ) {
        ObjectNode node = super.serializePolyAlgebra( mapper, gs );
        MappingPlanDisplay.addExprLabels( node, program, getInput().getTupleType() );
        return node;
    }


    @Override
    public AlgOptCost computeSelfCost( AlgPlanner planner, AlgMetadataQuery mq ) {
        var baseCost = super.computeSelfCost( planner, mq );
        return mq.getTupleCount( getInput() ).map( rows -> baseCost.plus( planner.getCostFactory().makeCost( 0, conversionCpu( rows ), 0 ) ) )
                .orElse( baseCost );
    }


    @Override
    protected void addPolyAlgMetadata( PolyAlgMetadata metadata, AlgMetadataQuery mq ) {
        mq.getTupleCount( getInput() ).ifPresent( rows -> metadata.addMetadata( "mappingConversionCpu", "Mapping conversion CPU", conversionCpu( rows ), true ) );
    }


    private double conversionCpu( double inputRows ) {
        return inputRows * conversionCount * CPU_PER_CONVERSION;
    }

}

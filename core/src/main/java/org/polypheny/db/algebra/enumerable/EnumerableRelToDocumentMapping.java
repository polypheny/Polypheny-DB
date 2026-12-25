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

import java.util.List;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.document.DocumentAlg;
import org.polypheny.db.algebra.metadata.AlgMetadataQuery;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.rex.RexProgram;
import org.polypheny.db.schema.trait.ModelTrait;

/**
 * A direct row-to-document calculation, using the existing enumerable tuple and lifecycle implementation.
 */
public final class EnumerableRelToDocumentMapping extends EnumerableMapping implements DocumentAlg {

    public EnumerableRelToDocumentMapping( AlgTraitSet traits, AlgNode input, RexProgram program ) {
        super( traits, input, program, ModelTrait.RELATIONAL, ModelTrait.DOCUMENT );
        if ( program.getCondition() != null ) {
            throw new IllegalArgumentException( "A row-to-document mapping must preserve every source row." );
        }
    }


    public static EnumerableRelToDocumentMapping create( PolyAlgArgs args, List<AlgNode> inputs, AlgCluster cluster ) {
        AlgNode input = mappingInput( inputs );
        return new EnumerableRelToDocumentMapping( input.getTraitSet(), input, getProgramFromArgs( args, input, cluster.getRexBuilder() ) );
    }


    @Override
    public EnumerableRelToDocumentMapping copy( AlgTraitSet traits, AlgNode input, RexProgram program ) {
        return new EnumerableRelToDocumentMapping( traits, input, program );
    }


    @Override
    public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
        return super.implement( implementor, Prefer.ARRAY );
    }


    @Override
    public DocType getDocType() {
        return DocType.MAPPING;
    }


    @Override
    public double estimateTupleCount( AlgMetadataQuery mq ) {
        return mq.getTupleCount( getInput() ).orElse( Double.MAX_VALUE );
    }

}


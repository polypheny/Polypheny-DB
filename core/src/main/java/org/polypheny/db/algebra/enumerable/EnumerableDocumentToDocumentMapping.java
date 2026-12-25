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
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.rex.RexProgram;
import org.polypheny.db.schema.trait.ModelTrait;

public final class EnumerableDocumentToDocumentMapping extends EnumerableMapping implements DocumentAlg {

    public EnumerableDocumentToDocumentMapping( AlgTraitSet traits, AlgNode input, RexProgram program ) {
        super( traits, input, program, ModelTrait.DOCUMENT, ModelTrait.DOCUMENT );
    }


    public static EnumerableDocumentToDocumentMapping create( PolyAlgArgs args, List<AlgNode> inputs, AlgCluster cluster ) {
        AlgNode input = mappingInput( inputs );
        return new EnumerableDocumentToDocumentMapping( input.getTraitSet(), input, getProgramFromArgs( args, input, cluster.getRexBuilder() ) );
    }


    @Override
    public EnumerableDocumentToDocumentMapping copy( AlgTraitSet traits, AlgNode input, RexProgram program ) {
        return new EnumerableDocumentToDocumentMapping( traits, input, program );
    }


    @Override
    public DocType getDocType() {
        return DocType.MAPPING;
    }

}

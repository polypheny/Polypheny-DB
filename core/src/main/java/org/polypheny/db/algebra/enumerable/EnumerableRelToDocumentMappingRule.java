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
import org.polypheny.db.algebra.convert.ConverterRule;
import org.polypheny.db.algebra.logical.document.LogicalRelToDocumentMappingTransform;
import org.polypheny.db.algebra.mapping.expression.RelToDocumentMappingExpressionBuilder;
import org.polypheny.db.plan.Convention;
import org.polypheny.db.rex.RexProgram;

public final class EnumerableRelToDocumentMappingRule extends ConverterRule {

    public static final EnumerableRelToDocumentMappingRule INSTANCE = new EnumerableRelToDocumentMappingRule();


    private EnumerableRelToDocumentMappingRule() {
        super( LogicalRelToDocumentMappingTransform.class, Convention.NONE, EnumerableConvention.INSTANCE, "EnumerableRelToDocumentMappingRule" );
    }


    @Override
    public AlgNode convert( AlgNode node ) {
        var mapping = (LogicalRelToDocumentMappingTransform) node;
        var input = convert( mapping.getInput(), mapping.getInput().getTraitSet().replace( EnumerableConvention.INSTANCE ) );
        var rex = mapping.getCluster().getRexBuilder();
        var expression = new RelToDocumentMappingExpressionBuilder( mapping.getMapping(), mapping.getBinding(), input.getTupleType(), rex ).project();
        var program = RexProgram.create( input.getTupleType(), List.of( expression ), null, mapping.getTupleType(), rex );
        return new EnumerableRelToDocumentMapping( mapping.getTraitSet(), input, program );
    }

}


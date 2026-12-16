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

package org.polypheny.db.algebra.enumerable.document;

import java.util.List;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expressions;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.document.DocumentUnwind;
import org.polypheny.db.algebra.enumerable.EnumerableAlg;
import org.polypheny.db.algebra.enumerable.EnumerableAlgImplementor;
import org.polypheny.db.algebra.enumerable.JavaTupleFormat;
import org.polypheny.db.algebra.enumerable.PhysTypeImpl;
import org.polypheny.db.functions.DocumentUnwindFunctions;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;


public class EnumerableDocumentUnwind extends DocumentUnwind implements EnumerableAlg {

    public EnumerableDocumentUnwind( AlgCluster cluster, AlgTraitSet traits, AlgNode input, String path ) {
        super( cluster, traits, input, path );
    }


    public EnumerableDocumentUnwind( AlgCluster cluster, AlgTraitSet traits, AlgNode input, String path, boolean preserveMissing ) {
        super( cluster, traits, input, path, preserveMissing );
    }


    @Override
    public EnumerableDocumentUnwind copy( AlgTraitSet traitSet, List<AlgNode> inputs ) {
        return new EnumerableDocumentUnwind( inputs.get( 0 ).getCluster(), traitSet, inputs.get( 0 ), path, preserveMissing );
    }


    @Override
    public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
        var child = implementor.visitChild( this, 0, (EnumerableAlg) input, Prefer.ARRAY );
        var physType = PhysTypeImpl.of( implementor.getTypeFactory(), getTupleType(), JavaTupleFormat.ARRAY, false );
        var builder = new BlockBuilder();
        var rows = child.physType().convertTo( builder.append( "input", child.block() ), physType );
        builder.add( Expressions.return_( null, Expressions.call( DocumentUnwindFunctions.class, "unwind", rows,
                Expressions.constant( path ), Expressions.constant( preserveMissing ) ) ) );
        return implementor.result( physType, builder.toBlock() );
    }

}

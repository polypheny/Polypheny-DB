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

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.linq4j.function.Function1;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.linq4j.tree.ParameterExpression;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.document.DocumentUnwind;
import org.polypheny.db.algebra.enumerable.EnumerableAlg;
import org.polypheny.db.algebra.enumerable.EnumerableAlgImplementor;
import org.polypheny.db.algebra.enumerable.JavaTupleFormat;
import org.polypheny.db.algebra.enumerable.PhysTypeImpl;
import org.polypheny.db.functions.MqlFunctions;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.util.BuiltInMethod;

public class EnumerableDocumentUnwind extends DocumentUnwind implements EnumerableAlg {

    public EnumerableDocumentUnwind( AlgCluster cluster, AlgTraitSet traits, AlgNode input, String path, boolean preserveNullAndEmptyArrays, @Nullable String includeArrayIndex ) {
        super( cluster, traits, input, path, preserveNullAndEmptyArrays, includeArrayIndex );
    }


    @Override
    public EnumerableDocumentUnwind copy( AlgTraitSet traitSet, List<AlgNode> inputs ) {
        return new EnumerableDocumentUnwind( inputs.get( 0 ).getCluster(), traitSet, inputs.get( 0 ),
                path, preserveNullAndEmptyArrays, includeArrayIndex );
    }


    @Override
    public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
        BlockBuilder builder = new BlockBuilder();
        Result child = implementor.visitChild( this, 0, (EnumerableAlg) input, Prefer.ARRAY );
        Expression rows = builder.append( "unwindInput", child.block() );
        ParameterExpression row = Expressions.parameter( PolyValue[].class, "row" );
        Expression unwind = Expressions.call( EnumerableDocumentUnwind.class, "unwindRow", row,
                pathParts( path ).asExpression(), Expressions.constant( preserveNullAndEmptyArrays ),
                Expressions.constant( includeArrayIndex, String.class ) );
        builder.add( Expressions.return_( null, Expressions.call( rows, BuiltInMethod.SELECT_MANY.method,
                Expressions.lambda( Function1.class, unwind, row ) ) ) );
        return implementor.result( PhysTypeImpl.of( implementor.getTypeFactory(), getTupleType(), JavaTupleFormat.ARRAY ), builder.toBlock() );
    }


    @SuppressWarnings("unused")
    public static Enumerable<PolyValue[]> unwindRow( PolyValue[] row, List<PolyString> path, boolean preserveNullAndEmptyArrays, @Nullable String includeArrayIndex ) {
        PolyValue selected = MqlFunctions.docQueryValue( row[0], path );
        List<PolyString> indexPath = includeArrayIndex == null ? List.of() : pathParts( includeArrayIndex );
        if ( selected instanceof PolyList<?> elements && !elements.isEmpty() ) {
            return Linq4j.asEnumerable( elements ).select( (element, index) -> {
                PolyDocument document = withField( row[0].asDocument(), path, 0, element );
                return outputRow( row, document, indexPath, PolyLong.of( index ) );
            } );
        }

        boolean emptyArray = selected instanceof PolyList<?>;
        boolean missingOrNull = selected == null || selected.isNull() || selected instanceof PolyDocument doc && doc.isUnset;
        if ( (emptyArray || missingOrNull) && !preserveNullAndEmptyArrays ) {
            return Linq4j.emptyEnumerable();
        }
        PolyDocument document = row[0].asDocument();
        if ( emptyArray ) {
            document = withField( document, path, 0, null );
        }
        return Linq4j.singletonEnumerable( outputRow( row, document, indexPath, PolyNull.NULL ) );
    }


    private static PolyValue[] outputRow( PolyValue[] row, PolyDocument document, List<PolyString> indexPath, PolyValue index ) {
        PolyValue[] output = row.clone();
        output[0] = indexPath.isEmpty() ? document : withField( document, indexPath, 0, index );
        return output;
    }


    private static PolyDocument withField( PolyDocument source, List<PolyString> path, int depth, @Nullable PolyValue value ) {
        PolyDocument copy = new PolyDocument( new LinkedHashMap<>( source ) );
        PolyString name = path.get( depth );
        if ( depth == path.size() - 1 ) {
            if ( value == null ) {
                copy.remove( name );
            } else {
                copy.put( name, value );
            }
        } else {
            PolyDocument child = source.get( name ) instanceof PolyDocument document ? document : new PolyDocument();
            copy.put( name, withField( child, path, depth + 1, value ) );
        }
        return copy;
    }


    private static PolyList<PolyString> pathParts( String path ) {
        return PolyList.copyOf( Arrays.stream( path.split( "\\." ) ).map( PolyString::of ).toList() );
    }

}

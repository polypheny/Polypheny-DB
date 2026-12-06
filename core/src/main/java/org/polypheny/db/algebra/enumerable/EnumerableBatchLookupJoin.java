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

package org.polypheny.db.algebra.enumerable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.polypheny.db.adapter.BatchedKeyLookup;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.convert.ConverterRule;
import org.polypheny.db.algebra.logical.relational.LogicalBatchLookupJoin;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.plan.Convention;
import org.polypheny.db.type.entity.PolyValue;


/** Looks up right fragment rows only after a batch of left candidates has been produced. */
public final class EnumerableBatchLookupJoin extends LogicalBatchLookupJoin implements EnumerableAlg {

    public static final ConverterRule RULE = new ConverterRule( LogicalBatchLookupJoin.class, Convention.NONE, EnumerableConvention.INSTANCE, "EnumerableBatchLookupJoinRule" ) {
        @Override
        public AlgNode convert( AlgNode alg ) {
            LogicalBatchLookupJoin lookup = (LogicalBatchLookupJoin) alg;
            AlgTraitSet traits = lookup.getTraitSet().replace( EnumerableConvention.INSTANCE );
            List<AlgNode> inputs = lookup.getInputs().stream()
                    .map( input -> convert( input, input.getTraitSet().replace( EnumerableConvention.INSTANCE ) ) ).toList();
            return new EnumerableBatchLookupJoin( traits, lookup, inputs );
        }
    };


    private EnumerableBatchLookupJoin( AlgTraitSet traits, LogicalBatchLookupJoin lookup, List<AlgNode> inputs ) {
        super( traits, inputs.get( 0 ), lookup.target, lookup.leftKey, lookup.rightKey, lookup.rightOrdinals, lookup.rightNames );
    }


    public static EnumerableBatchLookupJoin create( PolyAlgArgs args, List<AlgNode> inputs, AlgCluster cluster ) {
        LogicalBatchLookupJoin lookup = LogicalBatchLookupJoin.create( args, inputs, cluster );
        return new EnumerableBatchLookupJoin( lookup.getTraitSet().replace( EnumerableConvention.INSTANCE ), lookup, inputs );
    }


    @Override
    public AlgNode copy( AlgTraitSet traits, List<AlgNode> inputs ) {
        return new EnumerableBatchLookupJoin( traits, this, inputs );
    }


    @Override
    public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
        BlockBuilder builder = new BlockBuilder();
        Result candidates = implementor.visitChild( this, 0, (EnumerableAlg) input, Prefer.ARRAY );
        Expression leftRows = builder.append( "candidates", candidates.block() );
        // The lookup target is only accessed by the bound key requests inside the enumerator.
        Expression lookup = Expressions.convert_( target.asExpression(), BatchedKeyLookup.class );
        Expression ordinals = Expressions.newArrayInit( Integer.class, rightOrdinals.stream().map( Expressions::constant ).toList() );
        builder.add( Expressions.return_( null, Expressions.call( EnumerableBatchLookupJoin.class, "reconstruct", leftRows, DataContext.ROOT,
                lookup, Expressions.constant( leftKey ), Expressions.constant( rightKey ), ordinals ) ) );
        return implementor.result( PhysTypeImpl.of( implementor.getTypeFactory(), getTupleType(), JavaTupleFormat.ARRAY ), builder.toBlock() );
    }


    /** Generated execution code passes its own transaction context and a fresh candidate enumerable. */
    public static Enumerable<PolyValue[]> reconstruct( Enumerable<PolyValue[]> candidates, DataContext context, BatchedKeyLookup target,
            int leftKey, int rightKey, Integer[] ordinals ) {
        List<Integer> columns = List.of( ordinals );
        return new AbstractEnumerable<>() {
            @Override
            public Enumerator<PolyValue[]> enumerator() {
                return new LookupEnumerator( candidates.enumerator(), context, target, leftKey, rightKey, columns );
            }
        };
    }


    private static final class LookupEnumerator implements Enumerator<PolyValue[]> {

        private final Enumerator<PolyValue[]> source;
        private final DataContext context;
        private final BatchedKeyLookup target;
        private final int leftKey;
        private final int rightKey;
        private final List<Integer> columns;
        private final List<PolyValue[]> output = new ArrayList<>();
        private int position = -1;
        private boolean exhausted;
        private boolean closed;


        private LookupEnumerator( Enumerator<PolyValue[]> source, DataContext context, BatchedKeyLookup target, int leftKey, int rightKey, List<Integer> columns ) {
            this.source = source;
            this.context = context;
            this.target = target;
            this.leftKey = leftKey;
            this.rightKey = rightKey;
            this.columns = columns;
        }


        @Override
        public PolyValue[] current() {
            return output.get( position );
        }


        @Override
        public boolean moveNext() {
            if ( closed ) {
                return false;
            }
            try {
                while ( ++position >= output.size() ) {
                    if ( exhausted ) {
                        close();
                        return false;
                    }
                    fillBatch();
                    position = -1;
                }
                return true;
            } catch ( RuntimeException | Error failure ) {
                close();
                throw failure;
            }
        }


        private void fillBatch() {
            output.clear();
            List<PolyValue[]> batch = new ArrayList<>( BatchedKeyLookup.BATCH_SIZE );
            LinkedHashSet<PolyValue> keys = new LinkedHashSet<>();
            for ( int i = 0; i < BatchedKeyLookup.BATCH_SIZE; i++ ) {
                if ( !source.moveNext() ) {
                    exhausted = true;
                    break;
                }
                PolyValue[] row = source.current();
                PolyValue key = row[leftKey];
                if ( key != null && !key.isNull() ) {
                    keys.add( key );
                    batch.add( row.clone() );
                }
            }
            if ( keys.isEmpty() ) {
                return;
            }

            Map<PolyValue, PolyValue[]> byKey = new HashMap<>();
            for ( PolyValue[] row : target.lookup( context, columns, rightKey, List.copyOf( keys ) ) ) {
                byKey.put( row[rightKey], row ); // The lookup column is the complete, non-null primary key.
            }
            for ( PolyValue[] left : batch ) {
                PolyValue[] right = byKey.get( left[leftKey] );
                if ( right != null ) {
                    PolyValue[] joined = Arrays.copyOf( left, left.length + right.length );
                    System.arraycopy( right, 0, joined, left.length, right.length );
                    output.add( joined );
                }
            }
        }


        @Override
        public void reset() {
            throw new UnsupportedOperationException();
        }


        @Override
        public void close() {
            if ( !closed ) {
                closed = true;
                source.close();
            }
        }
    }

}

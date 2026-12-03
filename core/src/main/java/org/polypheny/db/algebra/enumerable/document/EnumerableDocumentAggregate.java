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

package org.polypheny.db.algebra.enumerable.document;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.core.LaxAggregateCall;
import org.polypheny.db.algebra.core.document.DocumentAggregate;
import org.polypheny.db.algebra.enumerable.EnumerableAlg;
import org.polypheny.db.algebra.enumerable.EnumerableAlgImplementor;
import org.polypheny.db.algebra.enumerable.JavaTupleFormat;
import org.polypheny.db.algebra.enumerable.PhysTypeImpl;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.functions.MqlFunctions;
import org.polypheny.db.functions.MqlNumericAccumulator;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.rex.RexNameRef;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyLong;

/** BSON grouping and accumulation for stores that cannot push down a document aggregate. */
public class EnumerableDocumentAggregate extends DocumentAggregate implements EnumerableAlg {

    private static final PolyString ID = PolyString.of( DocumentType.DOCUMENT_ID );


    EnumerableDocumentAggregate( AlgCluster cluster, AlgTraitSet traits, AlgNode input, @Nullable RexNameRef group, List<LaxAggregateCall> calls ) {
        super( cluster, traits, input, group, calls, OutputMode.GROUP );
    }


    static boolean supports( LaxAggregateCall call ) {
        if ( call.isDistinct() || call.getInput().filter( input -> !(input instanceof RexNameRef) ).isPresent() ) {
            return false;
        }
        return switch ( call.function.getKind() ) {
            case SUM, SUM0, AVG, MIN, MAX, COUNT, STDDEV_POP, STDDEV_SAMP -> true;
            default -> false;
        };
    }


    @Override
    public AlgNode copy( AlgTraitSet traits, List<AlgNode> inputs ) {
        return new EnumerableDocumentAggregate( getCluster(), traits, sole( inputs ), getGroup().orElse( null ), aggCalls );
    }


    @Override
    public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
        BlockBuilder builder = new BlockBuilder();
        Result child = implementor.visitChild( this, 0, (EnumerableAlg) input, Prefer.ARRAY );
        Expression rows = builder.append( "aggregateInput", child.block() );
        List<Expression> calls = aggCalls.stream().map( call -> (Expression) Expressions.new_( AccumulatorCall.class,
                PolyString.of( call.name ).asExpression(),
                Expressions.constant( call.function.getKind() ),
                pathExpression( call.getInput().map( RexNameRef.class::cast ).orElse( null ) ) ) ).toList();
        Expression aggregate = Expressions.call( EnumerableDocumentAggregate.class, "aggregateRows", rows,
                pathExpression( getGroup().orElse( null ) ), Expressions.newArrayInit( AccumulatorCall.class, calls ) );
        builder.add( Expressions.return_( null, aggregate ) );
        return implementor.result( PhysTypeImpl.of( implementor.getTypeFactory(), getTupleType(), JavaTupleFormat.ARRAY ), builder.toBlock() );
    }


    private static Expression pathExpression( @Nullable RexNameRef reference ) {
        return reference == null
                ? Expressions.constant( null, List.class )
                : PolyList.copyOf( reference.names.stream().map( PolyString::of ).toList() ).asExpression();
    }


    public record AccumulatorCall( PolyString name, Kind kind, @Nullable List<PolyString> path ) {
    }


    @SuppressWarnings("unused")
    public static Enumerable<PolyValue[]> aggregateRows( Enumerable<PolyValue[]> source, @Nullable List<PolyString> groupPath, AccumulatorCall[] calls ) {
        Map<PolyValue, Accumulator[]> groups = new TreeMap<>( MqlFunctions::compareBsonValues );
        try ( Enumerator<PolyValue[]> input = source.enumerator() ) {
            while ( input.moveNext() ) {
                PolyValue document = input.current()[0];
                PolyValue key = groupPath == null ? PolyNull.NULL : MqlFunctions.docExprQueryValue( document, groupPath );
                Accumulator[] accumulators = groups.computeIfAbsent( nullish( key ) ? PolyNull.NULL : key, ignored -> newAccumulators( calls ) );
                for ( int i = 0; i < calls.length; i++ ) {
                    AccumulatorCall call = calls[i];
                    PolyValue value = call.path() == null ? document : MqlFunctions.docExprQueryValue( document, call.path() );
                    accumulators[i].add( value );
                }
            }
        }
        return Linq4j.asEnumerable( groups.entrySet() ).select( group -> {
            PolyDocument document = new PolyDocument();
            document.put( ID, group.getKey() );
            for ( int i = 0; i < calls.length; i++ ) {
                document.put( calls[i].name(), group.getValue()[i].value() );
            }
            return new PolyValue[]{ document };
        } );
    }


    private static Accumulator[] newAccumulators( AccumulatorCall[] calls ) {
        Accumulator[] result = new Accumulator[calls.length];
        for ( int i = 0; i < calls.length; i++ ) {
            result[i] = new Accumulator( calls[i].kind() );
        }
        return result;
    }


    private static boolean nullish( PolyValue value ) {
        return value == null || value.isNull() || value instanceof PolyDocument document && document.isUnset;
    }


    private static final class Accumulator {

        private final Kind kind;
        private final MqlNumericAccumulator totals;
        private long count;
        private double mean;
        private double squaredDeviation;
        private PolyValue extreme;


        private Accumulator( Kind kind ) {
            this.kind = kind;
            this.totals = switch ( kind ) {
                case SUM, SUM0, AVG -> new MqlNumericAccumulator();
                default -> null;
            };
        }


        private void add( PolyValue value ) {
            if ( nullish( value ) ) {
                return;
            }
            switch ( kind ) {
                case COUNT -> count++;
                case SUM, SUM0, AVG -> totals.add( value );
                case STDDEV_POP, STDDEV_SAMP -> {
                    if ( value instanceof PolyNumber number && !number.isTemporal() ) {
                        double n = number.doubleValue();
                        double delta = n - mean;
                        mean += delta / ++count;
                        squaredDeviation += delta * (n - mean);
                    }
                }
                case MIN, MAX -> {
                    if ( extreme == null || (kind == Kind.MIN
                            ? MqlFunctions.compareBsonValues( value, extreme ) < 0
                            : MqlFunctions.compareBsonValues( value, extreme ) > 0) ) {
                        extreme = value;
                    }
                }
                default -> throw new IllegalStateException( "Unsupported document accumulator: " + kind );
            }
        }


        private PolyValue value() {
            return switch ( kind ) {
                case COUNT -> PolyLong.of( count );
                case MIN, MAX -> extreme == null ? PolyNull.NULL : extreme;
                case AVG -> totals.average();
                case SUM, SUM0 -> totals.sum();
                case STDDEV_POP -> standardDeviation( count );
                case STDDEV_SAMP -> standardDeviation( count - 1 );
                default -> throw new IllegalStateException( "Unsupported document accumulator: " + kind );
            };
        }


        private PolyValue standardDeviation( long denominator ) {
            return denominator > 0 ? PolyDouble.of( Math.sqrt( squaredDeviation / denominator ) ) : PolyNull.NULL;
        }

    }

}

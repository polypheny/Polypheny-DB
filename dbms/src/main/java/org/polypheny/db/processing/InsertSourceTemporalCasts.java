/*
 * Copyright 2019-2025 The Polypheny Project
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


package org.polypheny.db.processing;


import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.adapter.DataStore;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.allocation.AllocationPlacement;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.functions.TemporalFunctions;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexDynamicParam;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexShuttle;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.temporal.PolyTime;
import org.polypheny.db.util.temporal.DateTimeUtils;


/** Evaluates constant temporal casts before the routed source compares or orders their results. */
final class InsertSourceTemporalCasts {

    private final Map<Long, PolyValue> bindings;
    private final Optional<DataStore<?>> scalarStore;
    private final Map<Long, RexNode> sourceCasts = new HashMap<>();
    private final Map<AlgNode, Set<Long>> sourceAdapters = new IdentityHashMap<>();
    private final Map<Optional<DataStore<?>>, RexShuttle> rewriters = new HashMap<>();
    private long nextPlaceholder;


    InsertSourceTemporalCasts( Statement statement, LogicalTable target, Map<Long, PolyValue> bindings, int parameterCount ) {
        this.bindings = bindings;
        nextPlaceholder = Math.max( parameterCount, bindings.keySet().stream().mapToLong( Long::longValue ).max().orElse( -1 ) + 1 );
        // A scanless SELECT produces one source result for the INSERT. Use the
        // earliest compatible placement even if the target also has replicas.
        scalarStore = statement.getTransaction().getSnapshot().alloc().getPlacementsFromLogical( target.id ).stream()
                .sorted( Comparator.comparingLong( placement -> placement.id ) )
                .map( AllocationPlacement::getAdapterId )
                .map( InsertSourceTemporalCasts::store )
                .flatMap( Optional::stream )
                .findFirst();
    }


    AlgNode mark( AlgNode source ) {
        // Routing rebuilds projects and filters and may simplify typed literals.
        // Keep the original casts out of those rewrites until placements are known.
        return mark( source, new RexShuttle() {
            @Override
            public RexNode visitCall( RexCall call ) {
                return IdentityDmlMaterializer.needsTemporalSourceEvaluation( call, null, false ) && hasTemporalOperand( call )
                        ? placeholder( call ) : super.visitCall( call );
            }


            @Override
            public RexNode visitLiteral( RexLiteral literal ) {
                return IdentityDmlMaterializer.needsTemporalSourceEvaluation( literal, literal.getValue(), false ) && hasTemporalOperand( literal )
                        ? placeholder( literal ) : literal;
            }


            @Override
            public RexNode visitDynamicParam( RexDynamicParam parameter ) {
                return IdentityDmlMaterializer.needsTemporalSourceEvaluation( parameter, bindings.get( parameter.getIndex() ), false ) && hasTemporalOperand( parameter )
                        ? placeholder( parameter ) : parameter;
            }
        } );
    }


    private boolean hasTemporalOperand( RexNode expression ) {
        while ( expression instanceof RexCall call && call.isA( Kind.CAST ) ) {
            PolyType target = call.getType().getPolyType();
            expression = call.getOperands().get( 0 );
            PolyType input = expression.getType().getPolyType();
            if ( input != target && (input != PolyType.TIMESTAMP || target != PolyType.TIME) ) {
                return false;
            }
        }
        PolyValue value = boundValue( expression );
        return value != null && value.getType() == expression.getType().getPolyType() && value.asTemporal().getMillisSinceEpoch() != null;
    }


    private PolyValue boundValue( RexNode expression ) {
        return expression instanceof RexLiteral literal ? literal.getValue()
                : expression instanceof RexDynamicParam parameter ? bindings.get( parameter.getIndex() ) : null;
    }


    private RexDynamicParam placeholder( RexNode cast ) {
        long index = nextPlaceholder++;
        sourceCasts.put( index, cast );
        return new RexDynamicParam( cast.getType(), index );
    }


    private static AlgNode mark( AlgNode node, RexShuttle marker ) {
        List<AlgNode> inputs = node.getInputs().stream().map( input -> mark( input, marker ) ).toList();
        return withInputs( node, inputs ).accept( marker );
    }


    AlgNode resolve( AlgNode source ) {
        collectAdapters( source );
        return resolve( source, scalarStore );
    }


    private Set<Long> collectAdapters( AlgNode node ) {
        Set<Long> adapters = new LinkedHashSet<>();
        if ( node.getEntity() instanceof AllocationEntity allocation ) {
            adapters.add( allocation.adapterId );
        } else if ( node.getEntity() instanceof PhysicalEntity physical ) {
            adapters.add( physical.adapterId );
        }
        for ( AlgNode input : node.getInputs() ) {
            adapters.addAll( collectAdapters( input ) );
        }
        sourceAdapters.put( node, adapters );
        return adapters;
    }


    private AlgNode resolve( AlgNode node, Optional<DataStore<?>> enclosingStore ) {
        Set<Long> adapters = sourceAdapters.get( node );
        // A scanless branch can inherit its enclosing query's store. An expression
        // above multiple adapters is evaluated by the coordinator.
        Optional<DataStore<?>> evaluationStore = adapters.isEmpty() ? enclosingStore
                : adapters.size() == 1 ? store( adapters.iterator().next() ) : Optional.empty();
        List<AlgNode> inputs = node.getInputs().stream().map( input -> resolve( input, evaluationStore ) ).toList();
        RexShuttle rewriter = rewriters.computeIfAbsent( evaluationStore, store -> new CastRewriter( store, node.getCluster().getRexBuilder() ) );
        return withInputs( node, inputs ).accept( rewriter );
    }


    private static AlgNode withInputs( AlgNode node, List<AlgNode> inputs ) {
        for ( int i = 0; i < inputs.size(); i++ ) {
            if ( inputs.get( i ) != node.getInput( i ) ) {
                return node.copy( node.getTraitSet(), inputs );
            }
        }
        return node;
    }


    private static Optional<DataStore<?>> store( long adapterId ) {
        return AdapterManager.getInstance().getStore( adapterId ).filter( DataStore::supportsReadInsertSource );
    }


    private class CastRewriter extends RexShuttle {

        private final Optional<DataStore<?>> store;
        private final RexBuilder rexBuilder;
        private final Map<RexNode, RexNode> evaluated = new HashMap<>();


        CastRewriter( Optional<DataStore<?>> store, RexBuilder rexBuilder ) {
            this.store = store;
            this.rexBuilder = rexBuilder;
        }


        @Override
        public RexNode visitDynamicParam( RexDynamicParam parameter ) {
            RexNode cast = sourceCasts.get( parameter.getIndex() );
            if ( cast == null ) {
                return parameter;
            }
            return evaluated.computeIfAbsent( cast, this::evaluate );
        }


        private RexNode evaluate( RexNode cast ) {
            RexNode operand = cast;
            while ( operand instanceof RexCall call ) {
                operand = call.getOperands().get( 0 );
            }
            PolyValue input = boundValue( operand );
            boolean extractingTime = cast.getType().getPolyType() == PolyType.TIME && input.isTimestamp();
            if ( store.isPresent() && !store.get().supportsTemporalSourceValue( input ) ) {
                if ( extractingTime ) {
                    return rexBuilder.makeCall( cast.getType(), OperatorRegistry.get( OperatorName.THROW ),
                            rexBuilder.makeLiteral( "Timestamp outside the source store range." ), rexBuilder.makeLiteral( "22008" ) );
                }
                return cast;
            }
            try {
                PolyValue value = fold( cast, extractingTime );
                return new RexLiteral( value, cast.getType(), cast.getType().getPolyType(), true );
            } catch ( ArithmeticException e ) {
                // Leave an unrepresentable conversion in the source expression,
                // where it is evaluated only when needed.
                return cast;
            }
        }


        private PolyValue fold( RexNode expression, boolean extractingTime ) {
            PolyValue value = expression instanceof RexCall call ? fold( call.getOperands().get( 0 ), extractingTime ) : boundValue( expression );
            if ( expression.getType().getPolyType() == PolyType.TIME && value.isTimestamp() ) {
                value = PolyTime.of( Math.toIntExact( DateTimeUtils.resetDate( value.asTimestamp().getMillisSinceEpoch() ) ) );
            }
            int precision = expression.getType().getPrecision();
            if ( store.isPresent() ) {
                return store.get().foldTemporalSourcePrecision( value, precision, extractingTime );
            }
            return value.isTime() ? TemporalFunctions.truncateTimePrecision( value.asTime(), precision )
                    : TemporalFunctions.truncateTimestampPrecision( value.asTimestamp(), precision );
        }

    }


}

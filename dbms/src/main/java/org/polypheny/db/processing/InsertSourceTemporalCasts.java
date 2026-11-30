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
import org.polypheny.db.adapter.DataStore.TemporalAssignment;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.allocation.AllocationPlacement;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.processing.IdentityDmlMaterializer.AssignmentInput;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexDynamicParam;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexShuttle;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyValue;


/** Evaluates constant temporal casts before the routed source compares or orders their results. */
final class InsertSourceTemporalCasts {

    private final Statement statement;
    private final Map<Long, PolyValue> bindings;
    private final Optional<DataStore<?>> scalarStore;
    private final Map<Long, RexNode> sourceCasts = new HashMap<>();
    private final Map<AlgNode, Set<Long>> sourceAdapters = new IdentityHashMap<>();
    private final Map<Optional<DataStore<?>>, RexShuttle> rewriters = new HashMap<>();
    private long nextPlaceholder;


    InsertSourceTemporalCasts( Statement statement, LogicalTable target, Map<Long, PolyValue> bindings, int parameterCount ) {
        this.statement = statement;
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
                return IdentityDmlMaterializer.needsTemporalSourceEvaluation( literal, literal.getValue(), false ) ? placeholder( literal ) : literal;
            }


            @Override
            public RexNode visitDynamicParam( RexDynamicParam parameter ) {
                return IdentityDmlMaterializer.needsTemporalSourceEvaluation( parameter, bindings.get( parameter.getIndex() ), false )
                        ? placeholder( parameter ) : parameter;
            }
        } );
    }


    private boolean hasTemporalOperand( RexNode expression ) {
        while ( expression instanceof RexCall call && call.isA( Kind.CAST ) ) {
            expression = call.getOperands().get( 0 );
        }
        PolyValue value = expression instanceof RexLiteral literal ? literal.getValue()
                : expression instanceof RexDynamicParam parameter ? bindings.get( parameter.getIndex() ) : null;
        return value != null && (value.isTime() || value.isTimestamp()) && value.asTemporal().getMillisSinceEpoch() != null;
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
        // A scanless branch can also run on the store used by its enclosing query.
        Optional<DataStore<?>> evaluationStore = adapters.size() == 1 ? store( adapters.iterator().next() ).or( () -> enclosingStore ) : enclosingStore;
        List<AlgNode> inputs = node.getInputs().stream().map( input -> resolve( input, evaluationStore ) ).toList();
        RexShuttle rewriter = rewriters.computeIfAbsent( evaluationStore, key -> new CastRewriter( key, node ) );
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
        private final AlgNode source;
        private final Map<RexNode, RexLiteral> evaluated = new HashMap<>();


        CastRewriter( Optional<DataStore<?>> store, AlgNode source ) {
            this.store = store;
            this.source = source;
        }


        @Override
        public RexNode visitDynamicParam( RexDynamicParam parameter ) {
            RexNode cast = sourceCasts.get( parameter.getIndex() );
            if ( cast == null ) {
                return parameter;
            }
            return store.isEmpty() ? cast : evaluated.computeIfAbsent( cast, this::evaluate );
        }


        private RexLiteral evaluate( RexNode cast ) {
            RexNode expression = IdentityDmlMaterializer.removeTemporalWidening( cast );
            // Bind the full payload even when DML literal parameterization is off.
            // Rendering a narrowed RexLiteral inline can truncate it before CAST.
            AssignmentInput input = IdentityDmlMaterializer.assignmentInput( expression, bindings, true );
            TemporalAssignment assignment = new TemporalAssignment( PolyNull.NULL, input.expression(), input.parameters() );
            PolyValue value = store.orElseThrow().castTemporalAssignments( statement.getTransaction(), source.getCluster(), input.type(),
                    false, List.of( assignment ) ).get( 0 );
            return new RexLiteral( value, cast.getType(), cast.getType().getPolyType(), true );
        }

    }


}

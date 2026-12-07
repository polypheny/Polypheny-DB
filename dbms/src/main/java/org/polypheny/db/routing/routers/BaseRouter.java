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

package org.polypheny.db.routing.routers;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.NotImplementedException;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.algebra.PlanKey;
import org.polypheny.db.algebra.core.JoinAlgType;
import org.polypheny.db.algebra.core.common.Scan;
import org.polypheny.db.algebra.core.document.DocumentScan;
import org.polypheny.db.algebra.core.document.DocumentValues;
import org.polypheny.db.algebra.core.lpg.LpgAlg;
import org.polypheny.db.algebra.logical.common.LogicalForeignKeyGraph;
import org.polypheny.db.algebra.logical.common.LogicalTransformer;
import org.polypheny.db.algebra.logical.document.LogicalDocumentScan;
import org.polypheny.db.algebra.logical.document.LogicalDocumentValues;
import org.polypheny.db.algebra.logical.lpg.LogicalLpgScan;
import org.polypheny.db.algebra.logical.relational.LogicalRelUnion;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.algebra.type.AlgDataTypeFieldImpl;
import org.polypheny.db.algebra.type.AlgRecordType;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.algebra.type.GraphType;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.Entity;
import org.polypheny.db.catalog.entity.allocation.AllocationColumn;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.allocation.AllocationPartition;
import org.polypheny.db.catalog.entity.allocation.AllocationPlacement;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalEntity;
import org.polypheny.db.catalog.entity.logical.LogicalGraph;
import org.polypheny.db.catalog.entity.logical.LogicalGraph.SubstitutionGraph;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.partition.HashPartitionPruning;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.routing.ColumnDistribution;
import org.polypheny.db.routing.ColumnDistribution.FullPartition;
import org.polypheny.db.routing.ColumnDistribution.PartialPartition;
import org.polypheny.db.routing.ColumnDistribution.RoutedDistribution;
import org.polypheny.db.routing.Router;
import org.polypheny.db.routing.RoutingContext;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.tools.RoutedAlgBuilder;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.graph.PolyNode;
import org.polypheny.db.util.Pair;
import org.polypheny.db.util.mapping.Mappings;


/**
 * Base Router for all routers including DML, DQL and Cached plans.
 */
@Slf4j
public abstract class BaseRouter implements Router {

    public static final Cache<PlanKey, RoutedDistribution> joinedScanCache = CacheBuilder.newBuilder()
            .maximumSize( RuntimeConfig.JOINED_TABLE_SCAN_CACHE_SIZE.getInteger() )
            .build();

    final static Catalog catalog = Catalog.getInstance();


    static {
        RuntimeConfig.JOINED_TABLE_SCAN_CACHE_SIZE.setRequiresRestart( true );
    }


    public AlgNode recursiveCopy( AlgNode node ) {
        List<AlgNode> inputs = new LinkedList<>();
        if ( node.getInputs() != null && !node.getInputs().isEmpty() ) {
            for ( AlgNode input : node.getInputs() ) {
                inputs.add( recursiveCopy( input ) );
            }
        }
        return node.copy( node.getTraitSet(), inputs );
    }


    public RoutedAlgBuilder handleRelScan(
            RoutedAlgBuilder builder,
            Statement statement,
            Entity entity ) {

        LogicalEntity table;

        if ( entity.unwrap( LogicalTable.class ).isPresent() ) {
            List<AllocationEntity> allocations = statement.getTransaction().getSnapshot().alloc().getFromLogical( entity.id );
            table = entity.unwrapOrThrow( LogicalTable.class );
            builder.relScan( allocations.get( 0 ) );
        } else if ( entity.unwrap( AllocationTable.class ).isPresent() ) {
            builder.relScan( entity.unwrap( AllocationTable.class ).get() );
            table = statement.getTransaction().getSnapshot().rel().getTable( entity.unwrapOrThrow( AllocationTable.class ).logicalId ).orElseThrow();
        } else {
            throw new NotImplementedException();
        }

        if ( table.getTupleType().getFieldCount() == builder.peek().getTupleType().getFieldCount() && !table.getTupleType().equals( builder.peek().getTupleType() ) ) {
            // we adjust the
            Map<String, Integer> namesIndexMapping = table.getTupleType().getFields().stream().collect( Collectors.toMap( AlgDataTypeField::getName, AlgDataTypeField::getIndex ) );
            List<Integer> target = builder.peek().getTupleType().getFields().stream().map( f -> namesIndexMapping.get( f.getName() ) ).toList();
            builder.permute( Mappings.bijection( target ) );
        }

        return builder;
    }


    public DocumentScan<Entity> handleDocScan(
            DocumentScan<?> scan,
            Statement statement,
            @Nullable List<Long> excludedPlacements ) {
        Snapshot snapshot = statement.getTransaction().getSnapshot();

        List<AllocationPlacement> placements = snapshot.alloc().getPlacementsFromLogical( scan.entity.id ).stream().filter( p -> excludedPlacements == null || !excludedPlacements.contains( p.id ) ).toList();

        List<AllocationPartition> partitions = snapshot.alloc().getPartitionsFromLogical( scan.entity.id );

        for ( AllocationPlacement placement : placements ) {
            AllocationEntity allocation = snapshot.alloc().getAlloc( placement.id, partitions.get( 0 ).id ).orElseThrow();

            // a native placement was used, we go with that
            return new LogicalDocumentScan( scan.getCluster(), scan.getTraitSet(), allocation.withName( scan.entity.name ) );
        }

        throw new GenericRuntimeException( "Error while routing graph query." );

    }


    public RoutedAlgBuilder handleValues( LogicalRelValues node, RoutedAlgBuilder builder ) {
        return builder.values( node.tuples, node.getTupleType() );
    }


    protected List<RoutedAlgBuilder> handleValues( LogicalRelValues node, List<RoutedAlgBuilder> builders ) {
        return builders.stream().map( builder -> builder.values( node.tuples, node.getTupleType() ) ).toList();
    }


    protected RoutedAlgBuilder handleDocuments( LogicalDocumentValues node, RoutedAlgBuilder builder ) {
        return builder.documents( node.documents, node.getTupleType() );
    }


    public RoutedAlgBuilder handleGeneric( AlgNode node, RoutedAlgBuilder builder ) {
        final List<RoutedAlgBuilder> result = handleGeneric( node, Lists.newArrayList( builder ) );
        if ( result.size() > 1 ) {
            log.error( "Single handle generic with multiple results " );
        }
        return result.get( 0 );
    }


    protected List<RoutedAlgBuilder> handleGeneric( AlgNode node, List<RoutedAlgBuilder> builders ) {
        switch ( node.getInputs().size() ) {
            case 1:
                builders.forEach(
                        builder -> builder.replaceTop( node.copy( node.getTraitSet(), ImmutableList.of( builder.peek( 0 ) ) ) )
                );
                break;
            case 2:
                builders.forEach(
                        builder -> builder.replaceTop(
                                node.copy( node.getTraitSet(), ImmutableList.of( builder.peek( 1 ), builder.peek( 0 ) ) )
                                , 2 )
                );
                break;
            default:
                if ( node instanceof LogicalRelUnion l ) {
                    builders.forEach(
                            builder -> {
                                List<AlgNode> inputs = new ArrayList<>();
                                for ( int i = 0; i < node.getInputs().size(); i++ ) {
                                    inputs.add( builder.peek( i ) );
                                }
                                builder.replaceTop(
                                        node.copy( node.getTraitSet(), inputs )
                                        , l.getInputs().size() );
                            }
                    );
                    break;
                }
                throw new GenericRuntimeException( "Unexpected number of input elements: " + node.getInputs().size() );
        }
        return builders;
    }


    public AlgNode buildJoinedScan( ColumnDistribution columnDistribution, RoutingContext context ) {
        RoutedAlgBuilder builder = context.getRoutedAlgBuilder();

        Optional<PlanKey> cacheKey = RuntimeConfig.JOINED_TABLE_SCAN_CACHE.getBoolean() && context.getStatement().getTransaction().getUseCache()
                ? columnDistribution.cacheKey( Catalog.snapshot() )
                : Optional.empty();
        // Rebuild the scan in this statement's cluster, using the cached placement decision.
        RoutedDistribution routedDistribution = cacheKey
                .map( key -> joinedScanCache.asMap().computeIfAbsent( key, ignored -> columnDistribution.route() ) )
                .orElseGet( columnDistribution::route );
        context.routedDistribution = routedDistribution;

        for ( FullPartition partition : routedDistribution.partitions() ) {

            if ( !partition.needsJoin() ) {
                PartialPartition partitionColumns = partition.partials().get( 0 );

                builder = handleRelScan(
                        builder,
                        context.getStatement(),
                        partitionColumns.entity() );
                // Final project
                buildFinalProject( builder, partitionColumns.columns() );

            } else {
                // We need to join placements on different adapters

                Deque<String> queue = new ArrayDeque<>();
                boolean first = true;
                for ( PartialPartition allocation : partition.partials() ) {
                    List<AllocationColumn> ordered = allocation.columns().stream().sorted( Comparator.comparingInt( a -> a.position ) ).toList();
                    handleRelScan( builder, context.getStatement(), allocation.entity() );

                    RoutedAlgBuilder finalBuilder = builder;
                    // project away all unnecessary columns
                    builder.project( ordered.stream().map( a -> finalBuilder.field( a.getLogicalColumnName() ) ).toList() );
                    if ( first ) {
                        first = false;
                        continue;
                    }

                    List<RexNode> rexNodes = new ArrayList<>();
                    for ( AllocationColumn p : ordered ) {
                        if ( columnDistribution.getPrimaryIds().contains( p.columnId ) ) {
                            String alias = p.placementId + "_" + p.columnId;
                            rexNodes.add( builder.alias( builder.field( p.getLogicalColumnName() ), alias ) );
                            queue.addFirst( alias );
                            queue.addFirst( p.getLogicalColumnName() );
                        } else {
                            rexNodes.add( builder.field( p.getLogicalColumnName() ) );
                        }
                    }
                    builder.project( rexNodes );
                    List<RexNode> joinConditions = new ArrayList<>();
                    for ( int i = 0; i < columnDistribution.getPrimaryIds().size(); i++ ) {
                        joinConditions.add( builder.equals(
                                builder.field( 2, queue.removeFirst() ),
                                builder.field( 2, queue.removeFirst() ) ) );
                    }
                    builder.join( JoinAlgType.INNER, joinConditions );

                }
                // Final project
                buildFinalProject( builder, partition.getOrderedColumns() );
            }
        }

        if ( columnDistribution.getPartitions().size() == 1 ) {
            return builder.build();
        }

        builder.union( true, columnDistribution.getPartitions().size() );

        AlgNode node = builder.build();
        // todo dl: remove after RowType refactor
        if ( catalog.getSnapshot().getNamespace( columnDistribution.getTable().namespaceId ).orElseThrow().dataModel == DataModel.DOCUMENT ) {
            AlgDataType rowType = new AlgRecordType( List.of( new AlgDataTypeFieldImpl( 1L, DocumentType.DOCUMENT_FIELD, 0, context.getCluster().getTypeFactory().createPolyType( PolyType.DOCUMENT ) ) ) );
            builder.push( LogicalTransformer.create(
                    node.getCluster(),
                    List.of( node ),
                    null,
                    ModelTrait.DOCUMENT,
                    ModelTrait.RELATIONAL,
                    rowType,
                    true ) );
            node = builder.build();
        }

        return node;
    }


    private void buildFinalProject( RoutedAlgBuilder builder, List<AllocationColumn> currentPlacements ) {
        List<RexNode> rexNodes = new ArrayList<>();
        List<LogicalColumn> placementList = currentPlacements.stream()
                .map( col -> catalog.getSnapshot().rel().getColumn( col.columnId ).orElseThrow() )
                .sorted( Comparator.comparingInt( col -> col.position ) )
                .toList();
        for ( LogicalColumn catalogColumn : placementList ) {
            rexNodes.add( builder.field( catalogColumn.name ) );
        }
        builder.project( rexNodes );
    }


    public AlgNode handleGraphScan( LogicalLpgScan alg, Statement statement, @Nullable AllocationEntity targetAlloc, @Nullable List<Long> excludedPlacements ) {
        return handleGraphScan( alg, statement, targetAlloc, excludedPlacements, Set.of() );
    }


    protected AlgNode handleGraphScan( LogicalLpgScan alg, Statement statement, @Nullable AllocationEntity targetAlloc, @Nullable List<Long> excludedPlacements, Set<String> properties ) {
        return handleGraphScan( alg, statement, targetAlloc, excludedPlacements, properties, null );
    }


    protected AlgNode handleGraphScan( LogicalLpgScan alg, Statement statement, @Nullable AllocationEntity targetAlloc, @Nullable List<Long> excludedPlacements, Set<String> properties, @Nullable PolyNode partitionPattern ) {
        return handleGraphScan( alg, statement, targetAlloc, excludedPlacements, properties, partitionPattern, false );
    }


    protected AlgNode handleGraphScan( LogicalLpgScan alg, Statement statement, @Nullable AllocationEntity targetAlloc, @Nullable List<Long> excludedPlacements, Set<String> properties, @Nullable PolyNode partitionPattern, boolean onlyIncidentNodes ) {
        Snapshot snapshot = statement.getTransaction().getSnapshot();

        LogicalNamespace namespace = snapshot.getNamespace( alg.entity.namespaceId ).orElseThrow();

        LogicalGraph graph = alg.entity.unwrapOrThrow( LogicalGraph.class );

        List<AllocationPlacement> placements = snapshot.alloc().getPlacementsFromLogical( graph.id ).stream().filter( p -> excludedPlacements == null || !excludedPlacements.contains( p.id ) ).toList();
        if ( targetAlloc != null ) {
            return new LogicalLpgScan( alg.getCluster(), alg.getTraitSet(), targetAlloc, alg.getTupleType(), alg.isNodesOnly() );
        }

        for ( AllocationPlacement placement : placements ) {
            List<AllocationPartition> partitions = snapshot.alloc().getPartitionsFromLogical( graph.id );
            if ( partitions.size() != 1 ) {
                throw new GenericRuntimeException( "Graphs with multiple partitions are not supported yet." );
            }
            Optional<AllocationEntity> optEntity = snapshot.alloc().getAlloc( placement.id, partitions.get( 0 ).id );
            if ( optEntity.isEmpty() ) {
                throw new GenericRuntimeException( "Error while routing graph query." );
            }
            AllocationEntity entity = optEntity.orElseThrow();

            // a native placement was used, we go with that
            return new LogicalLpgScan( alg.getCluster(), alg.getTraitSet(), entity, alg.getTupleType(), alg.isNodesOnly() );
        }

        // cross-modal?
        if ( namespace.dataModel == DataModel.DOCUMENT || namespace.dataModel == DataModel.RELATIONAL ) {
            return handleGraphCrossModel( alg, statement, graph, namespace, snapshot, properties, partitionPattern, onlyIncidentNodes );
        }

        throw new GenericRuntimeException( "Error while routing graph query." );

        // rather naive selection strategy
    }


    @NotNull
    private LogicalTransformer handleGraphCrossModel( LogicalLpgScan alg, Statement statement, LogicalGraph graph, LogicalNamespace namespace, Snapshot snapshot, Set<String> properties, @Nullable PolyNode partitionPattern, boolean onlyIncidentNodes ) {
        if ( graph.unwrap( SubstitutionGraph.class ).isEmpty() ) {
            throw new GenericRuntimeException( "Error while routing cross-model graph query." );
        }
        SubstitutionGraph substitutionGraph = graph.unwrap( SubstitutionGraph.class ).get();
        List<Pair<String, AlgNode>> scans = new ArrayList<>();
        List<PolyString> names = substitutionGraph.names;
        Set<Long> incident = Set.of();
        if ( namespace.dataModel == DataModel.RELATIONAL ) {
            incident = snapshot.rel().getForeignKeys().stream()
                    .filter( key -> key.namespaceId == namespace.id && key.referencedKeyNamespaceId == namespace.id )
                    .flatMap( key -> Stream.of( key.entityId, key.referencedKeyEntityId ) ).collect( Collectors.toSet() );
        }
        if ( !incident.isEmpty() && !alg.isNodesOnly() ) {
            // An unlabeled endpoint or a variable-length path may visit a table absent from the query's label list.
            // Every node in a nonempty path is incident to a declared key. Mixed and zero-length patterns can also see isolated rows.
            Set<Long> endpoints = incident;
            names = snapshot.rel().getTables( namespace.id, null ).stream()
                    .filter( table -> table.entityType != EntityType.VIEW && (!onlyIncidentNodes || endpoints.contains( table.id )) )
                    .map( table -> PolyString.of( table.name ) ).toList();
        } else if ( names.isEmpty() ) {
            names = namespace.dataModel == DataModel.DOCUMENT
                    ? snapshot.doc().getCollections( graph.namespaceId, null ).stream().map( c -> PolyString.of( c.name ) ).toList()
                    : snapshot.rel().getTables( graph.namespaceId, null ).stream().filter( table -> table.entityType != EntityType.VIEW )
                            .map( table -> PolyString.of( table.name ) ).toList();
        }

        for ( PolyString name : names.stream().distinct().toList() ) {
            if ( namespace.dataModel == DataModel.DOCUMENT ) {
                snapshot.doc().getCollection( graph.id, name.value ).ifPresent( c -> {
                    RoutedAlgBuilder algBuilder = RoutedAlgBuilder.create( statement, alg.getCluster() );
                    AlgNode scan = algBuilder.documentScan( c ).build();
                    routeDocument( algBuilder, scan, statement );
                    scans.add( Pair.of( name.value, algBuilder.build() ) );
                } );
            } else if ( namespace.dataModel == DataModel.RELATIONAL ) {
                snapshot.rel().getTable( graph.namespaceId, name.value ).ifPresent( table -> {
                    List<Long> columnIds = graphTableColumns( table, properties, snapshot );
                    List<Long> partitionIds = HashPartitionPruning.matchingPartition( table, name, partitionPattern, columnIds.size(), statement )
                            .map( List::of )
                            .orElseGet( () -> snapshot.alloc().getPartitionsFromLogical( table.id ).stream().map( partition -> partition.id ).toList() );
                    ColumnDistribution distribution = new ColumnDistribution( table.id, columnIds, partitionIds, partitionIds, List.of(), snapshot );
                    AlgNode scan = buildJoinedScan( distribution, new RoutingContext( alg.getCluster(), statement, null ) );
                    scans.add( Pair.of( name.value, scan ) );
                } );
            }
        }

        if ( !incident.isEmpty() ) {
            return new LogicalForeignKeyGraph( alg.getCluster(), alg.getTraitSet(), Pair.right( scans ), Pair.left( scans ), namespace.name, alg.isNodesOnly() );
        }
        return new LogicalTransformer( alg.getCluster(), alg.getTraitSet(), Pair.right( scans ), Pair.left( scans ), namespace.dataModel.getModelTrait(), ModelTrait.GRAPH, GraphType.of(), true );
    }


    private static List<Long> graphTableColumns( LogicalTable table, Set<String> properties, Snapshot snapshot ) {
        List<LogicalColumn> columns = snapshot.rel().getColumns( table.id );
        if ( properties.isEmpty() || table.primaryKey == null ) {
            return columns.stream().map( column -> column.id ).toList();
        }
        // All vertical fragments carry the key. It joins split properties and preserves a row for missing properties.
        List<Long> primaryKey = snapshot.rel().getPrimaryKey( table.primaryKey ).orElseThrow().fieldIds;
        List<Long> required = columns.stream().filter( c -> primaryKey.contains( c.id ) || properties.contains( c.name ) ).map( c -> c.id ).toList();
        if ( required.size() == 1 && columns.size() > 1 ) {
            // The one-field table-to-node conversion has its own scalar mapping. For an originally wider
            // table retain a companion on the same fragment as the (sole) primary key to keep typed properties.
            long key = required.get( 0 );
            return List.of( key, columns.stream().filter( c -> c.id != key ).findFirst().orElseThrow().id );
        }
        return required;
    }


    @Override
    public List<RoutedAlgBuilder> route( AlgRoot algRoot, RoutingContext context ) {
        throw new UnsupportedOperationException();
    }


    @Override
    public void resetCaches() {
        throw new UnsupportedOperationException();
    }


    @Override
    public <T extends AlgNode & LpgAlg> AlgNode routeGraph( RoutedAlgBuilder builder, T alg, Statement statement ) {
        throw new UnsupportedOperationException();
    }


    @Override
    public AlgNode routeDocument( RoutedAlgBuilder builder, AlgNode alg, Statement statement ) {
        if ( alg.getInputs().size() == 1 ) {
            routeDocument( builder, alg.getInput( 0 ), statement );
            if ( builder.stackSize() > 0 ) {
                alg.replaceInput( 0, builder.build() );
            }
            return alg;
        } else if ( alg instanceof DocumentScan ) {
            builder.push( handleDocScan( (DocumentScan<?>) alg, statement, null ) );
            return alg;
        } else if ( alg instanceof DocumentValues ) {
            return alg;
        } else if ( alg.getModel() != DataModel.DOCUMENT ) {
            // cross model
            if ( alg instanceof Scan<?> scan ) {
                switch ( alg.getModel() ) {
                    case RELATIONAL -> {
                        handleRelScan( builder, statement, scan.entity );
                    }
                    case DOCUMENT -> {
                        throw new GenericRuntimeException( "Error while routing graph query." );
                    }
                    case GRAPH -> {
                        handleGraphScan( (LogicalLpgScan) alg, statement, (AllocationEntity) scan.entity, List.of() );
                    }
                }
            } else {
                this.handleGeneric( alg, builder );
            }

            return alg;
        }
        throw new UnsupportedOperationException();
    }


}

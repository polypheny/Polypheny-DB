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

package org.polypheny.db.routing;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.algebra.logical.lpg.LogicalLpgMatch;
import org.polypheny.db.catalog.entity.logical.LogicalForeignKey;
import org.polypheny.db.catalog.entity.logical.LogicalGraph.SubstitutionGraph;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.snapshot.LogicalRelSnapshot;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.type.entity.graph.PolyEdge;
import org.polypheny.db.type.entity.graph.PolyEdge.EdgeDirection;
import org.polypheny.db.type.entity.graph.PolyNode;
import org.polypheny.db.type.entity.graph.PolyPath;


/** The logical tables read by a relational graph scan, shared by routing and lock acquisition. */
public final class RelationalGraphInputs {

    private RelationalGraphInputs() {
    }


    public static List<LogicalTable> tables( Snapshot snapshot, SubstitutionGraph graph, boolean nodesOnly, @Nullable LogicalLpgMatch match ) {
        var rel = snapshot.rel();
        long namespace = graph.namespaceId;
        List<LogicalForeignKey> keys = nodesOnly ? List.of() : rel.getForeignKeys().stream()
                .filter( fk -> fk.namespaceId == namespace && fk.referencedKeyNamespaceId == namespace ).toList();
        boolean onlyIncidentNodes = match != null && match.requiresIncidentNodes();
        // A named substitution scan also occurs in saved logical plans that predate FK traversal.
        if ( !onlyIncidentNodes && !graph.names.isEmpty() && keys.isEmpty() ) {
            return graph.names.stream().distinct().map( label -> rel.getTable( namespace, label.value )
                            .filter( table -> table.name.equals( label.value ) ) )
                    .flatMap( Optional::stream ).filter( table -> table.entityType != EntityType.VIEW ).toList();
        }

        Set<Long> endpoints = new HashSet<>();
        if ( onlyIncidentNodes ) {
            List<PolyPath> paths = match.getMatches().stream().map( call -> ((RexLiteral) call.operands.get( 1 )).value.asPath() ).toList();
            boolean singleHops = paths.stream().flatMap( path -> path.getEdges().stream() )
                    .allMatch( edge -> edge.getMinLength() == 1 && Integer.valueOf( 1 ).equals( edge.getMaxLength() ) );
            if ( singleHops ) {
                paths.forEach( path -> addPathTables( rel, keys, path, endpoints ) );
            } else {
                keys.forEach( key -> {
                    endpoints.add( key.entityId );
                    endpoints.add( key.referencedKeyEntityId );
                } );
            }
        }
        return rel.getTables( namespace, null ).stream()
                .filter( table -> table.entityType != EntityType.VIEW )
                .filter( table -> !onlyIncidentNodes || endpoints.contains( table.id ) ).toList();
    }


    private record Hop( long left, long right ) {
    }


    /** Keep catalog hops reachable from both ends of the pattern. This does not inspect row data. */
    private static void addPathTables( LogicalRelSnapshot rel, List<LogicalForeignKey> keys, PolyPath path, Set<Long> tables ) {
        List<List<Hop>> steps = new ArrayList<>();
        Set<Long> reachable = Set.of();
        for ( int i = 0; i < path.getEdges().size(); i++ ) {
            PolyEdge edge = path.getEdges().get( i );
            PolyNode left = path.getNodes().get( i );
            PolyNode right = path.getNodes().get( i + 1 );
            List<Hop> step = new ArrayList<>();
            for ( LogicalForeignKey key : keys ) {
                if ( !edge.labels.isEmpty() && edge.labels.stream().noneMatch( type -> type.value.equals( key.name ) ) ) {
                    continue;
                }
                String source = rel.getTable( key.entityId ).orElseThrow().name;
                String target = rel.getTable( key.referencedKeyEntityId ).orElseThrow().name;
                if ( edge.direction != EdgeDirection.RIGHT_TO_LEFT && matchesTable( left, source ) && matchesTable( right, target )
                        && (i == 0 || reachable.contains( key.entityId )) ) {
                    step.add( new Hop( key.entityId, key.referencedKeyEntityId ) );
                }
                if ( edge.direction != EdgeDirection.LEFT_TO_RIGHT && matchesTable( left, target ) && matchesTable( right, source )
                        && (i == 0 || reachable.contains( key.referencedKeyEntityId )) ) {
                    step.add( new Hop( key.referencedKeyEntityId, key.entityId ) );
                }
            }
            if ( step.isEmpty() ) {
                return;
            }
            steps.add( step );
            reachable = step.stream().map( Hop::right ).collect( Collectors.toSet() );
        }
        tables.addAll( reachable );
        for ( int i = steps.size() - 1; i >= 0; i-- ) {
            Set<Long> next = reachable;
            reachable = steps.get( i ).stream().filter( hop -> next.contains( hop.right ) ).map( Hop::left ).collect( Collectors.toSet() );
            tables.addAll( reachable );
        }
    }


    private static boolean matchesTable( PolyNode node, String table ) {
        return node.labels.stream().allMatch( label -> label.value.equals( table ) );
    }

}

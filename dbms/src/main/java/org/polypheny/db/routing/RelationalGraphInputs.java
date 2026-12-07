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

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.polypheny.db.catalog.entity.logical.LogicalGraph.SubstitutionGraph;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.snapshot.Snapshot;


/** The logical tables read by a relational graph scan, shared by routing and lock acquisition. */
public final class RelationalGraphInputs {

    private RelationalGraphInputs() {
    }


    public static List<LogicalTable> tables( Snapshot snapshot, SubstitutionGraph graph, boolean nodesOnly, boolean onlyIncidentNodes ) {
        var rel = snapshot.rel();
        long namespace = graph.namespaceId;
        Set<Long> endpoints = nodesOnly ? Set.of() : rel.getForeignKeys().stream()
                .filter( fk -> fk.namespaceId == namespace && fk.referencedKeyNamespaceId == namespace )
                .flatMap( fk -> Stream.of( fk.entityId, fk.referencedKeyEntityId ) ).collect( Collectors.toSet() );
        // A named substitution scan also occurs in saved logical plans that predate FK traversal.
        if ( !graph.names.isEmpty() && endpoints.isEmpty() ) {
            return graph.names.stream().distinct().map( label -> rel.getTable( namespace, label.value )
                            .filter( table -> table.name.equals( label.value ) ) )
                    .flatMap( Optional::stream ).filter( table -> table.entityType != EntityType.VIEW ).toList();
        }

        return rel.getTables( namespace, null ).stream()
                .filter( table -> table.entityType != EntityType.VIEW )
                .filter( table -> !onlyIncidentNodes || endpoints.contains( table.id ) ).toList();
    }

}

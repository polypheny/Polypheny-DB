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

package org.polypheny.db.functions;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.catalog.entity.logical.LogicalForeignKey;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.graph.PolyDictionary;
import org.polypheny.db.type.entity.graph.PolyEdge;
import org.polypheny.db.type.entity.graph.PolyEdge.EdgeDirection;
import org.polypheny.db.type.entity.graph.PolyGraph;
import org.polypheny.db.type.entity.graph.PolyNode;
import org.polypheny.db.type.entity.relational.PolyMap;
import org.polypheny.db.util.ByteString;


/** Foreign-key bindings from the executing statement's catalog snapshot. Node and edge identities are scoped to one execution. */
public class ForeignKeyGraph {

    private final List<PolyString> labels;
    private final List<List<PolyString>> columns;
    private final List<Link> links;
    private final Map<Integer, PrimaryKey> primaryKeys;
    private final Map<Object, PolyString> identities;

    record PrimaryKey( long tableId, List<Integer> fields ) {
    }


    private record NodeKey( long tableId, List<Object> key ) {
    }


    private record EdgeKey( long constraint, PolyString source, PolyString target ) {
    }


    record Key( int table, List<Integer> fields ) {
    }


    record Link( long constraint, PolyString name, Key source, Key target ) {
    }


    private record Row( PolyString nodeId, PolyValue[] values ) {
    }


    ForeignKeyGraph( List<String> labels, List<List<String>> columns, List<Link> links, Map<Integer, PrimaryKey> primaryKeys, Map<Object, PolyString> identities ) {
        this.labels = labels.stream().map( PolyString::of ).toList();
        this.columns = columns.stream().map( names -> names.stream().map( PolyString::of ).toList() ).toList();
        this.links = List.copyOf( links );
        this.primaryKeys = Map.copyOf( primaryKeys );
        this.identities = identities;
    }


    public static ForeignKeyGraph bind( DataContext context, String namespace, List<String> names, List<List<String>> columns, boolean nodesOnly ) {
        Snapshot snapshot = context.getSnapshot();
        Map<Integer, PrimaryKey> primaryKeys = new HashMap<>();
        Map<Long, Integer> inputs = new HashMap<>();
        long namespaceId = snapshot.getNamespace( namespace ).orElseThrow().id;
        for ( int i = 0; i < names.size(); i++ ) {
            var table = snapshot.rel().getTable( namespaceId, names.get( i ) ).orElseThrow();
            inputs.put( table.id, i );
            if ( table.primaryKey != null ) {
                List<Long> fields = snapshot.rel().getPrimaryKey( table.primaryKey ).orElseThrow().fieldIds;
                primaryKeys.put( i, new PrimaryKey( table.id, ordinals( snapshot, columns.get( i ), fields ) ) );
            }
        }
        List<Link> links = new ArrayList<>();
        for ( LogicalForeignKey fk : nodesOnly ? List.<LogicalForeignKey>of() : snapshot.rel().getForeignKeys() ) {
            Integer source = inputs.get( fk.entityId );
            Integer target = inputs.get( fk.referencedKeyEntityId );
            if ( source != null && target != null ) {
                Key from = new Key( source, ordinals( snapshot, columns.get( source ), fk.fieldIds ) );
                Key to = new Key( target, ordinals( snapshot, columns.get( target ), fk.referencedKeyFieldIds ) );
                links.add( new Link( fk.id, PolyString.of( fk.name ), from, to ) );
            }
        }
        return new ForeignKeyGraph( names, columns, links, primaryKeys, statementIdentities( context ) );
    }


    /** Independent MATCH inputs in one statement must agree on graph IDs for repeated bindings. */
    @SuppressWarnings("unchecked")
    private static Map<Object, PolyString> statementIdentities( DataContext context ) {
        DataContext owner = context.getStatement().getDataContext();
        synchronized ( owner ) {
            String name = "_foreignKeyGraphIdentities";
            Object existing = owner.get( name );
            if ( existing != null ) {
                return (Map<Object, PolyString>) existing;
            }
            Map<Object, PolyString> ids = new ConcurrentHashMap<>();
            owner.addAll( Map.of( name, ids ) );
            return ids;
        }
    }


    private PolyString identity( Object key ) {
        return identities.computeIfAbsent( key, ignored -> PolyString.of( UUID.randomUUID().toString() ) );
    }


    private static List<Integer> ordinals( Snapshot snapshot, List<String> columns, List<Long> ids ) {
        List<Integer> fields = ids.stream().map( id -> columns.indexOf( snapshot.rel().getColumn( id ).orElseThrow().name ) ).toList();
        if ( fields.contains( -1 ) ) {
            throw new IllegalArgumentException( "The routed input is missing a foreign-key column" );
        }
        return fields;
    }


    /** Generated code supplies exactly one reconstructed stream per table, regardless of the number of its placements. */
    public Enumerable<PolyValue[]> build( List<Enumerable<?>> tables ) {
        List<List<Row>> rows = new ArrayList<>();
        Map<PolyString, PolyNode> nodes = new HashMap<>();
        for ( int i = 0; i < tables.size(); i++ ) {
            List<Row> table = new ArrayList<>();
            rows.add( table );
            PrimaryKey pk = primaryKeys.get( i );
            try ( Enumerator<?> input = tables.get( i ).enumerator() ) {
                while ( input.moveNext() ) {
                    Object item = input.current();
                    PolyValue[] values = item instanceof PolyValue[] array ? array.clone() : new PolyValue[]{ (PolyValue) item };
                    List<Object> key = pk == null ? null : keyValues( values, pk.fields );
                    PolyString nodeId = key == null ? null : identity( new NodeKey( pk.tableId, key ) );
                    PolyNode node = CrossModelFunctions.tableRowToNode( values, labels.get( i ), columns.get( i ), nodeId );
                    nodes.put( node.id, node );
                    if ( !links.isEmpty() ) {
                        table.add( new Row( node.id, values ) );
                    }
                }
            }
        }

        Map<Key, Map<List<Object>, List<PolyString>>> indexes = new HashMap<>();
        Map<PolyString, PolyEdge> edges = new HashMap<>();
        for ( Link link : links ) {
            Map<List<Object>, List<PolyString>> targets = indexes.computeIfAbsent( link.target, key -> index( rows.get( key.table ), key.fields ) );
            for ( Row row : rows.get( link.source.table ) ) {
                for ( PolyString target : targets.getOrDefault( keyValues( row.values, link.source.fields ), List.of() ) ) {
                    PolyString id = identity( new EdgeKey( link.constraint, row.nodeId, target ) );
                    PolyEdge edge = new PolyEdge( id, new PolyDictionary(), List.of( link.name ), row.nodeId, target, EdgeDirection.LEFT_TO_RIGHT, null );
                    edges.put( edge.id, edge );
                }
            }
        }
        return Linq4j.singletonEnumerable( new PolyValue[]{ new PolyGraph( PolyMap.of( nodes ), PolyMap.of( edges ) ) } );
    }


    private static Map<List<Object>, List<PolyString>> index( List<Row> table, List<Integer> fields ) {
        Map<List<Object>, List<PolyString>> index = new HashMap<>();
        for ( Row row : table ) {
            List<Object> key = keyValues( row.values, fields );
            if ( key != null ) {
                index.computeIfAbsent( key, ignored -> new ArrayList<>() ).add( row.nodeId );
            }
        }
        return index;
    }


    /** Keys are compared at the coordinator. Text uses exact code units across layouts, independently of adapter padding and collation. */
    private static List<Object> keyValues( PolyValue[] values, List<Integer> fields ) {
        List<Object> key = new ArrayList<>( fields.size() );
        for ( int field : fields ) {
            PolyValue value = values[field];
            if ( value == null || value.isNull() ) {
                return null;
            }
            if ( value.isDouble() || value.isFloat() ) {
                // Double.compare also distinguishes signed zeros and handles NaN and infinities.
                key.add( value.asNumber().doubleValue() );
            } else if ( value.isNumber() ) {
                // SQL numeric equality ignores the scale of a decimal value.
                key.add( value.asNumber().bigDecimalValue().stripTrailingZeros() );
            } else if ( value.isBinary() ) {
                key.add( new ByteString( value.asBinary().value ) );
            } else {
                key.add( value.toJava() );
            }
        }
        return key;
    }

}

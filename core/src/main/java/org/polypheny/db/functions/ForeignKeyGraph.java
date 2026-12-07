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
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalForeignKey;
import org.polypheny.db.catalog.logistic.Collation;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.category.PolyBlob;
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
    private final List<Long> tables;
    private final StatementIdentities identities;

    private record NodeKey( long tableId, List<String> columns, List<Object> values, int occurrence ) {
    }


    private record EdgeKey( long constraint, PolyString source, PolyString target ) {
    }


    record Component( int ordinal, Collation collation ) {
    }


    record Key( int table, List<Component> fields ) {
    }


    record Link( long constraint, PolyString name, Key source, Key target ) {
    }


    private record Row( PolyString nodeId, PolyValue[] values ) {
    }


    public static final class StatementIdentities {
        private final Map<Object, PolyString> ids = new ConcurrentHashMap<>();


        private PolyString id( Object key ) {
            return ids.computeIfAbsent( key, ignored -> PolyString.of( UUID.randomUUID().toString() ) );
        }
    }


    ForeignKeyGraph( List<String> labels, List<List<String>> columns, List<Link> links, List<Long> tables, StatementIdentities identities ) {
        this.labels = labels.stream().map( PolyString::of ).toList();
        this.columns = columns.stream().map( names -> names.stream().map( PolyString::of ).toList() ).toList();
        this.links = List.copyOf( links );
        this.tables = List.copyOf( tables );
        this.identities = identities;
    }


    public static ForeignKeyGraph bind( DataContext context, String namespace, List<String> names, List<List<String>> columns, boolean nodesOnly, StatementIdentities identities ) {
        Snapshot snapshot = context.getSnapshot();
        List<Long> tables = new ArrayList<>();
        Map<Long, Integer> inputs = new HashMap<>();
        long namespaceId = snapshot.getNamespace( namespace ).orElseThrow().id;
        for ( int i = 0; i < names.size(); i++ ) {
            var table = snapshot.rel().getTable( namespaceId, names.get( i ) ).orElseThrow();
            inputs.put( table.id, i );
            tables.add( table.id );
        }
        List<Link> links = new ArrayList<>();
        for ( LogicalForeignKey fk : nodesOnly ? List.<LogicalForeignKey>of() : snapshot.rel().getForeignKeys() ) {
            Integer source = inputs.get( fk.entityId );
            Integer target = inputs.get( fk.referencedKeyEntityId );
            if ( source != null && target != null ) {
                List<Component> from = new ArrayList<>();
                List<Component> to = new ArrayList<>();
                for ( int i = 0; i < fk.fieldIds.size(); i++ ) {
                    LogicalColumn child = snapshot.rel().getColumn( fk.fieldIds.get( i ) ).orElseThrow();
                    LogicalColumn parent = snapshot.rel().getColumn( fk.referencedKeyFieldIds.get( i ) ).orElseThrow();
                    Collation collation = PolyType.TEXT_TYPES.contains( child.type ) && child.collectionsType == null && parent.collectionsType == null
                            ? Collation.forComparison( child.collation, parent.collation ) : null;
                    from.add( component( columns.get( source ), child, collation ) );
                    to.add( component( columns.get( target ), parent, collation ) );
                }
                links.add( new Link( fk.id, PolyString.of( fk.name ), new Key( source, from ), new Key( target, to ) ) );
            }
        }
        return new ForeignKeyGraph( names, columns, links, tables, identities );
    }


    private static Component component( List<String> columns, LogicalColumn column, Collation collation ) {
        int ordinal = columns.indexOf( column.name );
        if ( ordinal < 0 ) {
            throw new IllegalArgumentException( "The routed input is missing a foreign-key column" );
        }
        return new Component( ordinal, collation );
    }


    /** Generated code supplies exactly one reconstructed stream per table, regardless of the number of its placements. */
    public Enumerable<PolyValue[]> build( List<Enumerable<?>> inputs ) {
        List<List<Row>> rows = new ArrayList<>();
        Map<PolyString, PolyNode> nodes = new HashMap<>();
        for ( int i = 0; i < inputs.size(); i++ ) {
            List<Row> table = new ArrayList<>();
            rows.add( table );
            List<PolyString> fields = columns.get( i );
            List<Integer> order = IntStream.range( 0, fields.size() ).boxed().sorted( Comparator.comparing( n -> fields.get( n ).value ) ).toList();
            List<String> names = order.stream().map( n -> fields.get( n ).value ).toList();
            Map<List<Object>, Integer> counts = new HashMap<>();
            try ( Enumerator<?> input = inputs.get( i ).enumerator() ) {
                while ( input.moveNext() ) {
                    PolyValue[] values = rowValues( input.current() );
                    // Even a declared key may contain duplicates. A rank among indistinguishable
                    // tuples survives row and column reordering, and preserves the input bag.
                    List<Object> tuple = order.stream().map( n -> occurrenceValue( values[n] ) ).toList();
                    int occurrence = counts.merge( tuple, 1, Integer::sum );
                    Row row = new Row( identities.id( new NodeKey( tables.get( i ), names, tuple, occurrence ) ), values );
                    PolyNode node = CrossModelFunctions.tableRowToNode( row.values, labels.get( i ), columns.get( i ), row.nodeId );
                    nodes.put( node.id, node );
                    if ( !links.isEmpty() ) {
                        table.add( row );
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
                    PolyString id = identities.id( new EdgeKey( link.constraint, row.nodeId, target ) );
                    PolyEdge edge = new PolyEdge( id, new PolyDictionary(), List.of( link.name ), row.nodeId, target, EdgeDirection.LEFT_TO_RIGHT, null );
                    edges.put( edge.id, edge );
                }
            }
        }
        return Linq4j.singletonEnumerable( new PolyValue[]{ new PolyGraph( PolyMap.of( nodes ), PolyMap.of( edges ) ) } );
    }


    private static Object occurrenceValue( PolyValue value ) {
        if ( value == null || value.isNull() ) {
            return null;
        }
        if ( value.isBinary() ) {
            return new ByteString( value.asBinary().value );
        }
        if ( value.isBlob() ) {
            return new ByteString( value.asBlob().asByteArray() );
        }
        if ( value.isList() ) {
            return value.asList().stream().map( ForeignKeyGraph::occurrenceValue ).toList();
        }
        if ( value.isMap() || value.isDocument() ) {
            Map<Object, Object> fields = new HashMap<>();
            value.asMap().forEach( ( key, field ) -> fields.put( occurrenceValue( key ), occurrenceValue( field ) ) );
            return fields;
        }
        if ( value.isInterval() ) {
            return List.of( value.asInterval().months, value.asInterval().millis );
        }
        if ( value.isGeometry() ) {
            return value.asGeometry().toWKT();
        }
        return value.toJava();
    }


    private static PolyValue[] rowValues( Object item ) {
        PolyValue[] values = item instanceof PolyValue[] array ? array.clone() : new PolyValue[]{ (PolyValue) item };
        for ( int i = 0; i < values.length; i++ ) {
            if ( values[i] != null && values[i].isBlob() && !values[i].isNull() ) {
                // A stream-backed property must remain readable after computing the row identity.
                values[i] = PolyBlob.of( values[i].asBlob().asByteArray() );
            }
        }
        return values;
    }


    private static Map<List<Object>, List<PolyString>> index( List<Row> table, List<Component> fields ) {
        Map<List<Object>, List<PolyString>> index = new HashMap<>();
        for ( Row row : table ) {
            List<Object> key = keyValues( row.values, fields );
            if ( key != null ) {
                index.computeIfAbsent( key, ignored -> new ArrayList<>() ).add( row.nodeId );
            }
        }
        return index;
    }


    /** Only comparison keys are canonicalized. The original values identify the row and remain available as node properties. */
    private static List<Object> keyValues( PolyValue[] values, List<Component> fields ) {
        List<Object> key = new ArrayList<>( fields.size() );
        for ( Component field : fields ) {
            PolyValue value = values[field.ordinal];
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
            } else if ( value.isString() && field.collation != null ) {
                key.add( field.collation.comparisonKey( value.asString().value ) );
            } else {
                key.add( value.toJava() );
            }
        }
        return key;
    }

}

/*
 * Copyright 2019-2020 The Polypheny Project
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
 *
 * This file incorporates code covered by the following terms:
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.polypheny.db.util.graph;


import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.Map;
import java.util.Set;


/**
 * Iterates over the edges of a graph in topological order.
 *
 * @param <V> Vertex type
 * @param <E> Edge type
 */
public class TopologicalOrderIterator<V, E extends DefaultEdge> implements Iterator<V> {

    final Map<V, int[]> countMap = new HashMap<>();
    private final LinkedList<V> empties = new LinkedList<>();
    private final DefaultDirectedGraph<V, E> graph;


    public TopologicalOrderIterator( DirectedGraph<V, E> graph ) {
        this.graph = (DefaultDirectedGraph<V, E>) graph;
        populate();
    }


    public static <V, E extends DefaultEdge> Iterable<V> of( final DirectedGraph<V, E> graph ) {
        return () -> new TopologicalOrderIterator<>( graph );
    }


    private void populate() {
        for ( V v : graph.vertexMap.keySet() ) {
            countMap.put( v, new int[]{ 0 } );
        }
        for ( DefaultDirectedGraph.VertexInfo<V, E> info : graph.vertexMap.values() ) {
            for ( E edge : info.outEdges ) {
                //noinspection SuspiciousMethodCalls
                final int[] ints = countMap.get( edge.target );
                ++ints[0];
            }
        }
        Iterator<Map.Entry<V, int[]>> counts = countMap.entrySet().iterator();
        while ( counts.hasNext() ) {
            Map.Entry<V, int[]> entry = counts.next();
            if ( entry.getValue()[0] == 0 ) {
                empties.add( entry.getKey() );
                counts.remove();
            }
        }
    }


    @Override
    public boolean hasNext() {
        return !empties.isEmpty();
    }


    @Override
    public V next() {
        V v = empties.removeFirst();
        for ( E o : graph.vertexMap.get( v ).outEdges ) {
            //noinspection unchecked
            final V target = (V) o.target;
            if ( --countMap.get( target )[0] == 0 ) {
                countMap.remove( target );
                empties.add( target );
            }
        }
        return v;
    }


    @Override
    public void remove() {
        throw new UnsupportedOperationException();
    }


    Set<V> findCycles() {
        while ( hasNext() ) {
            next();
        }
        return countMap.keySet();
    }

}

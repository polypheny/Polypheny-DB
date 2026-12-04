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


import com.google.common.collect.ImmutableList;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.polypheny.db.util.Pair;
import org.polypheny.db.util.Static;


/**
 * Miscellaneous graph utilities.
 */
public class Graphs {

    private Graphs() {
    }


    public static <V, E extends DefaultEdge> List<V> predecessorListOf( DirectedGraph<V, E> graph, V vertex ) {
        final List<E> edges = graph.getInwardEdges( vertex );
        return new AbstractList<V>() {
            @Override
            public V get( int index ) {
                //noinspection unchecked
                return (V) edges.get( index ).source;
            }


            @Override
            public int size() {
                return edges.size();
            }
        };
    }


    /**
     * Returns a map of the shortest paths between any pair of nodes.
     */
    public static <V, E extends DefaultEdge> FrozenGraph<V, E> makeImmutable( DirectedGraph<V, E> graph ) {
        DefaultDirectedGraph<V, E> graph1 = (DefaultDirectedGraph<V, E>) graph;
        Map<Pair<V, V>, List<V>> shortestPaths = new HashMap<>();
        Map<V, List<V>> frontier = new HashMap<>();
        for ( DefaultDirectedGraph.VertexInfo<V, E> arc : graph1.vertexMap.values() ) {
            for ( E edge : arc.outEdges ) {
                final V source = graph1.source( edge );
                final V target = graph1.target( edge );
                if ( shortestPaths.put(
                        Pair.of( source, target ),
                        ImmutableList.of( source, target ) ) == null ) {
                    frontier.computeIfAbsent( source, k -> new ArrayList<>() ).add( target );
                }
            }
        }
        // Extend paths by one edge per round. The first discovery is shortest;
        // processing edges in insertion order preserves the choice between equal routes.
        while ( !frontier.isEmpty() ) {
            Map<V, List<V>> next = new HashMap<>();
            for ( E edge : graph.edgeSet() ) {
                V target = graph1.target( edge );
                List<V> ends = frontier.get( target );
                if ( ends == null ) {
                    continue;
                }
                V source = graph1.source( edge );
                for ( V end : ends ) {
                    Pair<V, V> key = Pair.of( source, end );
                    if ( !shortestPaths.containsKey( key ) ) {
                        List<V> suffix = shortestPaths.get( Pair.of( target, end ) );
                        shortestPaths.put( key, Static.cons( source, suffix ) );
                        next.computeIfAbsent( source, k -> new ArrayList<>() ).add( end );
                    }
                }
            }
            frontier = next;
        }
        return new FrozenGraph<>( graph1, shortestPaths );
    }


    /**
     * Immutable grap.
     *
     * @param <V> Vertex type
     * @param <E> Edge type
     */
    public static class FrozenGraph<V, E extends DefaultEdge> {

        private final DefaultDirectedGraph<V, E> graph;
        private final Map<Pair<V, V>, List<V>> shortestPaths;


        /**
         * Creates a frozen graph as a copy of another graph.
         */
        FrozenGraph( DefaultDirectedGraph<V, E> graph, Map<Pair<V, V>, List<V>> shortestPaths ) {
            this.graph = graph;
            this.shortestPaths = shortestPaths;
        }


        /**
         * Returns an iterator of all paths between two nodes, shortest first.
         *
         * The current implementation is not optimal.
         */
        public List<List<V>> getPaths( V from, V to ) {
            List<List<V>> list = new ArrayList<>();
            findPaths( from, to, list );
            return list;
        }


        /**
         * Returns the shortest path between two points, null if there is no path.
         *
         * @param from From
         * @param to To
         * @return A list of arcs, null if there is no path.
         */
        public List<V> getShortestPath( V from, V to ) {
            if ( from.equals( to ) ) {
                return ImmutableList.of();
            }
            return shortestPaths.get( Pair.of( from, to ) );
        }


        private void findPaths( V from, V to, List<List<V>> list ) {
            final List<V> shortestPath = shortestPaths.get( Pair.of( from, to ) );
            if ( shortestPath == null ) {
                return;
            }
//      final E edge = graph.getEdge(from, to);
//      if (edge != null) {
//        list.add(ImmutableList.of(from, to));
//      }
            final List<V> prefix = new ArrayList<>();
            prefix.add( from );
            findPathsExcluding( from, to, list, new HashSet<>(), prefix );
        }


        /**
         * Finds all paths from "from" to "to" of length 2 or greater, such that the intermediate nodes are not contained in "excludedNodes".
         */
        private void findPathsExcluding( V from, V to, List<List<V>> list, Set<V> excludedNodes, List<V> prefix ) {
            excludedNodes.add( from );
            for ( E edge : graph.edges ) {
                if ( edge.source.equals( from ) ) {
                    final V target = graph.target( edge );
                    if ( target.equals( to ) ) {
                        // We found a path.
                        prefix.add( target );
                        list.add( ImmutableList.copyOf( prefix ) );
                        prefix.remove( prefix.size() - 1 );
                    } else if ( excludedNodes.contains( target ) ) {
                        // ignore it
                    } else {
                        prefix.add( target );
                        findPathsExcluding( target, to, list, excludedNodes, prefix );
                        prefix.remove( prefix.size() - 1 );
                    }
                }
            }
            excludedNodes.remove( from );
        }

    }

}

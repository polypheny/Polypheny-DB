/*
 * Copyright 2019-2024 The Polypheny Project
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

package org.polypheny.db.plan.volcano;


import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multimap;
import com.google.common.collect.Ordering;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgNodes;
import org.polypheny.db.algebra.metadata.AlgMetadataQuery;
import org.polypheny.db.plan.AlgOptCost;
import org.polypheny.db.plan.AlgOptRule;
import org.polypheny.db.plan.AlgOptRuleOperand;
import org.polypheny.db.util.Util;
import org.polypheny.db.util.trace.PolyphenyDbTrace;
import org.slf4j.Logger;


/**
 * Priority queue of relexps whose rules have not been called, and rule-matches which have not yet been acted upon.
 */
class RuleQueue {

    private static final Logger LOGGER = PolyphenyDbTrace.getPlannerTracer();

    private static final Set<String> ALL_RULES = ImmutableSet.of( "<ALL RULES>" );

    /**
     * Largest value which is less than one.
     */
    private static final double ONE_MINUS_EPSILON = computeOneMinusEpsilon();


    /**
     * The importance of each subset.
     */
    final Map<AlgSubset, Double> subsetImportances = new HashMap<>();

    /**
     * The set of RelSubsets whose importance is currently in an artificially raised state. Typically this only includes RelSubsets which have only logical RelNodes.
     */
    final Set<AlgSubset> boostedSubsets = new HashSet<>();

    /**
     * Map of {@link VolcanoPlannerPhase} to a list of rule-matches. Initially, there is an empty {@link PhaseMatchList} for each planner phase. As the planner invokes {@link #addMatch(VolcanoRuleMatch)} the rule-match is
     * added to the appropriate PhaseMatchList(s). As the planner completes phases, the matching entry is removed from this list to avoid unused work.
     */
    final Map<VolcanoPlannerPhase, PhaseMatchList> matchListMap = new EnumMap<>( VolcanoPlannerPhase.class );

    private final VolcanoPlanner planner;

    /**
     * Compares algebra expressions according to their cached 'importance'.
     */
    private final Ordering<AlgSubset> algImportanceOrdering = Ordering.from( new AlgImportanceComparator() );

    /**
     * Maps a {@link VolcanoPlannerPhase} to a set of rule names.  Named rules may be invoked in their corresponding phase.
     */
    private final Map<VolcanoPlannerPhase, Set<String>> phaseRuleMapping;


    RuleQueue( VolcanoPlanner planner ) {
        this.planner = planner;

        phaseRuleMapping = new EnumMap<>( VolcanoPlannerPhase.class );

        // init empty sets for all phases
        for ( VolcanoPlannerPhase phase : VolcanoPlannerPhase.values() ) {
            phaseRuleMapping.put( phase, new HashSet<>() );
        }

        // configure phases
        planner.getPhaseRuleMappingInitializer().initialize( phaseRuleMapping );

        for ( VolcanoPlannerPhase phase : VolcanoPlannerPhase.values() ) {
            // empty phases get converted to "all rules"
            if ( phaseRuleMapping.get( phase ).isEmpty() ) {
                phaseRuleMapping.put( phase, ALL_RULES );
            }

            // create a match list data structure for each phase
            PhaseMatchList matchList = new PhaseMatchList( phase );

            matchListMap.put( phase, matchList );
        }
    }


    public boolean addPhaseRuleMapping( VolcanoPlannerPhase phase, AlgOptRule rule ) {
        phaseRuleMapping.get( phase ).add( rule.getClass().getSimpleName() );
        return true;

    }


    /**
     * Clear internal data structure for this rule queue.
     */
    public void clear() {
        this.subsetImportances.clear();
        this.boostedSubsets.clear();
        for ( PhaseMatchList matchList : matchListMap.values() ) {
            matchList.clear();
        }
    }


    /**
     * Removes the {@link PhaseMatchList rule-match list} for the given planner phase.
     */
    public void phaseCompleted( VolcanoPlannerPhase phase ) {
        matchListMap.get( phase ).clear();
    }


    /**
     * Computes the importance of a set (which is that of its most important subset).
     */
    public double getImportance( AlgSet set ) {
        double importance = 0;
        for ( AlgSubset subset : set.subsets ) {
            importance = Math.max( importance, getImportance( subset ) );
        }
        return importance;
    }


    /**
     * Recomputes the importance of the given AlgSubset.
     *
     * @param subset AlgSubset whose importance is to be recomputed
     * @param force if true, forces an importance update even if the subset has not been registered
     */
    public void recompute( AlgSubset subset, boolean force ) {
        Double previousImportance = subsetImportances.get( subset );
        if ( previousImportance == null ) {
            if ( !force ) {
                // Subset has not been registered yet. Don't worry about it.
                return;
            }
            previousImportance = Double.NEGATIVE_INFINITY;
        }

        double importance = computeImportance( subset );
        if ( previousImportance == importance ) {
            return;
        }

        updateImportance( subset, importance );
    }


    /**
     * Equivalent to {@link #recompute(AlgSubset, boolean) recompute(subset, false)}.
     */
    public void recompute( AlgSubset subset ) {
        recompute( subset, false );
    }


    /**
     * Artificially boosts the importance of the given {@link AlgSubset}s by a given factor.
     *
     * Iterates over the currently boosted RelSubsets and removes their importance boost, forcing a recalculation of the RelSubsets' importances (see {@link #recompute(AlgSubset)}).
     *
     * Once RelSubsets have been restored to their normal importance, the given RelSubsets have their importances boosted. A RelSubset's boosted importance is always less than 1.0 (and never equal to 1.0).
     *
     * @param subsets RelSubsets to boost importance (priority)
     * @param factor the amount to boost their importances (e.g., 1.25 increases importance by 25%)
     */
    public void boostImportance( Collection<AlgSubset> subsets, double factor ) {
        LOGGER.trace( "boostImportance({}, {})", factor, subsets );
        final List<AlgSubset> boostRemovals = new ArrayList<>();
        final Iterator<AlgSubset> iter = boostedSubsets.iterator();
        while ( iter.hasNext() ) {
            AlgSubset subset = iter.next();

            if ( !subsets.contains( subset ) ) {
                iter.remove();
                boostRemovals.add( subset );
            }
        }

        boostRemovals.sort( new Comparator<>() {
            @Override
            public int compare( AlgSubset o1, AlgSubset o2 ) {
                int o1children = countChildren( o1 );
                int o2children = countChildren( o2 );
                int c = Integer.compare( o1children, o2children );
                if ( c == 0 ) {
                    // for determinism
                    c = Integer.compare( o1.getId(), o2.getId() );
                }
                return c;
            }


            private int countChildren( AlgSubset subset ) {
                int count = 0;
                for ( AlgNode alg : subset.getAlgs() ) {
                    count += alg.getInputs().size();
                }
                return count;
            }
        } );

        for ( AlgSubset subset : boostRemovals ) {
            subset.propagateBoostRemoval( planner );
        }

        for ( AlgSubset subset : subsets ) {
            double importance = subsetImportances.get( subset );
            updateImportance( subset, Math.min( ONE_MINUS_EPSILON, importance * factor ) );
            subset.boosted = true;
            boostedSubsets.add( subset );
        }
    }


    void updateImportance( AlgSubset subset, Double importance ) {
        subsetImportances.put( subset, importance );

        for ( PhaseMatchList matchList : matchListMap.values() ) {
            for ( QueuedMatch entry : matchList.matchMap.get( subset ) ) {
                entry.match.clearCachedImportance();
                matchList.invalidate( entry );
            }
        }
    }


    /**
     * Returns the importance of an equivalence class of relational expressions. Subset importances are held in a lookup table, and importance changes gradually propagate through that table.
     *
     * If a subset in the same set but with a different calling convention is deemed to be important, then this subset has at least half of its importance.
     * (This rule is designed to encourage conversions to take place.)
     */
    double getImportance( AlgSubset alg ) {
        assert alg != null;

        double importance = 0;
        final AlgSet set = planner.getSet( alg );
        assert set != null;
        for ( AlgSubset subset2 : set.subsets ) {
            final Double d = subsetImportances.get( subset2 );
            if ( d == null ) {
                continue;
            }
            double subsetImportance = d;
            if ( subset2 != alg ) {
                subsetImportance /= 2;
            }
            if ( subsetImportance > importance ) {
                importance = subsetImportance;
            }
        }
        return importance;
    }


    /**
     * Adds a rule match. The rule-matches are automatically added to all existing {@link PhaseMatchList per-phase rule-match lists} which allow the rule referenced by the match.
     */
    void addMatch( VolcanoRuleMatch match ) {
        final String matchName = match.toString();
        for ( PhaseMatchList matchList : matchListMap.values() ) {
            if ( !matchList.names.add( matchName ) ) {
                // Identical match has already been added.
                continue;
            }
            //matchList.names.add( matchName );

            String ruleClassName = match.getRule().getClass().getSimpleName();

            Set<String> phaseRuleSet = phaseRuleMapping.get( matchList.phase );
            if ( phaseRuleSet != ALL_RULES ) {
                if ( !phaseRuleSet.contains( ruleClassName ) ) {
                    continue;
                }
            }

            LOGGER.trace( "{} Rule-match queued: {}", matchList.phase.toString(), matchName );
            matchList.add( match, planner.getSubset( match.algs[0] ) );
        }
    }


    /**
     * Computes the <dfn>importance</dfn> of a node. Importance is defined as follows:
     *
     * <ul>
     * <li>the root {@link AlgSubset} has an importance of 1</li>
     * <li>the importance of any other subset is the sum of its importance to its parents</li>
     * <li>The importance of children is pro-rated according to the cost of the children. Consider a node which has a cost of 3, and children with costs of 2 and 5. The total cost is 10. If the node has an importance of .5,
     * then the children will have importance of .1 and .25. The retains .15 importance points, to reflect the fact that work needs to be done on the node's algorithm.</li>
     * </ul>
     *
     * The formula for the importance <i>I</i> of node n is:
     *
     * <blockquote>
     * I<sub>n</sub> = Sum<sub>parents p of n</sub>{I<sub>p</sub> . W <sub>n, p</sub>}
     * </blockquote>
     *
     * where W<sub>n, p</sub>, the weight of n within its parent p, is
     *
     * <blockquote>
     * W<sub>n, p</sub> = Cost<sub>n</sub> / (SelfCost<sub>p</sub> + Cost<sub>n0</sub> + ... + Cost<sub>nk</sub>)
     * </blockquote>
     */
    double computeImportance( AlgSubset subset ) {
        double importance;
        if ( subset == planner.root ) {
            // The root always has importance = 1
            importance = 1.0;
        } else {
            final AlgMetadataQuery mq = subset.getCluster().getMetadataQuery();

            // The importance of a subset is the max of its importance to its parents
            importance = 0.0;
            for ( AlgSubset parent : subset.getParentSubsets( planner ) ) {
                final double childImportance = computeImportanceOfChild( mq, subset, parent );
                importance = Math.max( importance, childImportance );
            }
        }
        LOGGER.trace( "Importance of [{}] is {}", subset, importance );
        return importance;
    }


    private void dump() {
        if ( LOGGER.isTraceEnabled() ) {
            StringWriter sw = new StringWriter();
            PrintWriter pw = new PrintWriter( sw );
            dump( pw );
            pw.flush();
            LOGGER.trace( sw.toString() );
        }
    }


    private void dump( PrintWriter pw ) {
        planner.dump( pw );
        pw.print( "Importances: {" );
        for ( AlgSubset subset : algImportanceOrdering.sortedCopy( subsetImportances.keySet() ) ) {
            pw.print( " " + subset.toString() + "=" + subsetImportances.get( subset ) );
        }
        pw.println( "}" );
    }


    /**
     * Removes the rule match with the highest importance, and returns it.
     *
     * Returns {@code null} if there are no more matches.
     *
     * Note that the VolcanoPlanner may still decide to reject rule matches which have become invalid, say if one of their operands belongs to an obsolete set or has importance=0.
     *
     * @throws java.lang.AssertionError if this method is called with a phase previously marked as completed via
     * {@link #phaseCompleted(VolcanoPlannerPhase)}.
     */
    VolcanoRuleMatch popMatch( VolcanoPlannerPhase phase ) {
        dump();

        PhaseMatchList phaseMatchList = matchListMap.get( phase );
        if ( phaseMatchList == null ) {
            throw new AssertionError( "Used match list for phase " + phase + " after phase complete" );
        }

        VolcanoRuleMatch match;
        for ( ; ; ) {
            planner.checkCancel();
            QueuedMatch next = phaseMatchList.poll( planner );
            if ( next == null ) {
                return null;
            }
            match = next.match;
            if ( LOGGER.isTraceEnabled() ) {
                StringBuilder b = new StringBuilder( "Sorted rule queue:" );
                for ( QueuedMatch entry : phaseMatchList.ranked ) {
                    b.append( "\n" ).append( entry.match ).append( " importance " ).append( entry.importance );
                }
                LOGGER.trace( b.toString() );
            }

            if ( skipMatch( match ) ) {
                LOGGER.debug( "Skip match: {}", match );
            } else {
                break;
            }
        }

        // A rule match's digest is composed of the operand AlgNodes' digests, which may have changed if sets have merged since the rule match was enqueued.
        match.recomputeDigest();

        LOGGER.debug( "Pop match: {}", match );
        return match;
    }


    /**
     * Returns whether to skip a match. This happens if any of the {@link AlgNode}s have importance zero.
     */
    private boolean skipMatch( VolcanoRuleMatch match ) {
        for ( AlgNode alg : match.algs ) {
            Double importance = planner.algImportances.get( alg );
            if ( importance != null && importance == 0d ) {
                return true;
            }
        }

        // If the same subset appears more than once along any path from root operand to a leaf operand, we have matched a cycle. A relational expression that consumes its own output
        // can never be implemented, and furthermore, if we fire rules on it we may generate lots of garbage.
        // For example, if
        //   Project(A, X = X + 0)
        // is in the same subset as A, then we would generate
        //   Project(A, X = X + 0 + 0)
        //   Project(A, X = X + 0 + 0 + 0)
        // also in the same subset. They are valid but useless.
        final Deque<AlgSubset> subsets = new ArrayDeque<>();
        try {
            checkDuplicateSubsets( subsets, match.rule.getOperand(), match.algs );
        } catch ( Util.FoundOne e ) {
            return true;
        }
        return false;
    }


    /**
     * Recursively checks whether there are any duplicate subsets along any path from root of the operand tree to one of the leaves.
     *
     * It is OK for a match to have duplicate subsets if they are not on the same path. For example,
     *
     * <blockquote><pre>
     *   Join
     *  /   \
     * X     X
     * </pre></blockquote>
     *
     * is a valid match.
     *
     * @throws org.polypheny.db.util.Util.FoundOne on match
     */
    private void checkDuplicateSubsets( Deque<AlgSubset> subsets, AlgOptRuleOperand operand, AlgNode[] algs ) {
        final AlgSubset subset = planner.getSubset( algs[operand.ordinalInRule] );
        if ( subsets.contains( subset ) ) {
            throw Util.FoundOne.NULL;
        }
        if ( !operand.getChildOperands().isEmpty() ) {
            subsets.push( subset );
            for ( AlgOptRuleOperand childOperand : operand.getChildOperands() ) {
                checkDuplicateSubsets( subsets, childOperand, algs );
            }
            final AlgSubset x = subsets.pop();
            assert x == subset;
        }
    }


    /**
     * Returns the importance of a child to a parent. This is defined by the importance of the parent, pro-rated by the cost of the child. For example, if the parent has
     * importance = 0.8 and cost 100, then a child with cost 50 will have importance 0.4, and a child with cost 25 will have importance 0.2.
     */
    private double computeImportanceOfChild( AlgMetadataQuery mq, AlgSubset child, AlgSubset parent ) {
        final double parentImportance = getImportance( parent );
        final double childCost = toDouble( planner.getCost( child, mq ) );
        final double parentCost = toDouble( planner.getCost( parent, mq ) );
        double alpha = childCost / parentCost;
        if ( alpha >= 1.0 ) {
            // child is always less important than parent
            alpha = 0.99;
        }
        final double importance = parentImportance * alpha;
        LOGGER.trace( "Importance of [{}] to its parent [{}] is {} (parent importance={}, child cost={}, parent cost={})", child, parent, importance, parentImportance, childCost, parentCost );
        return importance;
    }


    /**
     * Converts a cost to a scalar quantity.
     */
    private double toDouble( AlgOptCost cost ) {
        if ( cost.isInfinite() ) {
            return 1e+30;
        } else {
            return cost.getCpu() + cost.getRows() + cost.getIo();
        }
    }


    private static double computeOneMinusEpsilon() {
        for ( double d = 0d; ; ) {
            double d0 = d;
            d = (d + 1d) / 2d;
            if ( d == 1.0 ) {
                return d0;
            }
        }
    }


    /**
     * Compares {@link AlgNode} objects according to their cached 'importance'.
     */
    private class AlgImportanceComparator implements Comparator<AlgSubset> {

        @Override
        public int compare( AlgSubset alg1, AlgSubset alg2 ) {
            double imp1 = getImportance( alg1 );
            double imp2 = getImportance( alg2 );
            int c = Double.compare( imp2, imp1 );
            if ( c == 0 ) {
                c = Integer.compare( alg1.getId(), alg2.getId() );
            }
            return c;
        }

    }


    /** A match retains its insertion order within the phase even when its importance changes. */
    private static final class QueuedMatch implements Comparable<QueuedMatch> {

        final VolcanoRuleMatch match;
        final AlgSubset subset;
        final long sequence;
        double importance;
        boolean ranked;


        QueuedMatch( VolcanoRuleMatch match, AlgSubset subset, long sequence ) {
            this.match = match;
            this.subset = subset;
            this.sequence = sequence;
        }


        @Override
        public int compareTo( QueuedMatch other ) {
            int c = Double.compare( other.importance, importance );
            if ( c == 0 ) {
                c = other.match.rule.getClass().getName().compareTo( match.rule.getClass().getName() );
            }
            if ( c == 0 ) {
                c = AlgNodes.compareAlgs( other.match.algs, match.algs );
            }
            return c != 0 ? c : Long.compare( sequence, other.sequence );
        }

    }


    /**
     * PhaseMatchList represents a set of {@link VolcanoRuleMatch rule-matches} for a particular {@link VolcanoPlannerPhase phase of the planner's execution}.
     */
    static class PhaseMatchList {

        /**
         * The VolcanoPlannerPhase that this PhaseMatchList is used in.
         */
        final VolcanoPlannerPhase phase;

        private final TreeSet<QueuedMatch> ranked = new TreeSet<>();
        private final List<QueuedMatch> unranked = new ArrayList<>();
        private final Multimap<AlgSubset, QueuedMatch> matchMap = HashMultimap.create();
        private final Set<String> names = new HashSet<>();
        private long sequence;


        PhaseMatchList( VolcanoPlannerPhase phase ) {
            this.phase = phase;
        }


        private void add( VolcanoRuleMatch match, AlgSubset subset ) {
            QueuedMatch entry = new QueuedMatch( match, subset, sequence++ );
            unranked.add( entry );
            matchMap.put( subset, entry );
        }


        private void invalidate( QueuedMatch entry ) {
            if ( entry.ranked ) {
                ranked.remove( entry );
                entry.ranked = false;
                unranked.add( entry );
            }
        }


        private QueuedMatch poll( VolcanoPlanner planner ) {
            // New matches may be registered before their subset costs settle. Rank them on demand.
            while ( !unranked.isEmpty() ) {
                if ( (unranked.size() & 255) == 0 ) {
                    planner.checkCancel();
                }
                QueuedMatch entry = unranked.remove( unranked.size() - 1 );
                entry.importance = entry.match.getImportance();
                ranked.add( entry );
                entry.ranked = true;
            }
            QueuedMatch next = ranked.pollFirst();
            if ( next != null ) {
                matchMap.remove( next.subset, next );
            }
            return next;
        }


        void clear() {
            ranked.clear();
            unranked.clear();
            sequence = 0;
            names.clear();
            matchMap.clear();
        }

    }

}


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

package org.polypheny.db.plan.volcano;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgNodes;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgOptRule;
import org.polypheny.db.plan.AlgOptRuleCall;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.snapshot.MockSnapshot;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class RuleQueueTest {

    private final VolcanoPlanner planner = new VolcanoPlanner();
    private final RuleQueue queue = planner.ruleQueue;
    private static final VolcanoPlannerPhase PHASE = VolcanoPlannerPhase.OPTIMIZE;
    private AlgNode one;
    private AlgNode empty;


    @BeforeAll
    static void initializeTestHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @BeforeEach
    void registerInputs() {
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        AlgCluster cluster = AlgCluster.create( planner, new RexBuilder( AlgDataTypeFactory.DEFAULT ), planner.emptyTraitSet(), new MockSnapshot() );
        one = LogicalRelValues.createOneRow( cluster );
        empty = LogicalRelValues.createEmpty( cluster, one.getTupleType() );
        planner.ensureRegistered( one, null );
        planner.ensureRegistered( empty, null );
    }


    @Test
    void compactDigestsKeepRenderedEqualityAcrossOperandBoundariesAndHashCollisions() {
        var a = new VolcanoRuleMatch.MatchDigest( "Rule", described( "x, y" ), described( "z" ) );
        var b = new VolcanoRuleMatch.MatchDigest( "Rule", described( "x" ), described( "y, z" ) );
        assertEquals( "rule [Rule] alg [x, y, z]", a.toString() );
        assertEquals( a, b );
        assertEquals( a.hashCode(), b.hashCode() );
        assertEquals( a, new VolcanoRuleMatch.MatchDigest( "Rule", described( "x, y, z" ) ) );
        var collisionA = new VolcanoRuleMatch.MatchDigest( "Rule", described( "Aa" ) );
        var collisionB = new VolcanoRuleMatch.MatchDigest( "Rule", described( "BB" ) );
        assertEquals( collisionA.hashCode(), collisionB.hashCode() );
        assertNotEquals( collisionA, collisionB );
        assertNotEquals( a, new VolcanoRuleMatch.MatchDigest( "OtherRule", described( "x, y, z" ) ) );
    }


    @Test
    void refreshedMatchNamesKeepThePreviousOperandSnapshot() {
        DescribedValues mutable = described( "before merge" );
        planner.ensureRegistered( mutable, null );
        var match = add( "Report", mutable );
        var before = match.digest();
        mutable.text = "after merge";
        assertEquals( "rule [Report] alg [before merge]", before.toString() );
        match.recomputeDigest();
        assertNotEquals( before, match.digest() );
        assertEquals( "rule [Report] alg [after merge]", match.toString() );
        assertEquals( "rule [Report] alg [before merge]", before.toString() );
    }


    private DescribedValues described( String text ) {
        return new DescribedValues( one, text );
    }


    private static class DescribedValues extends LogicalRelValues {

        String text;


        DescribedValues( AlgNode model, String text ) {
            super( model.getCluster(), model.getTraitSet(), model.getTupleType(), ImmutableList.of() );
            this.text = text;
        }


        @Override
        public String toString() {
            return text;
        }
    }


    @Test
    void stableTiesReuseUnchangedPriorities() {
        List<CountingMatch> matches = new ArrayList<>();
        for ( int i = 0; i < 128; i++ ) {
            matches.add( add( "Competing" + i, one ) );
        }
        for ( CountingMatch expected : matches ) {
            assertSame( expected, queue.popMatch( PHASE ) );
        }
        assertNull( queue.popMatch( PHASE ) );
        int lookups = matches.stream().mapToInt( match -> match.lookups ).sum();
        assertTrue( lookups <= 2 * matches.size(), "priority lookups: " + lookups );
    }


    @Test
    void reordersDirtyMatchesAndPreservesTiesAcrossInsertions() {
        queue.updateImportance( planner.getSubset( one ), 0.8 );
        queue.updateImportance( planner.getSubset( empty ), 0.2 );
        CountingMatch first = add( "First", one );
        CountingMatch second = add( "Second", one );
        CountingMatch third = add( "Third", empty );
        CountingMatch fourth = add( "Fourth", empty );
        assertSame( first, queue.popMatch( PHASE ) );

        queue.updateImportance( planner.getSubset( empty ), 0.4 );
        queue.updateImportance( planner.getSubset( empty ), 0.9 );
        CountingMatch fifth = add( "Fifth", empty );
        assertSame( third, queue.popMatch( PHASE ) );
        assertEquals( 1, second.lookups, "unchanged priority" );
        assertEquals( 2, fourth.lookups, "one new lookup after two invalidations" );

        queue.updateImportance( planner.getSubset( empty ), 0.1 );
        assertSame( second, queue.popMatch( PHASE ) );
        assertSame( fourth, queue.popMatch( PHASE ) );
        assertSame( fifth, queue.popMatch( PHASE ) );
        assertNull( queue.popMatch( PHASE ) );
    }


    @Test
    void invalidatingTheLastRankedMatchKeepsItsPriorityLazy() {
        queue.updateImportance( planner.getSubset( one ), 0.8 );
        queue.updateImportance( planner.getSubset( empty ), 0.2 );
        CountingMatch first = add( "First", one );
        CountingMatch last = add( "Last", empty );
        assertSame( first, queue.popMatch( PHASE ) );
        assertEquals( 1, last.lookups );

        queue.updateImportance( planner.getSubset( empty ), 0.3 );
        assertSame( last, queue.popMatch( PHASE ) );
        assertEquals( 1, last.lookups );
        assertNull( queue.popMatch( PHASE ) );
    }


    @Test
    void documentFieldDiscoveryChangesTheOrderOfQueuedMatches() {
        DocumentType type = new DocumentType();
        AlgNode document = LogicalRelValues.createEmpty( one.getCluster(), type );
        AlgSubset docSubset = planner.ensureRegistered( document, null );
        queue.updateImportance( planner.getSubset( one ), 0.9 );
        queue.updateImportance( planner.getSubset( empty ), 0.4 );
        queue.updateImportance( docSubset, 0.4 );
        CountingMatch first = add( "First", one );
        CountingMatch fixedWidth = add( "Fixed", empty );
        CountingMatch growing = add( "Growing", document );
        CountingMatch another = add( "Another", document );
        assertSame( first, queue.popMatch( PHASE ) );

        // At equal importance the narrower operand wins. The document goes from zero
        // fields to two without any planner importance notification.
        type.getField( "a", true, false );
        type.getField( "b", true, false );
        assertSame( fixedWidth, queue.popMatch( PHASE ) );
        queue.updateImportance( docSubset, 0.8 );
        assertSame( growing, queue.popMatch( PHASE ) );
        assertSame( another, queue.popMatch( PHASE ) );
        assertNull( queue.popMatch( PHASE ) );
    }


    @Test
    void skippingAndCompletingAPhaseRemoveAllPendingEntries() {
        queue.updateImportance( planner.getSubset( one ), 0.9 );
        CountingMatch skipped = add( "Skipped", one );
        CountingMatch live = add( "Live", empty );
        planner.setImportance( one, 0 );
        assertSame( live, queue.popMatch( PHASE ) );
        queue.addMatch( skipped );
        assertNull( queue.popMatch( PHASE ) );
        add( "Pending", empty );
        queue.phaseCompleted( PHASE );
        assertNull( queue.popMatch( PHASE ) );
        queue.addMatch( live );
        assertSame( live, queue.popMatch( PHASE ) );
        assertNull( queue.popMatch( PHASE ) );
    }


    @Test
    void matchesTheStableLinearScanAcrossTwoPhases() {
        VolcanoPlannerPhase early = VolcanoPlannerPhase.PRE_PROCESS;
        queue.addPhaseRuleMapping( early, new LeafRule( "Leaf" ) );
        queue.addPhaseRuleMapping( early, new OtherLeafRule( "Other" ) );
        AlgNode wide = LogicalRelValues.createEmpty( one.getCluster(), AlgDataTypeFactory.DEFAULT.builder()
                .add( "a", null, PolyType.INTEGER ).add( "b", null, PolyType.INTEGER ).build() );
        planner.ensureRegistered( wide, null );
        List<AlgNode> inputs = List.of( one, empty, wide );
        Map<AlgNode, Double> priorities = new IdentityHashMap<>();
        for ( AlgNode input : inputs ) {
            priorities.put( input, 0.5 );
            queue.updateImportance( planner.getSubset( input ), 0.5 );
        }

        // The old linear scan picked the first match in insertion order when all three keys tied.
        Comparator<CountingMatch> order = Comparator.<CountingMatch>comparingDouble( m -> priorities.get( m.algs[0] ) ).reversed()
                .thenComparing( ( a, b ) -> b.rule.getClass().getName().compareTo( a.rule.getClass().getName() ) )
                .thenComparing( ( a, b ) -> AlgNodes.compareAlgs( b.algs, a.algs ) );
        Map<VolcanoPlannerPhase, List<CountingMatch>> expected = new EnumMap<>( VolcanoPlannerPhase.class );
        expected.put( PHASE, new ArrayList<>() );
        expected.put( early, new ArrayList<>() );
        Random random = new Random( 621 );
        for ( int step = 0; step < 300; step++ ) {
            int operation = random.nextInt( 5 );
            AlgNode input = inputs.get( random.nextInt( inputs.size() ) );
            switch ( operation ) {
                case 0, 1 -> {
                    String name = "Rule" + step;
                    LeafRule rule = random.nextBoolean() ? new LeafRule( name ) : new OtherLeafRule( name );
                    CountingMatch match = new CountingMatch( planner, rule, input );
                    queue.addMatch( match );
                    for ( List<CountingMatch> matches : expected.values() ) {
                        matches.add( match );
                    }
                }
                case 2 -> {
                    double importance = random.nextInt( 4 ) * 0.25;
                    priorities.put( input, importance );
                    queue.updateImportance( planner.getSubset( input ), importance );
                }
                default -> {
                    VolcanoPlannerPhase phase = operation == 3 ? early : PHASE;
                    checkNext( phase, expected.get( phase ), order );
                }
            }
        }
        for ( var phase : expected.entrySet() ) {
            while ( !phase.getValue().isEmpty() ) {
                checkNext( phase.getKey(), phase.getValue(), order );
            }
            assertNull( queue.popMatch( phase.getKey() ) );
        }
    }


    private void checkNext( VolcanoPlannerPhase phase, List<CountingMatch> expected, Comparator<CountingMatch> order ) {
        CountingMatch next = expected.stream().min( order ).orElse( null );
        assertSame( next, queue.popMatch( phase ) );
        expected.remove( next );
    }


    private CountingMatch add( String name, AlgNode input ) {
        CountingMatch match = new CountingMatch( planner, new LeafRule( name ), input );
        queue.addMatch( match );
        return match;
    }


    private static class LeafRule extends AlgOptRule {

        LeafRule( String name ) {
            super( operand( LogicalRelValues.class, none() ), name );
        }


        @Override
        public void onMatch( AlgOptRuleCall call ) {
        }

    }


    private static class OtherLeafRule extends LeafRule {

        OtherLeafRule( String name ) {
            super( name );
        }

    }


    private static class CountingMatch extends VolcanoRuleMatch {

        int lookups;


        CountingMatch( VolcanoPlanner planner, LeafRule rule, AlgNode input ) {
            super( planner, rule.getOperand(), new AlgNode[]{ input }, Map.of() );
        }


        @Override
        double getImportance() {
            lookups++;
            return super.getImportance();
        }

    }

}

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

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.polypheny.db.plan.volcano.VolcanoPlannerPhase.OPTIMIZE;
import static org.polypheny.db.plan.volcano.VolcanoPlannerPhase.PRE_PROCESS;

import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgOptRule;
import org.polypheny.db.plan.AlgOptRuleCall;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class RuleQueueTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void reprioritizesPendingMatchesInBothDirectionsAndPreservesTies() {
        Fixture f = new Fixture();
        AlgNode high = f.leaf( 1 );
        AlgNode medium = f.leaf( 2 );
        AlgNode low = f.leaf( 3 );
        VolcanoRuleMatch first = f.add( high, "first" );
        VolcanoRuleMatch second = f.add( high, "second" );
        f.add( high, "first" );
        VolcanoRuleMatch middle = f.add( medium, "third" );
        VolcanoRuleMatch last = f.add( low, "fourth" );

        f.priority( high, .9 );
        f.priority( medium, .5 );
        f.priority( low, .1 );
        assertSame( first, f.queue.popMatch( OPTIMIZE ) );
        f.priority( high, .2 );
        f.priority( low, .95 );
        f.priority( low, .85 );
        assertSame( last, f.queue.popMatch( OPTIMIZE ) );
        assertSame( middle, f.queue.popMatch( OPTIMIZE ) );
        assertSame( second, f.queue.popMatch( OPTIMIZE ) );
        f.add( high, "first" );
        assertNull( f.queue.popMatch( OPTIMIZE ) );
    }


    @Test
    void skippedMatchesPhasesAndClearKeepIndependentState() {
        Fixture f = new Fixture();
        f.queue.addPhaseRuleMapping( PRE_PROCESS, new TestRule( "mapped" ) );
        AlgNode skip = f.leaf( 1 );
        AlgNode keep = f.leaf( 2 );
        f.add( skip, "skip" );
        VolcanoRuleMatch match = f.add( keep, "keep" );
        f.priority( skip, .9 );
        f.priority( keep, .5 );
        f.planner.setImportance( skip, 0 );
        assertSame( match, f.queue.popMatch( PRE_PROCESS ) );
        f.queue.phaseCompleted( PRE_PROCESS );
        assertSame( match, f.queue.popMatch( OPTIMIZE ) );
        assertNull( f.queue.popMatch( OPTIMIZE ) );
        f.queue.clear();
        VolcanoRuleMatch repeated = f.add( keep, "keep" );
        assertSame( repeated, f.queue.popMatch( OPTIMIZE ) );
    }


    @Test
    void checksForCancellationBeforeDrainingMatches() {
        Fixture f = new Fixture();
        AlgNode leaf = f.leaf( 1 );
        VolcanoRuleMatch match = f.add( leaf, "match" );
        f.planner.cancel = true;
        assertThrows( IllegalStateException.class, () -> f.queue.popMatch( OPTIMIZE ) );
        f.planner.cancel = false;
        assertSame( match, f.queue.popMatch( OPTIMIZE ) );
    }


    private static class TestPlanner extends VolcanoPlanner {
        boolean cancel;


        @Override
        public void checkCancel() {
            if ( cancel ) {
                throw new IllegalStateException( "cancelled" );
            }
            super.checkCancel();
        }
    }


    private static class TestRule extends AlgOptRule {

        TestRule( String name ) {
            super( operand( LogicalRelValues.class, none() ), name );
        }


        @Override
        public void onMatch( AlgOptRuleCall call ) {
        }
    }


    private static class Fixture {
        final TestPlanner planner = new TestPlanner();
        final RuleQueue queue = planner.ruleQueue;
        final AlgDataTypeFactory types = AlgDataTypeFactory.DEFAULT;
        final RexBuilder rex = new RexBuilder( types );
        final AlgCluster cluster;


        Fixture() {
            planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
            cluster = AlgCluster.create( planner, rex, planner.emptyTraitSet(), null );
        }


        AlgNode leaf( int value ) {
            var row = types.builder().add( "v", null, PolyType.INTEGER ).build();
            var node = LogicalRelValues.create( cluster, row, ImmutableList.of( ImmutableList.of( rex.makeExactLiteral( BigDecimal.valueOf( value ) ) ) ) );
            planner.ensureRegistered( node, null );
            return node;
        }


        VolcanoRuleMatch add( AlgNode node, String name ) {
            var match = new VolcanoRuleMatch( planner, new TestRule( name ).getOperand(), new AlgNode[]{ node }, Map.of() );
            queue.addMatch( match );
            return match;
        }


        void priority( AlgNode node, double priority ) {
            queue.updateImportance( planner.getSubset( node ), priority );
        }
    }

}

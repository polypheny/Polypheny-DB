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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.AbstractAlgNode;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.Values;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgOptRule;
import org.polypheny.db.plan.AlgOptRuleCall;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class PlannerRegistrationTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void matchesInitialOperandsAndSeesLaterConcreteClasses() {
        VolcanoPlanner planner = new VolcanoPlanner();
        Iterable<Class<? extends AlgNode>> all = planner.subClasses( AlgNode.class );
        Iterable<Class<? extends AlgNode>> values = planner.subClasses( Values.class );
        assertEquals( Set.of( AlgNode.class, AlgSubset.class ), ImmutableSet.copyOf( all ) );
        assertEquals( Set.of( AlgSubset.class ), ImmutableSet.copyOf( planner.subClasses( AbstractAlgNode.class ) ) );
        assertEquals( Set.of( AlgSubset.class ), ImmutableSet.copyOf( planner.subClasses( AlgSubset.class ) ) );
        assertFalse( values.iterator().hasNext() );

        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        AlgDataTypeFactory types = AlgDataTypeFactory.DEFAULT;
        var cluster = AlgCluster.create( planner, new RexBuilder( types ), planner.emptyTraitSet(), null );
        var row = types.builder().add( "v", null, PolyType.INTEGER ).build();
        var node = LogicalRelValues.createEmpty( cluster, row );
        planner.registerClass( node );
        planner.registerClass( node );

        assertEquals( Set.of( LogicalRelValues.class ), ImmutableSet.copyOf( values ) );
        assertEquals( Set.of( AlgNode.class, AlgSubset.class, LogicalRelValues.class ), ImmutableSet.copyOf( all ) );
        assertEquals( Set.of( AlgSubset.class, LogicalRelValues.class ), ImmutableSet.copyOf( planner.subClasses( AbstractAlgNode.class ) ) );
    }


    @Test
    void retainsRuleNameOwnershipUntilClear() {
        VolcanoPlanner planner = new VolcanoPlanner();
        TestRule first = new TestRule();
        TestRule otherClass = new TestRule() {};
        assertTrue( planner.addRule( first ) );
        assertFalse( planner.addRule( new TestRule() ) );
        var collision = assertThrows( GenericRuntimeException.class, () -> planner.addRule( otherClass ) );
        assertTrue( collision.getMessage().contains( "testRule" ) );
        assertEquals( List.of( first ), planner.getRules() );
        assertTrue( planner.removeRule( first ) );
        assertThrows( GenericRuntimeException.class, () -> planner.addRule( otherClass ) );
        assertTrue( planner.addRule( new TestRule() ) );
        planner.clear();
        assertTrue( planner.addRule( otherClass ) );
    }


    private static class TestRule extends AlgOptRule {

        TestRule() {
            super( operand( Values.class, none() ), "testRule" );
        }


        @Override
        public void onMatch( AlgOptRuleCall call ) {
        }
    }
}

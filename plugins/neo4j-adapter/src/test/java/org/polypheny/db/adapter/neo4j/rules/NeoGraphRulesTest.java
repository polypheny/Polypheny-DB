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

package org.polypheny.db.adapter.neo4j.rules;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.logical.lpg.LogicalLpgFilter;
import org.polypheny.db.algebra.logical.lpg.LogicalLpgProject;
import org.polypheny.db.algebra.logical.lpg.LogicalLpgValues;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.GraphType;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.snapshot.MockSnapshot;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class NeoGraphRulesTest {

    @Test
    void nativeScalarOperatorsRequireGraphInput() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        var planner = new VolcanoPlanner();
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        var rex = new RexBuilder( AlgDataTypeFactory.DEFAULT );
        var graphTraits = planner.emptyTraitSet().replace( ModelTrait.GRAPH );
        var cluster = AlgCluster.create( planner, rex, graphTraits, new MockSnapshot() );
        var rows = LogicalRelValues.createOneRow( cluster );
        var graph = LogicalLpgValues.create( cluster, graphTraits, GraphType.of(), ImmutableList.of() );
        var literal = rex.makeLiteral( true );
        var names = List.of( PolyString.of( "value" ) );

        assertFalse( NeoGraphRules.supports( new LogicalLpgFilter( cluster, graphTraits, rows, literal ) ) );
        assertTrue( NeoGraphRules.supports( new LogicalLpgFilter( cluster, graphTraits, graph, literal ) ) );
        assertFalse( NeoGraphRules.supports( new LogicalLpgProject( cluster, graphTraits, rows, List.of( literal ), names ) ) );
        assertTrue( NeoGraphRules.supports( new LogicalLpgProject( cluster, graphTraits, graph, List.of( literal ), names ) ) );
    }

}

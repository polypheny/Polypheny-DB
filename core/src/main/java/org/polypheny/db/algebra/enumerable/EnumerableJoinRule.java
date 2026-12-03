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

package org.polypheny.db.algebra.enumerable;


import java.util.ArrayList;
import java.util.List;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.InvalidAlgException;
import org.polypheny.db.algebra.convert.ConverterRule;
import org.polypheny.db.algebra.core.Join;
import org.polypheny.db.algebra.core.JoinAlgType;
import org.polypheny.db.algebra.core.JoinInfo;
import org.polypheny.db.algebra.logical.relational.LogicalRelJoin;
import org.polypheny.db.algebra.rules.FilterRemoveIsNotDistinctFromRule;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgOptUtil;
import org.polypheny.db.plan.Convention;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexUtil;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.schema.trait.ModelTraitDef;


/**
 * Planner rule that converts a {@link LogicalRelJoin} relational expression {@link EnumerableConvention enumerable calling convention}.
 */
class EnumerableJoinRule extends ConverterRule {

    EnumerableJoinRule() {
        this( LogicalRelJoin.class, "EnumerableJoinRule" );
    }


    EnumerableJoinRule( Class<? extends Join> joinClass, String description ) {
        super( joinClass, Convention.NONE, EnumerableConvention.INSTANCE, description );
    }


    @Override
    public AlgNode convert( AlgNode alg ) {
        Join join = (Join) alg;
        List<AlgNode> newInputs = new ArrayList<>();
        for ( AlgNode input : join.getInputs() ) {
            if ( !(input.getConvention() instanceof EnumerableConvention) ) {
                input = convert( input, input.getTraitSet().replace( EnumerableConvention.INSTANCE ) );
            }
            newInputs.add( input );
        }
        final AlgCluster cluster = join.getCluster();
        final AlgNode left = newInputs.get( 0 );
        final AlgNode right = newInputs.get( 1 );
        final JoinInfo info = JoinInfo.of( left, right, join.getCondition() );
        if ( !info.isEqui() && join.getJoinType() != JoinAlgType.INNER ) {
            // EnumerableJoinRel only supports equi-join. We can put a filter on top if it is an inner join.
            try {
                return withJoinModel( EnumerableThetaJoin.create( left, right, join.getCondition(), join.getVariablesSet(), join.getJoinType() ), join );
            } catch ( InvalidAlgException e ) {
                EnumerableRules.LOGGER.debug( e.toString() );
                return null;
            }
        }
        // Preserve the equality operator on each hash key, including IS NOT DISTINCT FROM.
        RexNode equi = info.isEqui() ? join.getCondition() : RexUtil.composeConjunction( cluster.getRexBuilder(),
                AlgOptUtil.conjunctions( join.getCondition() ).stream().filter( term -> JoinInfo.of( left, right, term ).isEqui() ).toList() );
        AlgNode newAlg;
        try {
            newAlg = withJoinModel(
                    EnumerableJoin.create( left, right, equi, info.leftKeys, info.rightKeys, join.getVariablesSet(), join.getJoinType() ),
                    join );
        } catch ( InvalidAlgException e ) {
            EnumerableRules.LOGGER.debug( e.toString() );
            return null;
        }
        if ( !info.isEqui() ) {
            newAlg = new EnumerableFilter( cluster, newAlg.getTraitSet(), newAlg, FilterRemoveIsNotDistinctFromRule.expandCondition( info.getRemaining( cluster.getRexBuilder() ), cluster.getRexBuilder() ) );
        }
        return newAlg;
    }


    private Join withJoinModel( Join physical, Join logical ) {
        ModelTrait model = logical.getTraitSet().getTrait( ModelTraitDef.INSTANCE );
        if ( model == null || physical.getTraitSet().contains( model ) ) {
            return physical;
        }
        return physical.copy( physical.getTraitSet().replace( model ), physical.getInputs() );
    }

}


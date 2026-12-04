/*
 * Copyright 2019-2025 The Polypheny Project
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


import com.google.common.collect.ImmutableList;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.apache.calcite.linq4j.function.Predicate1;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.linq4j.tree.ParameterExpression;
import org.apache.calcite.linq4j.tree.Types;
import org.polypheny.db.adapter.java.JavaTypeFactory;
import org.polypheny.db.algebra.AlgCollation;
import org.polypheny.db.algebra.AlgCollationTraitDef;
import org.polypheny.db.algebra.AlgCollations;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.InvalidAlgException;
import org.polypheny.db.algebra.core.CorrelationId;
import org.polypheny.db.algebra.core.EquiJoin;
import org.polypheny.db.algebra.core.Join;
import org.polypheny.db.algebra.core.JoinAlgType;
import org.polypheny.db.algebra.core.JoinInfo;
import org.polypheny.db.algebra.metadata.AlgMdCollation;
import org.polypheny.db.algebra.metadata.AlgMetadataQuery;
import org.polypheny.db.algebra.polyalg.arguments.IntArg;
import org.polypheny.db.algebra.polyalg.arguments.ListArg;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgOptCost;
import org.polypheny.db.plan.AlgPlanner;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.util.BuiltInMethod;
import org.polypheny.db.util.Pair;
import org.polypheny.db.util.Triple;


/**
 * Implementation of {@link Join} in {@link EnumerableConvention enumerable calling convention} using a merge algorithm.
 */
public class EnumerableMergeJoin extends EquiJoin implements EnumerableAlg {

    EnumerableMergeJoin( AlgCluster cluster, AlgTraitSet traits, AlgNode left, AlgNode right, RexNode condition, ImmutableList<Integer> leftKeys, ImmutableList<Integer> rightKeys, Set<CorrelationId> variablesSet, JoinAlgType joinType ) throws InvalidAlgException {
        super( cluster, traits, left, right, condition, leftKeys, rightKeys, variablesSet, joinType );
        if ( EnumUtils.hashJoinFilterNulls( left, right, condition, leftKeys, rightKeys ).contains( false ) ) {
            throw new InvalidAlgException( "EnumerableMergeJoin requires ordinary equality for every join key" );
        }
        final List<AlgCollation> collations = traits.getTraits( AlgCollationTraitDef.INSTANCE );
        assert collations == null || AlgCollations.contains( collations, leftKeys );
    }


    public static EnumerableMergeJoin create( AlgNode left, AlgNode right, RexNode condition, ImmutableList<Integer> leftKeys, ImmutableList<Integer> rightKeys, Set<CorrelationId> variablesSet, JoinAlgType joinType ) throws InvalidAlgException {
        final AlgCluster cluster = right.getCluster();
        AlgTraitSet traitSet = cluster.traitSet();
        if ( traitSet.isEnabled( AlgCollationTraitDef.INSTANCE ) ) {
            final AlgMetadataQuery mq = cluster.getMetadataQuery();
            final List<AlgCollation> collations = AlgMdCollation.mergeJoin( mq, left, right, leftKeys, rightKeys );
            traitSet = traitSet.replace( collations );
        }
        return new EnumerableMergeJoin( cluster, traitSet, left, right, condition, leftKeys, rightKeys, variablesSet, joinType );
    }


    public static EnumerableMergeJoin create( PolyAlgArgs args, List<AlgNode> children, AlgCluster cluster ) {
        Triple<RexNode, Set<CorrelationId>, JoinAlgType> extracted = extractArgs( args );
        ImmutableList<Integer> leftKeys = ImmutableList.copyOf( args.getListArg( "leftKeys", IntArg.class ).map( IntArg::getArg ) );
        ImmutableList<Integer> rightKeys = ImmutableList.copyOf( args.getListArg( "rightKeys", IntArg.class ).map( IntArg::getArg ) );
        try {
            return create( children.get( 0 ), children.get( 1 ), extracted.left, leftKeys, rightKeys, extracted.middle, extracted.right );
        } catch ( InvalidAlgException e ) {
            throw new RuntimeException( e );
        }
    }


    @Override
    public EnumerableMergeJoin copy( AlgTraitSet traitSet, RexNode condition, AlgNode left, AlgNode right, JoinAlgType joinType, boolean semiJoinDone ) {
        final JoinInfo joinInfo = JoinInfo.of( left, right, condition );
        assert joinInfo.isEqui();
        try {
            return new EnumerableMergeJoin( getCluster(), traitSet, left, right, condition, joinInfo.leftKeys, joinInfo.rightKeys, variablesSet, joinType );
        } catch ( InvalidAlgException e ) {
            // Semantic error not possible. Must be a bug. Convert to internal error.
            throw new AssertionError( e );
        }
    }


    @Override
    public AlgOptCost computeSelfCost( AlgPlanner planner, AlgMetadataQuery mq ) {
        // We assume that the inputs are sorted. The price of sorting them has already been paid. The cost of the join is therefore proportional to the input and output size.
        final double rightRowCount = right.estimateTupleCount( mq );
        final double leftRowCount = left.estimateTupleCount( mq );
        Optional<Double> rowCount = mq.getTupleCount( this );
        if ( rowCount.isEmpty() ) {
            return planner.getCostFactory().makeInfiniteCost();
        }
        final double d = leftRowCount + rightRowCount + rowCount.get();
        return planner.getCostFactory().makeCost( d, 0, 0 );
    }


    @Override
    public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
        BlockBuilder builder = new BlockBuilder();
        final Result leftResult = implementor.visitChild( this, 0, (EnumerableAlg) left, pref );
        final Expression leftExpression = builder.append( "left" + System.nanoTime(), leftResult.block() );
        final ParameterExpression left_ = Expressions.parameter( leftResult.physType().getJavaTupleType(), "left" );
        final Result rightResult = implementor.visitChild( this, 1, (EnumerableAlg) right, pref );
        final Expression rightExpression = builder.append( "right" + System.nanoTime(), rightResult.block() );
        final ParameterExpression right_ = Expressions.parameter( rightResult.physType().getJavaTupleType(), "right" );
        final JavaTypeFactory typeFactory = implementor.getTypeFactory();
        final PhysType physType = PhysTypeImpl.of( typeFactory, getTupleType(), pref.preferArray() );
        final List<Expression> leftExpressions = new ArrayList<>();
        final List<Expression> rightExpressions = new ArrayList<>();
        for ( Pair<Integer, Integer> pair : Pair.zip( leftKeys, rightKeys ) ) {
            final AlgDataType keyType = typeFactory.leastRestrictive( ImmutableList.of( left.getTupleType().getFields().get( pair.left ).getType(), right.getTupleType().getFields().get( pair.right ).getType() ) );
            final Type keyClass = typeFactory.getJavaClass( keyType );
            leftExpressions.add( Types.castIfNecessary( keyClass, leftResult.physType().fieldReference( left_, pair.left ) ) );
            rightExpressions.add( Types.castIfNecessary( keyClass, rightResult.physType().fieldReference( right_, pair.right ) ) );
        }
        return implementor.result(
                physType,
                builder.append(
                        Expressions.call(
                                BuiltInMethod.MERGE_JOIN.method,
                                Expressions.list(
                                        matchingRows( leftExpression, left_, leftResult.physType(), leftKeys ),
                                        matchingRows( rightExpression, right_, rightResult.physType(), rightKeys ),
                                        mergeKeySelector( left_, leftExpressions ),
                                        mergeKeySelector( right_, rightExpressions ),
                                        EnumUtils.joinSelector( joinType, physType, ImmutableList.of( leftResult.physType(), rightResult.physType() ) ),
                                        Expressions.constant( joinType.generatesNullsOnLeft() ),
                                        Expressions.constant( joinType.generatesNullsOnRight() ) ) ) ).toBlock() );
    }


    private Expression matchingRows( Expression input, ParameterExpression row, PhysType rowType, List<Integer> keys ) {
        List<Expression> nullKeys = new ArrayList<>();
        for ( int key : keys ) {
            if ( rowType.fieldNullable( key ) ) {
                nullKeys.add( PolyValue.isNullExpression( rowType.fieldReference( row, key, PolyValue.class ) ) );
            }
        }
        if ( joinType != JoinAlgType.INNER || nullKeys.isEmpty() ) {
            return input;
        }
        // SQL equality rejects a row if any component is NULL, including a typed PolyValue wrapping NULL.
        return Expressions.call( input, BuiltInMethod.WHERE.method,
                Expressions.lambda( Predicate1.class, Expressions.not( Expressions.foldOr( nullKeys ) ), row ) );
    }


    private static Expression mergeKeySelector( ParameterExpression row, List<Expression> keys ) {
        // linq4j compares keys directly. The single-field row representation is an array.
        Expression key = keys.size() == 1 ? keys.get( 0 ) : JavaTupleFormat.LIST.record( PolyList.class, keys );
        return Expressions.lambda( key, row );
    }


    @Override
    public PolyAlgArgs bindArguments() {
        PolyAlgArgs args = super.bindArguments();
        return args.put( "leftKeys", new ListArg<>( leftKeys, IntArg::new ) )
                .put( "rightKeys", new ListArg<>( rightKeys, IntArg::new ) );
    }

}


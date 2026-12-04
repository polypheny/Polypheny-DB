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


import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.BlockStatement;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.linq4j.tree.ParameterExpression;
import org.apache.calcite.linq4j.tree.Primitive;
import org.apache.calcite.linq4j.tree.Types;
import org.polypheny.db.algebra.enumerable.RexImpTable.CountImplementor;
import org.polypheny.db.algebra.enumerable.RexImpTable.SumImplementor;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.entity.PolyBoolean;


/**
 * The base implementation of strict aggregate function.
 *
 * @see CountImplementor
 * @see SumImplementor
 */
public abstract class StrictAggImplementor implements AggImplementor {

    private boolean needTrackEmptySet;
    private boolean trackNullsPerRow;
    private int stateSize;


    protected boolean nonDefaultOnEmptySet( AggContext info ) {
        return info.returnAlgType().isNullable();
    }


    protected final int getStateSize() {
        return stateSize;
    }


    protected final void accAdvance( AggAddContext add, Expression acc, Expression next ) {
        add.currentBlock().add(
                Expressions.statement(
                        Expressions.assign(
                                acc,
                                Types.castIfNecessary( acc.type, next ) ) ) );
    }


    @Override
    public final List<Type> getStateType( AggContext info ) {
        List<Type> subState = getNotNullState( info );
        stateSize = subState.size();
        needTrackEmptySet = nonDefaultOnEmptySet( info );
        if ( !needTrackEmptySet ) {
            return subState;
        }
        final boolean hasNullableArgs = anyNullable( info.parameterAlgTypes() );
        trackNullsPerRow = !(info instanceof WinAggContext) || hasNullableArgs;

        List<Type> res = new ArrayList<>( subState.size() + 1 );
        res.addAll( subState );
        res.add( PolyBoolean.class ); // has not nulls
        return res;
    }


    private boolean anyNullable( List<? extends AlgDataType> types ) {
        for ( AlgDataType type : types ) {
            if ( type.isNullable() ) {
                return true;
            }
        }
        return false;
    }


    public List<Type> getNotNullState( AggContext info ) {
        Type type = info.returnType();
        type = EnumUtils.fromInternal( type );
        type = Primitive.unbox( type );
        return Collections.singletonList( type );
    }


    @Override
    public final void implementReset( AggContext info, AggResetContext reset ) {
        if ( trackNullsPerRow ) {
            List<Expression> acc = reset.accumulator();
            Expression flag = acc.get( acc.size() - 1 );
            BlockBuilder block = reset.currentBlock();
            block.add(
                    Expressions.statement(
                            Expressions.assign(
                                    flag,
                                    RexImpTable.getDefaultValue( flag.getType() ) ) ) );
        }
        implementNotNullReset( info, reset );
    }


    protected void implementNotNullReset(
            AggContext info,
            AggResetContext reset ) {
        BlockBuilder block = reset.currentBlock();
        List<Expression> accumulator = reset.accumulator();
        for ( int i = 0; i < getStateSize(); i++ ) {
            Expression exp = accumulator.get( i );
            block.add(
                    Expressions.statement(
                            Expressions.assign(
                                    exp,
                                    RexImpTable.getDefaultValue( exp.getType() ) ) ) );
        }
    }


    @Override
    public final void implementAdd( AggContext info, final AggAddContext add ) {
        final List<RexNode> args = add.rexArguments();
        final RexToLixTranslator translator = add.rowTranslator();
        final List<Expression> conditions = new ArrayList<>( translator.translateList( args, RexImpTable.NullAs.IS_NOT_NULL ) );
        if ( add.rexFilterArgument() != null ) {
            conditions.add(
                    translator.translate(
                            add.rexFilterArgument(),
                            RexImpTable.NullAs.FALSE ) );
        }
        Expression condition = EnumUtils.foldAnd( conditions );
        if ( Expressions.constant( false ).equals( condition ) ) {
            return;
        }

        boolean argsNotNull = Expressions.constant( true ).equals( condition );
        final BlockBuilder thenBlock =
                argsNotNull
                        ? add.currentBlock()
                        : new BlockBuilder( true, add.currentBlock() );
        if ( trackNullsPerRow ) {
            List<Expression> acc = add.accumulator();
            thenBlock.add(
                    Expressions.statement(
                            Expressions.assign(
                                    acc.get( acc.size() - 1 ),
                                    PolyBoolean.TRUE.asExpression() ) ) );
        }
        if ( argsNotNull ) {
            implementNotNullAdd( info, add );
            return;
        }

        final Map<RexNode, Boolean> nullables = new HashMap<>();
        for ( RexNode arg : args ) {
            if ( translator.isNullable( arg ) ) {
                nullables.put( arg, false );
            }
        }
        add.nestBlock( thenBlock, nullables );
        implementNotNullAdd( info, add );
        add.exitBlock();
        add.currentBlock().add( EnumUtils.ifThen( condition, thenBlock.toBlock() ) );
    }


    protected abstract void implementNotNullAdd( AggContext info, AggAddContext add );


    @Override
    public final Expression implementResult( AggContext info, final AggResultContext result ) {
        if ( !needTrackEmptySet ) {
            return RexToLixTranslator.convert( implementNotNullResult( info, result ), info.returnType() );
        }
        String tmpName = result.accumulator().isEmpty()
                ? "ar"
                : (result.accumulator().get( 0 ) + "$Res");
        ParameterExpression res = Expressions.parameter( 0, info.returnType(), result.currentBlock().newName( tmpName ) );

        List<Expression> acc = result.accumulator();
        final BlockBuilder thenBlock = result.nestBlock();
        Expression nonNull = RexToLixTranslator.convert( implementNotNullResult( info, result ), info.returnType() );
        result.exitBlock();
        thenBlock.add( Expressions.statement( Expressions.assign( res, nonNull ) ) );
        BlockStatement thenBranch = thenBlock.toBlock();
        Expression seenNotNullRows =
                trackNullsPerRow
                        ? acc.get( acc.size() - 1 )
                        : ((WinAggResultContext) result).hasRows();
        // The accumulator may start at zero even when the SQL result on empty input is NULL.
        Expression emptyResult = Expressions.constant( null, res.getType() );

        if ( thenBranch.statements.size() == 1 ) {
            return EnumUtils.condition( seenNotNullRows, nonNull, emptyResult );
        }
        result.currentBlock().add( Expressions.declare( 0, res, null ) );
        result.currentBlock().add(
                EnumUtils.ifThenElse(
                        seenNotNullRows,
                        thenBranch,
                        Expressions.statement(
                                Expressions.assign(
                                        res,
                                        emptyResult ) ) ) );
        return res;
    }


    protected Expression implementNotNullResult( AggContext info, AggResultContext result ) {
        return result.accumulator().get( 0 );
    }

}


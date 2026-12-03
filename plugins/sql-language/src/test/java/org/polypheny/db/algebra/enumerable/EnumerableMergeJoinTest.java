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

package org.polypheny.db.algebra.enumerable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.common.collect.ImmutableList;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.linq4j.tree.Blocks;
import org.apache.calcite.linq4j.tree.Expressions;
import org.codehaus.commons.compiler.CompilerFactoryFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.InvalidAlgException;
import org.polypheny.db.algebra.core.JoinAlgType;
import org.polypheny.db.algebra.enumerable.EnumerableAlg.Prefer;
import org.polypheny.db.algebra.logical.relational.LogicalRelJoin;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.runtime.ArrayBindable;
import org.polypheny.db.runtime.Utilities;
import org.polypheny.db.snapshot.MockSnapshot;
import org.polypheny.db.sql.SqlLanguagePlugin;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


public class EnumerableMergeJoinTest {

    @BeforeAll
    static void initializePolypheny() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        if ( !SqlLanguagePlugin.isInit() ) {
            SqlLanguagePlugin.startup();
        }
    }


    // Called by generated code. The key can have the JDBC typed-null representation or be a Java null.
    public static Enumerable<PolyValue[]> rows( boolean right ) {
        PolyValue a = PolyString.of( "a" );
        PolyValue b = PolyString.of( "b" );
        return Linq4j.asEnumerable( new PolyValue[][]{
                { a, a }, { a, a }, { b, b }, { PolyString.ofNullable( null ), b }, { right ? null : PolyNull.NULL, b }, { PolyNull.NULL, PolyNull.NULL }
        } );
    }


    @Test
    void nullableScalarAndCompositeKeysDoNotMatchNulls() throws Exception {
        var types = new JavaTypeFactoryImpl();
        var string = types.createTypeWithNullability( types.createPolyType( PolyType.VARCHAR, 8 ), true );
        var rowType = types.builder().add( null, "nullable_key", null, string ).add( null, "other", null, string ).build();
        VolcanoPlanner planner = new VolcanoPlanner();
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        RexBuilder rex = new RexBuilder( types );
        AlgCluster cluster = AlgCluster.create( planner, rex, planner.emptyTraitSet(), new MockSnapshot() );
        var input = EnumerableValues.create( cluster, rowType, ImmutableList.of() );
        var left = new RexIndexRef( 0, string );
        var right = new RexIndexRef( 2, string );
        var first = rex.makeCall( OperatorRegistry.get( OperatorName.EQUALS ), left, right );
        var second = rex.makeCall( OperatorRegistry.get( OperatorName.EQUALS ), new RexIndexRef( 1, string ), new RexIndexRef( 3, string ) );
        var both = rex.makeCall( OperatorRegistry.get( OperatorName.AND ), second, first );
        // Supply actual value representations as they reach the operator, bypassing SQL literal simplification.
        var implementor = new EnumerableAlgImplementor( rex, new HashMap<>() ) {
            @Override
            public EnumerableAlg.Result visitChild( EnumerableAlg parent, int ordinal, EnumerableAlg child, Prefer prefer ) {
                return result( PhysTypeImpl.of( types, rowType, JavaTupleFormat.ARRAY ),
                        Blocks.toBlock( Expressions.call( EnumerableMergeJoinTest.class, "rows", Expressions.constant( ordinal == 1 ) ) ) );
            }
        };
        for ( var keys : List.of( ImmutableList.of( 0 ), ImmutableList.of( 1, 0 ) ) ) {
            var join = EnumerableMergeJoin.create( input, input, keys.size() == 1 ? first : both, keys, keys, Set.of(), JoinAlgType.INNER );
            assertEquals( 5, count( implementor, join ) );
        }
        var nullSafe = rex.makeCall( OperatorRegistry.get( OperatorName.IS_NOT_DISTINCT_FROM ), left, right );
        var mixed = rex.makeCall( OperatorRegistry.get( OperatorName.AND ), second, nullSafe );
        for ( var condition : List.of( nullSafe, mixed ) ) {
            var logical = LogicalRelJoin.create( input, input, condition, Set.of(), JoinAlgType.INNER );
            assertNull( new EnumerableMergeJoinRule().convert( logical ) );
            var hash = assertInstanceOf( EnumerableJoin.class, new EnumerableJoinRule().convert( logical ) );
            assertEquals( condition == nullSafe ? List.of( 0 ) : List.of( 1, 0 ), hash.getLeftKeys() );
            assertThrows( InvalidAlgException.class, () -> EnumerableMergeJoin.create( input, input, condition,
                    hash.getLeftKeys(), hash.getRightKeys(), Set.of(), JoinAlgType.INNER ) );
            var copied = hash.copy( hash.getTraitSet(), hash.getCondition(), hash.getLeft(), hash.getRight(), JoinAlgType.INNER, false );
            var restored = EnumerableJoin.create( copied.bindArguments(), copied.getInputs(), cluster );
            assertEquals( condition == nullSafe ? 14 : 9, count( implementor, restored ) );
        }
    }


    private int count( EnumerableAlgImplementor implementor, EnumerableAlg join ) throws Exception {
        var generated = implementor.implementRoot( join, Prefer.ARRAY );
        var compiler = CompilerFactoryFactory.getDefaultCompilerFactory().newClassBodyEvaluator();
        compiler.setClassName( generated.name );
        compiler.setExtendedClass( Utilities.class );
        compiler.setImplementedInterfaces( new Class<?>[]{ ArrayBindable.class } );
        compiler.setParentClassLoader( getClass().getClassLoader() );
        compiler.cook( Expressions.toString( generated.memberDeclarations, "\n", false ) );
        var query = (ArrayBindable<?>) compiler.getClazz().getDeclaredConstructor().newInstance();
        return query.bind( null ).count();
    }
}

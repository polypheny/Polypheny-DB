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

package org.polypheny.db.algebra.metadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.AlgCollation;
import org.polypheny.db.algebra.AlgCollations;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.nodes.LangFunctionOperator;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexDynamicParam;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.ImmutableBitSet;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class ValuesMetadataTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void rejectedSecondaryKeyPreservesTiesAndChecksNullsLast() {
        AlgDataTypeFactory types = AlgDataTypeFactory.DEFAULT;
        AlgDataType row = types.builder().add( "a", null, PolyType.INTEGER ).nullable( true )
                .add( "b", null, PolyType.INTEGER ).add( "c", null, PolyType.INTEGER ).build();
        RexBuilder rex = new RexBuilder( types );
        RexLiteral a = rex.makeExactLiteral( BigDecimal.ONE );
        RexLiteral b = rex.makeExactLiteral( BigDecimal.TEN );
        RexLiteral n = new RexLiteral( null, row.getFields().get( 0 ).getType(), PolyType.DECIMAL );
        var tuples = ImmutableList.of( ImmutableList.of( a, a, a ), ImmutableList.of( a, b, b ),
                ImmutableList.of( a, a, b ), ImmutableList.of( n, b, a ), ImmutableList.of( n, a, b ) );
        var result = AlgMdCollation.values( null, row, tuples );
        assertEquals( List.of( List.of( 0, 2 ) ), result.stream().map( AlgCollations::ordinals ).toList() );
        for ( var small : List.of( tuples.subList( 0, 0 ), tuples.subList( 0, 1 ) ) ) {
            List<AlgCollation> all = AlgMdCollation.values( null, row, small );
            assertEquals( List.of( List.of( 0, 1, 2 ), List.of( 1, 2 ), List.of( 2 ) ), all.stream().map( AlgCollations::ordinals ).toList() );
        }
    }


    @Test
    void singleColumnUniquenessIncludesNullAndEmptyKey() {
        AlgDataTypeFactory types = AlgDataTypeFactory.DEFAULT;
        RexBuilder rex = new RexBuilder( types );
        VolcanoPlanner planner = new VolcanoPlanner();
        AlgCluster cluster = AlgCluster.create( planner, rex, planner.emptyTraitSet(), null );
        AlgDataType row = types.builder().add( "a", null, PolyType.INTEGER ).nullable( true ).add( "b", null, PolyType.INTEGER ).build();
        RexLiteral n = new RexLiteral( null, row.getFields().get( 0 ).getType(), PolyType.DECIMAL );
        RexLiteral a = rex.makeExactLiteral( BigDecimal.ONE );
        RexLiteral b = rex.makeExactLiteral( BigDecimal.TEN );
        var tuples = ImmutableList.of( ImmutableList.of( n, a ), ImmutableList.of( n, b ), ImmutableList.of( a, a ) );
        var values = LogicalRelValues.create( cluster, row, tuples );
        var handler = (AlgMdColumnUniqueness) AlgMdColumnUniqueness.SOURCE.handlers( BuiltInMetadata.ColumnUniqueness.DEF ).values().iterator().next();
        for ( boolean ignoreNulls : List.of( false, true ) ) {
            assertFalse( handler.areColumnsUnique( values, null, ImmutableBitSet.of(), ignoreNulls ) );
            assertFalse( handler.areColumnsUnique( values, null, ImmutableBitSet.of( 0 ), ignoreNulls ) );
            assertTrue( handler.areColumnsUnique( values, null, ImmutableBitSet.of( 0, 1 ), ignoreNulls ) );
            assertTrue( handler.areColumnsUnique( LogicalRelValues.create( cluster, row, tuples.subList( 0, 1 ) ), null, ImmutableBitSet.of(), ignoreNulls ) );
        }
    }


    @Test
    void lineagePreservesConjunctionsUsedFieldsAndUnsupportedResults() {
        AlgDataTypeFactory types = AlgDataTypeFactory.DEFAULT;
        RexBuilder rex = new RexBuilder( types );
        AlgDataType bool = types.createPolyType( PolyType.BOOLEAN );
        LangFunctionOperator and = new LangFunctionOperator( "AND", Kind.AND, PolyType.BOOLEAN );
        and.setOperatorName( OperatorName.AND );
        RexIndexRef first = new RexIndexRef( 0, bool );
        RexIndexRef second = new RexIndexRef( 1, bool );
        RexIndexRef a = new RexIndexRef( 4, bool );
        RexIndexRef b = new RexIndexRef( 5, bool );
        RexIndexRef c = new RexIndexRef( 6, bool );
        Map<RexIndexRef, Set<RexNode>> mapping = new LinkedHashMap<>();
        mapping.put( first, Set.of( a, b ) );
        mapping.put( second, Set.of( c ) );
        mapping.put( new RexIndexRef( 2, bool ), Set.of( a ) );
        Map<RexIndexRef, Set<RexNode>> original = new HashMap<>( mapping );
        assertEquals( Set.of( a, b, c ), AlgMdExpressionLineage.createAllPossibleExpressions( rex, new RexCall( bool, and, first, second ), mapping ) );
        RexCall unsupported = new RexCall( bool, and, first, new RexDynamicParam( bool, 0 ) );
        assertNull( AlgMdExpressionLineage.createAllPossibleExpressions( rex, unsupported, mapping ) );
        assertEquals( original, mapping );
        assertThrows( NoSuchElementException.class, () -> AlgMdExpressionLineage.createAllPossibleExpressions( rex, first, new HashMap<>() ) );
        assertNull( AlgMdExpressionLineage.createAllPossibleExpressions( rex, first, Map.of( first, Set.of( a ) ) ) );
    }
}

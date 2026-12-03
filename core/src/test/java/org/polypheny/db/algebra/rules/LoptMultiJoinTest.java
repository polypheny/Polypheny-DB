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

package org.polypheny.db.algebra.rules;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.core.JoinAlgType;
import org.polypheny.db.algebra.logical.relational.LogicalRelFilter;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.logical.relational.LogicalRelScan;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.catalog.entity.logical.LogicalGenericKey;
import org.polypheny.db.catalog.entity.logical.LogicalKey.EnforcementTime;
import org.polypheny.db.catalog.entity.logical.LogicalPrimaryKey;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.snapshot.LogicalRelSnapshot;
import org.polypheny.db.nodes.LangFunctionOperator;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.snapshot.MockRelSnapshot;
import org.polypheny.db.snapshot.MockSnapshot;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class LoptMultiJoinTest {

    @Test
    void followsOnlyDirectReferencesToWholeSingleColumnKeys() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        AlgDataTypeFactory types = AlgDataTypeFactory.DEFAULT;
        AlgDataType integer = types.createPolyType( PolyType.INTEGER );
        AlgDataType firstRow = types.builder().add( 11L, "a", null, integer ).add( 12L, "b", null, integer ).build();
        AlgDataType secondRow = types.builder().add( 21L, "a", null, integer ).add( 22L, "b", null, integer ).build();
        LogicalTable single = table( 1, firstRow );
        LogicalTable composite = table( 2, secondRow );
        Map<Long, LogicalTable> declaredTables = Map.of( 1L, single, 2L, composite );
        Map<Long, LogicalPrimaryKey> keys = Map.of( 1L, key( 1, List.of( 12L ) ), 2L, key( 2, List.of( 21L, 22L ) ) );
        MockSnapshot snapshot = new MockSnapshot() {
            @Override
            public LogicalRelSnapshot rel() {
                return new MockRelSnapshot( this ) {
                    @Override
                    public Optional<LogicalTable> getTable( long id ) {
                        return Optional.ofNullable( declaredTables.get( id ) );
                    }

                    @Override
                    public Optional<LogicalPrimaryKey> getPrimaryKey( long id ) {
                        return Optional.ofNullable( keys.get( id ) );
                    }
                };
            }
        };
        VolcanoPlanner planner = new VolcanoPlanner();
        RexBuilder rex = new RexBuilder( types );
        AlgCluster cluster = AlgCluster.create( planner, rex, planner.emptyTraitSet(), snapshot );
        var scan = LogicalRelScan.create( cluster, single );
        var key = rex.makeInputRef( scan, 1 );
        var project = LogicalRelProject.create( scan, List.of( key, rex.makeInputRef( scan, 0 ), key, rex.makeLiteral( true ) ),
                List.of( "key1", "other", "key2", "constant" ) );
        var filter = LogicalRelFilter.create( project, rex.makeLiteral( true ) );
        assertTrue( LoptMultiJoin.isPrimaryKeyField( filter, 0 ) );
        assertFalse( LoptMultiJoin.isPrimaryKeyField( filter, 1 ) );
        assertTrue( LoptMultiJoin.isPrimaryKeyField( filter, 2 ) );
        assertFalse( LoptMultiJoin.isPrimaryKeyField( filter, 3 ) );
        var compositeScan = LogicalRelScan.create( cluster, composite );
        assertFalse( LoptMultiJoin.isPrimaryKeyField( compositeScan, 0 ) );
        assertFalse( LoptMultiJoin.isPrimaryKeyField( compositeScan, 1 ) );

        // The middle input has a scalar key. The equality between two components of a composite key does not.
        var equals = new LangFunctionOperator( "=", Kind.EQUALS, PolyType.BOOLEAN );
        var and = new LangFunctionOperator( "AND", Kind.AND, PolyType.BOOLEAN );
        AlgDataType bool = types.createPolyType( PolyType.BOOLEAN );
        var keyedEdge = new RexCall( bool, equals, new RexIndexRef( 0, integer ), new RexIndexRef( 4, integer ) );
        var manyToMany = new RexCall( bool, equals, new RexIndexRef( 1, integer ), new RexIndexRef( 6, integer ) );
        List<AlgNode> inputs = List.of( compositeScan, filter, compositeScan );
        var row = types.builder().addAll( secondRow.getFields() ).addAll( filter.getTupleType().getFields() )
                .addAll( secondRow.getFields() ).uniquify().build();
        var join = new MultiJoin( cluster, inputs, new RexCall( bool, and, keyedEdge, manyToMany ), row, false,
                Collections.nCopies( 3, null ), Collections.nCopies( 3, JoinAlgType.INNER ), Collections.nCopies( 3, null ),
                ImmutableMap.of( 0, ImmutableList.of( 1, 1 ), 1, ImmutableList.of( 0, 0, 1, 0 ), 2, ImmutableList.of( 1, 0 ) ), null );
        var multi = new LoptMultiJoin( join );
        multi.setFactorWeights();
        int[][] weights = multi.getFactorWeights();
        assertTrue( weights[0][1] > weights[0][2] );
        assertEquals( weights[0][1], weights[1][0] );
        assertEquals( weights[0][2], weights[2][0] );
    }


    private static LogicalTable table( long id, AlgDataType row ) {
        return new LogicalTable( id, "table" + id, 1, EntityType.ENTITY, id, true ) {
            @Override
            public AlgDataType getTupleType() {
                return row;
            }
        };
    }


    private static LogicalPrimaryKey key( long id, List<Long> fields ) {
        return new LogicalPrimaryKey( new LogicalGenericKey( id, id, 1, fields, EnforcementTime.ON_QUERY ) );
    }
}

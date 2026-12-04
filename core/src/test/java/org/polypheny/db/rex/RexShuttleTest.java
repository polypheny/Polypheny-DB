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

package org.polypheny.db.rex;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.nodes.LangFunctionOperator;
import org.polypheny.db.type.PolyType;

class RexShuttleTest {

    @Test
    void expansionReusesSharedSubtreesAndPreservesInputReferences() {
        AlgDataType row = AlgDataTypeFactory.DEFAULT.builder().add( "x", null, PolyType.INTEGER ).build();
        AlgDataType integer = row.getFields().get( 0 ).getType();
        LangFunctionOperator plus = new LangFunctionOperator( "+", Kind.PLUS, PolyType.INTEGER );
        plus.setOperatorName( OperatorName.PLUS );
        RexIndexRef input = new RexIndexRef( 0, integer );
        RexLocalRef first = new RexLocalRef( 0, integer );
        RexLocalRef sum = new RexLocalRef( 1, integer );
        RexLocalRef project = new RexLocalRef( 2, integer );
        RexProgram program = new RexProgram( row, List.of( input,
                new RexCall( integer, plus, first, first ), new RexCall( integer, plus, sum, sum ) ), List.of( project ), null, row );
        RexCall expanded = (RexCall) program.expandLocalRef( project );
        RexCall child = (RexCall) expanded.getOperands().get( 0 );
        assertSame( plus, expanded.getOperator() );
        assertSame( plus, child.getOperator() );
        assertSame( child, expanded.getOperands().get( 1 ) );
        assertSame( input, child.getOperands().get( 0 ) );
        assertSame( input, child.getOperands().get( 1 ) );
        assertSame( input, program.expandLocalRef( first ) );
        RexLocalRef alternateRoot = new RexLocalRef( 2, integer ) {
            @Override
            public <R> R accept( RexVisitor<R> visitor ) {
                return visitor.visitLocalRef( first );
            }
        };
        assertSame( input, program.expandLocalRef( alternateRoot ) );
    }


    @Test
    void rewritesPreserveUnchangedOperandsAndUpdateFlag() {
        DocumentType type = new DocumentType();
        RexIndexRef first = new RexIndexRef( 0, type );
        RexIndexRef last = new RexIndexRef( 1, type );
        RexIndexRef replacement = new RexIndexRef( 2, type );
        List<RexNode> operands = ImmutableList.of( first, first, last, first );
        RexShuttle shuttle = new RexShuttle() {
            @Override
            public RexNode visitIndexRef( RexIndexRef ref ) {
                return ref == last ? replacement : ref;
            }
        };
        boolean[] update = { false };
        assertEquals( operands, new RexShuttle().visitList( operands, update ) );
        assertFalse( update[0] );
        List<RexNode> result = shuttle.visitList( operands, update );
        assertTrue( update[0] );
        assertSame( last, operands.get( 2 ) );
        assertSame( first, result.get( 0 ) );
        assertSame( replacement, result.get( 2 ) );
        assertEquals( List.of( first, first, replacement, first ), shuttle.visitList( operands, (boolean[]) null ) );
        new RexShuttle().visitList( operands, update );
        assertTrue( update[0] );
    }


    @Test
    void nullBinaryResultSetsFlagAndStopsBeforeSecondOperand() {
        RexNode input = new RexIndexRef( 0, new DocumentType() );
        List<RexNode> operands = ImmutableList.of( input, input );
        boolean[] update = { false };
        int[] visits = { 0 };
        RexShuttle shuttle = new RexShuttle() {
            @Override
            public RexNode visitIndexRef( RexIndexRef ref ) {
                visits[0]++;
                return null;
            }
        };
        assertThrows( NullPointerException.class, () -> shuttle.visitList( operands, update ) );
        assertEquals( 1, visits[0] );
        assertTrue( update[0] );
    }


    @Test
    void unchangedMutableOperandsStillProduceAnImmutableSnapshot() {
        RexNode first = new RexIndexRef( 0, new DocumentType() );
        List<RexNode> input = new ArrayList<>( List.of( first ) );
        List<RexNode> snapshot = new RexShuttle().visitList( input, (boolean[]) null );
        input.clear();
        assertSame( first, snapshot.get( 0 ) );
        assertThrows( UnsupportedOperationException.class, snapshot::clear );
    }

}

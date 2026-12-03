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
import org.polypheny.db.algebra.type.DocumentType;

class RexShuttleTest {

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

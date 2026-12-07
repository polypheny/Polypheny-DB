/*
 * Copyright 2026 The Polypheny Project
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

package org.polypheny.db.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.polypheny.db.adapter.BatchedKeyLookup;
import org.polypheny.db.adapter.BatchedKeyLookup.Access;
import org.polypheny.db.adapter.BatchedKeyLookup.Decision;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.enumerable.EnumerableBatchLookupJoin;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;


class AdaptiveFragmentReconstructionTest {

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 2, 3, 80 })
    void choosesOnceAtTheBoundaryAndPreservesEveryMatchingRow( int count ) {
        int threshold = 2;
        var left = new Candidates( count );
        var right = new Payload( left );
        List<Decision> decisions = new ArrayList<>();
        List<List<PolyValue>> actual;
        try ( var hook = Hook.FRAGMENT_RECONSTRUCTION.addThread( (Decision d) -> decisions.add( d ) ) ) {
            actual = reconstruct( left, right, threshold ).select( row -> Arrays.asList( row ) ).toList();
        }
        // Keys alternate. Only key 1 has a payload. Repeated matches have distinct left-side values.
        var expected = IntStream.range( 0, count ).filter( i -> i % 2 == 0 )
                .mapToObj( i -> List.<PolyValue>of( PolyInteger.of( 1 ), PolyInteger.of( i ), PolyInteger.of( 7 ), PolyInteger.of( 1 ) ) ).toList();
        assertEquals( expected, actual );
        Access access = count == 0 ? Access.EMPTY : count <= threshold ? Access.BATCHED : Access.SCAN;
        assertEquals( List.of( new Decision( 17, 23, 41, threshold, Math.min( count, threshold + 1 ), access ) ), decisions );
        assertEquals( access == Access.EMPTY ? List.of() : List.of( Math.min( count, threshold + 1 ) ), right.candidatesSeenAtAccess );
        assertEquals( access == Access.BATCHED ? 1 : 0, right.lookups );
        assertEquals( access == Access.SCAN ? 1 : 0, right.scans );
        assertEquals( count, left.produced );
        assertEquals( 1, left.opens );
        assertEquals( 1, left.closes );
    }


    @ParameterizedTest
    @ValueSource(ints = { 1, 3 })
    void closesCandidatesOnLookupAndScanFailure( int count ) {
        var left = new Candidates( count );
        var right = new Payload( left );
        right.fail = true;
        try ( var cursor = reconstruct( left, right, 2 ).enumerator() ) {
            assertThrows( IllegalStateException.class, cursor::moveNext );
        }
        assertEquals( 1, left.closes );
        assertEquals( 1, right.lookups + right.scans );
    }


    @Test
    void closingDuringScanDoesNotReadTheRemainingCandidates() {
        var left = new Candidates( 100 );
        var right = new Payload( left );
        try ( var cursor = reconstruct( left, right, 2 ).enumerator() ) {
            assertTrue( cursor.moveNext() );
            assertTrue( left.produced < left.count );
            cursor.close();
            assertFalse( cursor.moveNext() );
        }
        assertEquals( 1, right.scans );
        assertEquals( 1, left.closes );
    }


    private static Enumerable<PolyValue[]> reconstruct( Candidates left, Payload right, int threshold ) {
        return EnumerableBatchLookupJoin.reconstructAdaptive( left, new DataContext.SlimDataContext(), right, 0, 1, new Integer[]{ 1, 0 }, threshold, 17, 23, 41 );
    }


    private static final class Candidates extends AbstractEnumerable<PolyValue[]> {

        private final int count;
        private int opens;
        private int closes;
        private int produced;


        private Candidates( int count ) {
            this.count = count;
        }


        @Override
        public Enumerator<PolyValue[]> enumerator() {
            opens++;
            return new Enumerator<>() {
                // A JDBC consumer must not retain an input buffer after advancing the cursor.
                private final PolyValue[] reused = new PolyValue[2];


                @Override
                public PolyValue[] current() {
                    return reused;
                }


                @Override
                public boolean moveNext() {
                    if ( produced >= count ) {
                        return false;
                    }
                    reused[0] = PolyInteger.of( produced % 2 + 1 );
                    reused[1] = PolyInteger.of( produced++ );
                    return true;
                }


                @Override
                public void close() {
                    closes++;
                }


                @Override
                public void reset() {
                    throw new UnsupportedOperationException();
                }
            };
        }

    }


    private static final class Payload implements BatchedKeyLookup.Scannable {

        private final Candidates driver;
        private final List<Integer> candidatesSeenAtAccess = new ArrayList<>();
        private int lookups;
        private int scans;
        private boolean fail;


        private Payload( Candidates driver ) {
            this.driver = driver;
        }


        @Override
        public boolean supportsKeyLookup( List<Integer> ordinals, int rightKey ) {
            return true;
        }


        @Override
        public List<PolyValue[]> lookup( DataContext context, List<Integer> ordinals, int rightKey, List<PolyValue> keys ) {
            lookups++;
            assertEquals( 1, rightKey );
            assertEquals( driver.count == 1 ? List.of( PolyInteger.of( 1 ) ) : List.of( PolyInteger.of( 1 ), PolyInteger.of( 2 ) ), keys );
            return rows( ordinals );
        }


        @Override
        public Enumerable<PolyValue[]> scanFragment( DataContext context, List<Integer> ordinals ) {
            scans++;
            return Linq4j.asEnumerable( rows( ordinals ) );
        }


        private List<PolyValue[]> rows( List<Integer> ordinals ) {
            assertEquals( List.of( 1, 0 ), ordinals );
            candidatesSeenAtAccess.add( driver.produced );
            if ( fail ) {
                throw new IllegalStateException( "Payload access failed" );
            }
            return List.<PolyValue[]>of( new PolyValue[]{ PolyInteger.of( 7 ), PolyInteger.of( 1 ) } );
        }

    }

}

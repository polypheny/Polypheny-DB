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

package org.polypheny.db.partition;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.type.PolyType;

class RangePartitionSetupTest {

    @Test
    void agreesWithPairwiseValidationForPermutedRanges() {
        Random random = new Random( 7281 );
        try ( MockedStatic<Catalog> ignored = mockStatic( Catalog.class ) ) {
            RangePartitionManager manager = new RangePartitionManager();
            LogicalColumn column = new LogicalColumn( 1, "id", 1, 1, 1, PolyType.INTEGER,
                    null, null, null, null, null, false, false, null, null );
            for ( int sample = 0; sample < 256; sample++ ) {
                List<List<String>> request = new ArrayList<>();
                List<List<String>> expected = new ArrayList<>();
                int count = 2 + random.nextInt( 7 );
                for ( int i = 0; i < count; i++ ) {
                    int low = random.nextInt( 80 );
                    int high = low + 1 + random.nextInt( 9 );
                    String left = "0" + low;
                    String right = Integer.toString( high );
                    expected.add( List.of( left, right ) );
                    request.add( random.nextBoolean() ? List.of( right, left ) : List.of( left, right ) );
                }
                List<List<String>> original = List.copyOf( request );
                String firstOverlap = firstOverlap( expected );
                if ( firstOverlap == null ) {
                    assertEquals( expected, manager.validateAdjustPartitionGroupSetup( request, count + 1, List.of(), column ) );
                } else {
                    GenericRuntimeException error = assertThrows( GenericRuntimeException.class,
                            () -> manager.validateAdjustPartitionGroupSetup( request, count + 1, List.of(), column ) );
                    assertEquals( firstOverlap, error.getMessage() );
                }
                assertEquals( original, request );
            }
        }
    }


    private static String firstOverlap( List<List<String>> ranges ) {
        for ( int i = 0; i < ranges.size(); i++ ) {
            int low = Integer.parseInt( ranges.get( i ).get( 0 ) );
            int high = Integer.parseInt( ranges.get( i ).get( 1 ) );
            for ( int j = i + 1; j < ranges.size(); j++ ) {
                int otherLow = Integer.parseInt( ranges.get( j ).get( 0 ) );
                int otherHigh = Integer.parseInt( ranges.get( j ).get( 1 ) );
                if ( Math.max( low, otherLow ) <= Math.min( high, otherHigh ) ) {
                    return "Several ranges are overlapping: [" + low + " - " + high + "] and [" + otherLow + " - " + otherHigh + "] You need to specify distinct ranges.";
                }
            }
        }
        return null;
    }

    @Test
    void preservesOriginalOrderAndDiagnosesFirstConflictingPair() {
        try ( MockedStatic<Catalog> ignored = mockStatic( Catalog.class ) ) {
            RangePartitionManager manager = new RangePartitionManager();
            LogicalColumn column = new LogicalColumn( 1, "id", 1, 1, 1, PolyType.INTEGER,
                    null, null, null, null, null, false, false, null, null );
            List<List<String>> valid = List.of( List.of( "2147483647", "2147483646" ), List.of( "002", "6" ), List.of( "9", "8" ) );
            assertEquals( List.of( List.of( "2147483646", "2147483647" ), List.of( "002", "6" ), List.of( "8", "9" ) ),
                    manager.validateAdjustPartitionGroupSetup( valid, 4, List.of(), column ) );
            assertEquals( List.of( "2147483647", "2147483646" ), valid.get( 0 ) );
            List<List<String>> invalid = List.of( List.of( "0", "1" ), List.of( "40", "50" ), List.of( "10", "20" ),
                    List.of( "15", "16" ), List.of( "50", "90" ) );
            GenericRuntimeException overlap = assertThrows( GenericRuntimeException.class,
                    () -> manager.validateAdjustPartitionGroupSetup( invalid, 6, List.of(), column ) );
            assertTrue( overlap.getMessage().contains( "[40 - 50] and [50 - 90]" ) );

            List<List<String>> invalidLateNumber = List.of( List.of( "1", "3" ), List.of( "3", "4" ), List.of( "1", "99999999999" ) );
            assertThrows( GenericRuntimeException.class, () -> manager.validateAdjustPartitionGroupSetup( invalidLateNumber, 4, List.of(), column ) );
            assertThrows( GenericRuntimeException.class, () -> manager.validateAdjustPartitionGroupSetup(
                    List.of( List.of( "01", "1" ) ), 2, List.of(), column ) );
        }
    }

}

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

package org.polypheny.db.adapter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import org.junit.jupiter.api.Test;


class FragmentReadCostsTest {

    @Test
    void chargesASecondRequestOnlyWhenTheNextBatchIsNeeded() {
        var costs = new FragmentReadCosts( 100, 1, 1 );
        assertEquals( 63, costs.threshold( 63L, 1 ) );
        assertEquals( 64, costs.threshold( 64L, 1 ) );
        assertEquals( 64, costs.threshold( 164L, 1 ) );
        // A 65-key lookup and a scan both cost 265 ns.
        assertEquals( 65, costs.threshold( 165L, 1 ) );
    }


    @Test
    void derivesAPerPartitionEstimateAndBoundsTheDecisionBuffer() {
        var costs = new FragmentReadCosts( 0, 1, 1 );
        assertEquals( 3, costs.threshold( 5L, 2 ) );
        assertEquals( 0, costs.threshold( 0L, 8 ) );
        assertEquals( 1024, costs.threshold( null, 8 ) );
        assertEquals( BatchedKeyLookup.MAX_SCAN_THRESHOLD, costs.threshold( Long.MAX_VALUE, 1 ) );
        assertThrows( IllegalArgumentException.class, () -> costs.threshold( 5L, 0 ) );
    }


    @Test
    void usesTheReceivingAdaptersRequestAndRowCosts() {
        var local = FragmentReadCosts.fromSettings( Map.of( FragmentReadCosts.REQUEST_MICROS, "0",
                FragmentReadCosts.SCAN_ROW_NANOS, "1", FragmentReadCosts.LOOKUP_KEY_NANOS, "1" ) );
        var remote = FragmentReadCosts.fromSettings( Map.of( FragmentReadCosts.REQUEST_MICROS, "1",
                FragmentReadCosts.SCAN_ROW_NANOS, "1", FragmentReadCosts.LOOKUP_KEY_NANOS, "1" ) );
        assertEquals( 192, local.threshold( 192L, 1 ) );
        assertEquals( 1000, remote.requestNanos() );
        assertEquals( 64, remote.threshold( 192L, 1 ) );
        assertThrows( IllegalArgumentException.class, () -> FragmentReadCosts.fromSettings( Map.of( FragmentReadCosts.REQUEST_MICROS, "-1" ) ) );
        assertThrows( IllegalArgumentException.class, () -> FragmentReadCosts.fromSettings( Map.of( FragmentReadCosts.SCAN_ROW_NANOS, "0" ) ) );
        var legacy = FragmentReadCosts.fromSettings( Map.of() );
        assertEquals( new FragmentReadCosts( 100_000, 1000, 4000 ), legacy );
    }

}

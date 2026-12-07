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

import java.util.Map;
import org.jetbrains.annotations.Nullable;


/** Calibratable costs for a projected payload scan and prepared primary-key requests on one store. */
public record FragmentReadCosts( long requestNanos, int scanRowNanos, int lookupKeyNanos ) {

    public static final String REQUEST_MICROS = "fragmentRequestMicros";
    public static final String SCAN_ROW_NANOS = "fragmentScanRowNanos";
    public static final String LOOKUP_KEY_NANOS = "fragmentLookupKeyNanos";
    public static final int DEFAULT_REQUEST_MICROS = 100;
    public static final int DEFAULT_SCAN_ROW_NANOS = 1000;
    public static final int DEFAULT_LOOKUP_KEY_NANOS = 4000;

    private static final int UNKNOWN_PARTITION_ROWS = 1024;


    public FragmentReadCosts {
        if ( requestNanos < 0 || scanRowNanos <= 0 || lookupKeyNanos <= 0 ) {
            throw new IllegalArgumentException( "Request cost must be nonnegative and per-row costs must be positive." );
        }
    }


    public static FragmentReadCosts fromSettings( Map<String, String> settings ) {
        return new FragmentReadCosts(
                1000L * setting( settings, REQUEST_MICROS, DEFAULT_REQUEST_MICROS, 0 ),
                setting( settings, SCAN_ROW_NANOS, DEFAULT_SCAN_ROW_NANOS, 1 ),
                setting( settings, LOOKUP_KEY_NANOS, DEFAULT_LOOKUP_KEY_NANOS, 1 ) );
    }


    private static int setting( Map<String, String> settings, String key, int fallback, int minimum ) {
        String value = settings.get( key );
        if ( value == null ) {
            return fallback;
        }
        int parsed = Integer.parseInt( value );
        if ( parsed < minimum ) {
            throw new IllegalArgumentException( key + " must be at least " + minimum );
        }
        return parsed;
    }


    /** Largest bounded candidate count whose batched requests cost at most one partition scan. */
    public int threshold( @Nullable Long tableRows, int partitions ) {
        if ( partitions < 1 ) {
            throw new IllegalArgumentException( "A fragment requires at least one partition." );
        }
        // Statistics currently count logical rows. Use a uniform estimate across physical partitions.
        double rows = tableRows == null ? UNKNOWN_PARTITION_ROWS : Math.ceil( (double) tableRows / partitions );
        double scanCost = requestNanos + rows * scanRowNanos;
        int low = 0;
        int high = BatchedKeyLookup.MAX_SCAN_THRESHOLD;
        while ( low < high ) {
            int keys = (low + high + 1) / 2;
            int batches = (keys + BatchedKeyLookup.BATCH_SIZE - 1) / BatchedKeyLookup.BATCH_SIZE;
            double lookupCost = batches * (double) requestNanos + keys * (double) lookupKeyNanos;
            if ( lookupCost <= scanCost ) {
                low = keys;
            } else {
                high = keys - 1;
            }
        }
        return low;
    }

}

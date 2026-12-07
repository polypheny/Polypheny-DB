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

import java.util.List;
import org.apache.calcite.linq4j.Enumerable;
import org.polypheny.db.type.entity.PolyValue;


/** A physical table that can return a projected fragment for a bounded set of primary keys. */
public interface BatchedKeyLookup {

    int BATCH_SIZE = 64;
    int MAX_SCAN_THRESHOLD = 4096;

    /** An allocation supporting the same projected rows through either key lookup or one sequential scan. */
    interface Scannable extends BatchedKeyLookup {

        Enumerable<PolyValue[]> scanFragment( DataContext context, List<Integer> ordinals );

    }


    enum Access {
        EMPTY, BATCHED, SCAN
    }


    /** Observed before the first payload request. For SCAN, bufferedRows is a lower bound. */
    record Decision( long adapterId, long allocationId, long partitionId, int threshold, int bufferedRows, Access access ) {

    }


    /** rightKey identifies the key in the projected result, ordinals identify physical table columns. */
    boolean supportsKeyLookup( List<Integer> ordinals, int rightKey );

    List<PolyValue[]> lookup( DataContext context, List<Integer> ordinals, int rightKey, List<PolyValue> keys );

    /** Observation of a completed physical request, including the values bound to its parameters. */
    record Batch( long adapterId, long allocationId, String sql, List<PolyValue> keys, int returnedRows ) {

        public Batch {
            keys = List.copyOf( keys );
        }

    }

}

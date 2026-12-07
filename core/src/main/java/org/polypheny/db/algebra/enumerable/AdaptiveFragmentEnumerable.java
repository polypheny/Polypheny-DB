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

package org.polypheny.db.algebra.enumerable;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.polypheny.db.adapter.BatchedKeyLookup;
import org.polypheny.db.adapter.BatchedKeyLookup.Access;
import org.polypheny.db.adapter.BatchedKeyLookup.Decision;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.runtime.Hook;
import org.polypheny.db.type.entity.PolyValue;


/** Selects a single access path before touching the payload of a vertically fragmented partition. */
final class AdaptiveFragmentEnumerable extends AbstractEnumerable<PolyValue[]> {

    private final Enumerable<PolyValue[]> candidates;
    private final DataContext context;
    private final BatchedKeyLookup.Scannable target;
    private final int leftKey;
    private final int rightKey;
    private final List<Integer> columns;
    private final int threshold;
    private final long adapterId;
    private final long allocationId;
    private final long partitionId;


    AdaptiveFragmentEnumerable( Enumerable<PolyValue[]> candidates, DataContext context, BatchedKeyLookup.Scannable target, int leftKey, int rightKey,
            List<Integer> columns, int threshold, long adapterId, long allocationId, long partitionId ) {
        if ( threshold < 0 || threshold > BatchedKeyLookup.MAX_SCAN_THRESHOLD ) {
            throw new IllegalArgumentException( "Invalid adaptive fragment threshold: " + threshold );
        }
        this.candidates = candidates;
        this.context = context;
        this.target = target;
        this.leftKey = leftKey;
        this.rightKey = rightKey;
        this.columns = columns;
        this.threshold = threshold;
        this.adapterId = adapterId;
        this.allocationId = allocationId;
        this.partitionId = partitionId;
    }


    @Override
    public Enumerator<PolyValue[]> enumerator() {
        return new AdaptiveEnumerator( candidates.enumerator() );
    }


    private final class AdaptiveEnumerator implements Enumerator<PolyValue[]> {

        private final Enumerator<PolyValue[]> source;
        private final ArrayDeque<PolyValue[]> prefix = new ArrayDeque<>();
        private Access access;
        private Enumerator<PolyValue[]> lookup;
        private Map<PolyValue, PolyValue[]> payload;
        private PolyValue[] current;
        private boolean closed;


        private AdaptiveEnumerator( Enumerator<PolyValue[]> source ) {
            this.source = source;
        }


        private void chooseAccess() {
            while ( prefix.size() <= threshold && source.moveNext() ) {
                PolyValue[] row = source.current();
                PolyValue key = row[leftKey];
                if ( key != null && !key.isNull() ) {
                    prefix.add( row.clone() );
                }
            }
            if ( prefix.isEmpty() ) {
                access = Access.EMPTY;
            } else if ( prefix.size() <= threshold ) {
                access = Access.BATCHED;
            } else {
                access = Access.SCAN;
            }
            Decision decision = new Decision( adapterId, allocationId, partitionId, threshold, prefix.size(), access );
            Hook.FRAGMENT_RECONSTRUCTION.run( decision );
            var statement = context.getStatement();
            if ( statement != null && statement.isAnalyze() ) {
                statement.getAnalyzer().registerFragmentDecision( decision );
            }

            if ( access == Access.BATCHED ) {
                lookup = new EnumerableBatchLookupJoin.LookupEnumerator( Linq4j.enumerator( prefix ), context, target, leftKey, rightKey, columns );
            } else if ( access == Access.SCAN ) {
                payload = new HashMap<>();
                try ( var rows = target.scanFragment( context, columns ).enumerator() ) {
                    while ( rows.moveNext() ) {
                        PolyValue[] row = rows.current();
                        payload.put( row[rightKey], row.clone() );
                    }
                }
            }
        }


        @Override
        public PolyValue[] current() {
            return current;
        }


        @Override
        public boolean moveNext() {
            if ( closed ) {
                return false;
            }
            try {
                if ( access == null ) {
                    chooseAccess();
                }
                if ( access == Access.BATCHED && lookup.moveNext() ) {
                    current = lookup.current();
                    return true;
                }
                if ( access == Access.SCAN ) {
                    // Drain the decision prefix, then continue the same driver cursor without restarting it.
                    while ( !prefix.isEmpty() || source.moveNext() ) {
                        PolyValue[] left = prefix.isEmpty() ? source.current() : prefix.remove();
                        PolyValue[] right = payload.get( left[leftKey] );
                        if ( right != null ) {
                            current = EnumerableBatchLookupJoin.joinRows( left, right );
                            return true;
                        }
                    }
                }
                close();
                return false;
            } catch ( RuntimeException | Error failure ) {
                try {
                    close();
                } catch ( RuntimeException | Error closing ) {
                    failure.addSuppressed( closing );
                }
                throw failure;
            }
        }


        @Override
        public void reset() {
            throw new UnsupportedOperationException();
        }


        @Override
        public void close() {
            if ( !closed ) {
                closed = true;
                prefix.clear();
                current = null;
                payload = null;
                try {
                    if ( lookup != null ) {
                        lookup.close();
                    }
                } finally {
                    source.close();
                }
            }
        }

    }

}

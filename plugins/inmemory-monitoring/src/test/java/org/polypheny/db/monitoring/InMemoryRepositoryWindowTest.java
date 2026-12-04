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

package org.polypheny.db.monitoring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.Timestamp;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.polypheny.db.monitoring.events.metrics.QueryDataPointImpl;

class InMemoryRepositoryWindowTest {

    @Test
    void filtersStrictTimestampBoundariesAndPreservesDescendingOrder() {
        InMemoryRepository repository = new InMemoryRepository();
        Timestamp cutoff = Timestamp.valueOf( "2020-03-01 10:00:00.000000003" );
        assertEquals( List.of(), repository.getDataPointsBefore( QueryDataPointImpl.class, cutoff ) );
        for ( int nanos : List.of( 3, 5, 1, 4, 2, 3 ) ) {
            Timestamp timestamp = Timestamp.valueOf( "2020-03-01 10:00:00" );
            timestamp.setNanos( nanos );
            QueryDataPointImpl point = QueryDataPointImpl.builder().Id( UUID.randomUUID() ).recordedTimestamp( timestamp ).build();
            repository.dataPoint( point );
        }
        List<QueryDataPointImpl> before = repository.getDataPointsBefore( QueryDataPointImpl.class, cutoff );
        List<QueryDataPointImpl> after = repository.getDataPointsAfter( QueryDataPointImpl.class, cutoff );
        assertEquals( List.of( 2, 1 ), before.stream().map( p -> p.timestamp().getNanos() ).toList() );
        assertEquals( List.of( 5, 4 ), after.stream().map( p -> p.timestamp().getNanos() ).toList() );
        assertThrows( UnsupportedOperationException.class, after::clear );
    }

}

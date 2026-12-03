/*
 * Copyright 2019-2024 The Polypheny Project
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

package org.polypheny.db.statistics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.StatisticsManager;
import org.polypheny.db.TestHelper;
import org.polypheny.db.monitoring.events.MonitoringType;
import org.polypheny.db.monitoring.statistics.StatisticTable;
import org.polypheny.db.monitoring.statistics.StatisticsManagerImpl;
import org.polypheny.db.monitoring.statistics.TableCalls;


class TableStatisticsCounterTest {

    private static final long TABLE_ID = -1035;
    private static StatisticsManagerImpl statistics;


    @BeforeAll
    static void start() {
        TestHelper.getInstance();
        statistics = (StatisticsManagerImpl) StatisticsManager.getInstance();
    }


    @AfterEach
    void clearTableCounters() {
        statistics.getEntityStatistic().remove( TABLE_ID );
    }


    @Test
    void equalIndexSizeKeepsRowsAndCalls() {
        statistics.setIndexSize( TABLE_ID, 12 );
        statistics.setEntityCalls( TABLE_ID, MonitoringType.SELECT );
        StatisticTable table = statistics.getEntityStatistic().get( TABLE_ID );

        statistics.setIndexSize( TABLE_ID, 12 );
        assertEquals( 12L, statistics.tupleCountPerEntity( TABLE_ID ) );
        assertSame( table, statistics.getEntityStatistic().get( TABLE_ID ) );
        assertEquals( 1, table.getCalls().getNumberOfSelects() );
    }


    @Test
    void changedIndexSizePreservesCallsAndSubsequentDeltas() {
        statistics.setEntityCalls( TABLE_ID, MonitoringType.UPDATE );
        statistics.updateRowCountPerEntity( TABLE_ID, 4, MonitoringType.INSERT );
        statistics.setIndexSize( TABLE_ID, 80 );
        statistics.updateRowCountPerEntity( TABLE_ID, 7, MonitoringType.DELETE );
        assertEquals( 73L, statistics.tupleCountPerEntity( TABLE_ID ) );
        statistics.updateRowCountPerEntity( TABLE_ID, 90, MonitoringType.DELETE );
        assertEquals( 0L, statistics.tupleCountPerEntity( TABLE_ID ) );
        statistics.setIndexSize( TABLE_ID, 9 );
        statistics.updateRowCountPerEntity( TABLE_ID, 0, MonitoringType.TRUNCATE );
        assertEquals( 0L, statistics.tupleCountPerEntity( TABLE_ID ) );

        TableCalls calls = statistics.getEntityStatistic().get( TABLE_ID ).getCalls();
        assertEquals( 1, calls.getNumberOfUpdates() );
        assertEquals( 1, calls.getNumberOfSelects() );
        assertEquals( 0, calls.getNumberOfInserts() );
        assertEquals( 0, calls.getNumberOfDeletes() );
    }


    @Test
    void concurrentInsertsAndCallsKeepEveryIncrement() throws Exception {
        int workers = 8;
        int iterations = 1000;
        ExecutorService executor = Executors.newFixedThreadPool( workers );
        CountDownLatch ready = new CountDownLatch( workers );
        CountDownLatch start = new CountDownLatch( 1 );
        List<Future<?>> results = new ArrayList<>();
        try {
            for ( int i = 0; i < workers; i++ ) {
                results.add( executor.submit( () -> {
                    ready.countDown();
                    start.await();
                    for ( int n = 0; n < iterations; n++ ) {
                        statistics.updateRowCountPerEntity( TABLE_ID, 1, MonitoringType.INSERT );
                        statistics.setEntityCalls( TABLE_ID, MonitoringType.INSERT );
                        statistics.setEntityCalls( TABLE_ID, MonitoringType.SELECT );
                    }
                    return null;
                } ) );
            }
            assertTrue( ready.await( 10, TimeUnit.SECONDS ) );
            start.countDown();
            for ( Future<?> result : results ) {
                result.get( 30, TimeUnit.SECONDS );
            }
        } finally {
            executor.shutdownNow();
        }

        int expected = workers * iterations;
        assertEquals( (long) expected, statistics.tupleCountPerEntity( TABLE_ID ) );
        TableCalls calls = statistics.getEntityStatistic().get( TABLE_ID ).getCalls();
        assertEquals( expected, calls.getNumberOfInserts() );
        assertEquals( expected, calls.getNumberOfSelects() );
        assertEquals( 0, calls.getNumberOfDeletes() );
        assertEquals( 0, calls.getNumberOfUpdates() );
    }

}

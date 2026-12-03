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

package org.polypheny.db.type;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

import io.activej.serializer.BinarySerializer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class PolySerializableTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void concurrentCallersReuseTheGeneratedClass() throws Exception {
        CountDownLatch start = new CountDownLatch( 1 );
        ExecutorService pool = Executors.newFixedThreadPool( 4 );
        List<Future<BinarySerializer<PolyInteger>>> results = new ArrayList<>();
        try {
            for ( int i = 0; i < 4; i++ ) {
                results.add( pool.submit( () -> {
                    start.await();
                    return PolySerializable.buildSerializer( PolyInteger.class );
                } ) );
            }
            start.countDown();
            BinarySerializer<PolyInteger> first = results.get( 0 ).get( 30, TimeUnit.SECONDS );
            byte[] encoded = new byte[32];
            first.encode( encoded, 0, PolyInteger.of( 830 ) );
            for ( int i = 1; i < results.size(); i++ ) {
                BinarySerializer<PolyInteger> other = results.get( i ).get( 30, TimeUnit.SECONDS );
                assertSame( first.getClass(), other.getClass() );
                assertEquals( PolyInteger.of( 830 ), other.decode( encoded, 0 ) );
            }
        } finally {
            pool.shutdownNow();
        }
    }


    @Test
    void typesFromAnotherClassLoaderRetainTheirConfiguredEncoding() {
        BinarySerializer<AtomicLong> encoder = PolySerializable.buildSerializer( AtomicLong.class );
        BinarySerializer<AtomicLong> decoder = PolySerializable.buildSerializer( AtomicLong.class );
        assertNotSame( encoder.getClass(), decoder.getClass() );
        byte[] encoded = new byte[16];
        assertEquals( 2, encoder.encode( encoded, 0, new AtomicLong( 835 ) ) );
        assertEquals( 835, decoder.decode( encoded, 0 ).get() );
    }

}

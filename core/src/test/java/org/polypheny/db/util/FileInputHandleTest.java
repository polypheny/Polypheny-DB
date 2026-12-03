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

package org.polypheny.db.util;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.transaction.PolyXid;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Transaction;

class FileInputHandleTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void preservesShortReadsAcrossTheFileThreshold() throws IOException {
        PolyXid xid = new PolyXid( new byte[0], new byte[0] );
        Transaction tx = (Transaction) Proxy.newProxyInstance( Transaction.class.getClassLoader(),
                new Class<?>[]{ Transaction.class }, ( proxy, method, args ) -> xid );
        Statement stmt = (Statement) Proxy.newProxyInstance( Statement.class.getClassLoader(),
                new Class<?>[]{ Statement.class }, ( proxy, method, args ) -> method.getName().equals( "getTransaction" ) ? tx : null );
        int originalSize = RuntimeConfig.FILE_HANDLE_CACHE_SIZE.getInteger();
        try {
            for ( int threshold : List.of( 8, 0 ) ) {
                RuntimeConfig.FILE_HANDLE_CACHE_SIZE.setInteger( threshold );
                for ( int size : List.of( 0, 7, 8, 9 ) ) {
                    byte[] bytes = new byte[size];
                    for ( int i = 0; i < size; i++ ) {
                        bytes[i] = (byte) i;
                    }
                    ShortInput input = new ShortInput( bytes );
                    FileInputHandle handle = new FileInputHandle( stmt, input );
                    try ( InputStream data = handle.getData() ) {
                        assertArrayEquals( bytes, data.readAllBytes() );
                        assertEquals( size >= threshold, data instanceof FileInputStream );
                        assertTrue( input.closed );
                        if ( threshold > 0 ) {
                            assertTrue( input.maxRequested > 1 );
                        }
                    } finally {
                        handle.close();
                    }
                }
            }
        } finally {
            RuntimeConfig.FILE_HANDLE_CACHE_SIZE.setInteger( originalSize );
        }
    }


    private static class ShortInput extends ByteArrayInputStream {

        private int maxRequested;
        private boolean closed;


        private ShortInput( byte[] buf ) {
            super( buf );
        }


        @Override
        public int read( byte[] b, int off, int len ) {
            maxRequested = Math.max( maxRequested, len );
            return super.read( b, off, Math.min( 3, len ) );
        }


        @Override
        public void close() {
            closed = true;
        }

    }

}

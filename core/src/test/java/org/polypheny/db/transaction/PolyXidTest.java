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

package org.polypheny.db.transaction;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

class PolyXidTest {

    @Test
    void preservesXaByteLayoutForGlobalLocalAndRemoteBranches() {
        PUID node = new PUID( 1, 2 );
        PUID user = new PUID( -1, Long.MIN_VALUE );
        PUID connection = new PUID( Long.MAX_VALUE, -2 );
        PUID transaction = new PUID( 0x1234567887654321L, 0x9988776655443322L );
        PolyXid global = PolyXid.generateGlobalTransactionIdentifier( node, user, connection, transaction );
        byte[] expected = HexFormat.of().parseHex( "99887766554433221234567887654321"
                + "fffffffffffffffe7fffffffffffffff8000000000000000ffffffffffffffff"
                + "00000000000000020000000000000001" );
        assertArrayEquals( expected, global.getGlobalTransactionId() );
        assertEquals( node, global.getNodeId() );
        assertEquals( user, global.getUserId() );
        assertEquals( connection, global.getConnectionId() );
        assertEquals( transaction, global.getTransactionId() );

        PolyXid branch = PolyXid.generateBranchTransactionIdentifier( global, connection );
        branch.setCustomId( user );
        branch.setStoreId( transaction );
        ByteBuffer data = ByteBuffer.allocate( 64 );
        data.putLong( 0, Long.MIN_VALUE ).putLong( 8, -1 );
        data.putLong( 32, transaction.getLeastSignificantBits() ).putLong( 40, transaction.getMostSignificantBits() );
        data.putLong( 48, -2 ).putLong( 56, Long.MAX_VALUE );
        assertArrayEquals( expected, branch.getGlobalTransactionId() );
        assertArrayEquals( data.array(), branch.getBranchQualifier() );
        assertArrayEquals( new long[]{ -1, Long.MIN_VALUE }, branch.getCustomField() );
        assertArrayEquals( new long[]{ transaction.getMostSignificantBits(), transaction.getLeastSignificantBits() }, branch.getStoreField() );
        assertEquals( user, branch.getCustomId() );
        assertEquals( transaction, branch.getStoreId() );

        PolyXid local = PolyXid.generateLocalTransactionIdentifier( node, transaction );
        assertTrue( local.isLocalTransactionIdentifier() );
        assertEquals( transaction, local.getTransactionId() );
    }

}

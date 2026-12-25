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

package org.polypheny.db.catalog.mapping;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Fingerprints catalog metadata for optimistic mapping updates.
 */
final class MappingRevision {

    private final MessageDigest digest;


    MappingRevision() {
        try {
            digest = MessageDigest.getInstance( "SHA-256" );
        } catch ( NoSuchAlgorithmException e ) {
            throw new IllegalStateException( "SHA-256 is unavailable", e );
        }
    }


    static String of( Object... metadata ) {
        return new MappingRevision().add( metadata ).finish();
    }


    MappingRevision add( Object... metadata ) {
        for ( Object value : metadata ) {
            byte[] bytes = String.valueOf( value ).getBytes( StandardCharsets.UTF_8 );
            digest.update( ByteBuffer.allocate( Integer.BYTES ).putInt( bytes.length ).array() );
            digest.update( bytes );
        }
        return this;
    }


    String finish() {
        return HexFormat.of().formatHex( digest.digest() );
    }

}

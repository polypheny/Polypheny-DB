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

package org.polypheny.db.type.entity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class PolyStringTest {

    @BeforeAll
    static void initializeTestHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void equalTextHasTheSameHashAcrossCharacterEncodings() {
        PolyString utf8 = PolyString.of( "café", StandardCharsets.UTF_8 );
        PolyString latin1 = PolyString.of( "café", StandardCharsets.ISO_8859_1 );
        assertEquals( utf8, latin1 );
        assertEquals( utf8.hashCode(), latin1.hashCode() );

        var compositeKeys = new HashSet<PolyList<PolyValue>>();
        compositeKeys.add( PolyList.of( PolyInteger.of( 7 ), utf8 ) );
        assertTrue( compositeKeys.contains( PolyList.of( PolyInteger.of( 7 ), latin1 ) ) );
    }

}

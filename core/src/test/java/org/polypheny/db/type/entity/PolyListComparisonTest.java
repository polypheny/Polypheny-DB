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

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class PolyListComparisonTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void comparesSizeBeforeElementsAndUsesTheFirstDifferentNestedValue() {
        PolyValue left = PolyList.of( PolyInteger.of( 3 ), PolyInteger.of( 20 ) );
        PolyValue right = PolyList.of( PolyInteger.of( 4 ), PolyInteger.of( 1 ) );
        assertTrue( PolyList.of( PolyInteger.of( 50 ) ).compareTo( left ) < 0 );
        for ( int depth = 0; depth < 8; depth++ ) {
            left = PolyList.of( PolyInteger.ZERO, left );
            right = PolyList.of( PolyInteger.ZERO, right );
        }
        assertTrue( left.compareTo( right ) < 0 );
        assertTrue( right.compareTo( left ) > 0 );
        assertEquals( 0, left.compareTo( left ) );
    }

}

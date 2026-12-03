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

package org.polypheny.db.functions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class CypherNumberOrderingTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void ordersIntegerWidthsAndDistinguishesAdjacentLargeValues() {
        assertEquals( 0, CypherFunctions.compareNumbers( PolyLong.of( Integer.MIN_VALUE ), PolyInteger.of( Integer.MIN_VALUE ) ) );
        assertTrue( CypherFunctions.compareNumbers( PolyInteger.of( Integer.MAX_VALUE ), PolyLong.of( Long.MIN_VALUE ) ) > 0 );
        assertTrue( CypherFunctions.compareNumbers( PolyLong.of( Long.MAX_VALUE - 1 ), PolyLong.of( Long.MAX_VALUE ) ) < 0 );
        assertTrue( CypherFunctions.compareNumbers( PolyLong.of( Long.MIN_VALUE ), PolyLong.of( Long.MAX_VALUE ) ) < 0 );
    }


    @Test
    void ordersIntegersAgainstFractionsAndSpecialFloatingPointValues() {
        PolyLong whole = PolyLong.of( Long.MAX_VALUE );
        assertTrue( CypherFunctions.compareNumbers( whole, PolyBigDecimal.of( "9223372036854775807.00001" ) ) < 0 );
        assertTrue( CypherFunctions.compareNumbers( PolyDouble.of( Double.NEGATIVE_INFINITY ), whole ) < 0 );
        assertTrue( CypherFunctions.compareNumbers( whole, PolyDouble.of( Double.POSITIVE_INFINITY ) ) < 0 );
        assertTrue( CypherFunctions.compareNumbers( whole, PolyDouble.of( Double.NaN ) ) < 0 );
    }

}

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
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class LikePatternTest {

    @Test
    void escapeIsPartOfTheCachedPattern() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        PolyString pattern = PolyString.of( "a!%" );
        PolyString literal = PolyString.of( "a%" );
        PolyString escape = PolyString.of( "!" );
        // The second occurrence installs the compiled pattern and the third one uses it.
        for ( int i = 0; i < 3; i++ ) {
            assertEquals( PolyBoolean.TRUE, Functions.like( literal, pattern, escape ) );
        }
        assertEquals( PolyBoolean.FALSE, Functions.like( literal, pattern ) );
        assertEquals( PolyBoolean.TRUE, Functions.like( PolyString.of( "a!\nnext" ), pattern ) );
        assertThrows( RuntimeException.class, () -> Functions.like( literal, pattern, PolyString.of( "!!" ) ) );
        assertEquals( PolyBoolean.TRUE, Functions.like( literal, pattern, escape ) );
    }

}

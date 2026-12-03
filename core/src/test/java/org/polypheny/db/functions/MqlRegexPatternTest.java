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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.regex.PatternSyntaxException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class MqlRegexPatternTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void distinguishesFlagsForTheSamePattern() {
        assertTrue( matches( "A", "^a$", true, false, false, false ) );
        assertFalse( matches( "A", "^a$", false, false, false, false ) );
        assertTrue( matches( "a\nb", "^b$", false, true, false, false ) );
        assertFalse( matches( "a\nb", "^b$", false, false, false, false ) );
        assertTrue( matches( "a\nb", "^a.b$", false, false, false, true ) );
        assertFalse( matches( "a\nb", "^a.b$", false, false, false, false ) );
        assertTrue( matches( "a#", "^a [ #]$", false, false, true, false ) );
        assertFalse( matches( "a#", "^a [ #]$", false, false, false, false ) );
    }


    @Test
    void failedCompilationLeavesThePreviousPatternUsable() {
        assertTrue( matches( "test", "^test$", false, false, false, false ) );
        assertThrows( PatternSyntaxException.class, () -> matches( "test", "[", false, false, false, false ) );
        assertTrue( matches( "test", "^test$", false, false, false, false ) );
        assertThrows( PatternSyntaxException.class, () -> matches( "test", "[", false, false, false, false ) );
    }


    private static boolean matches( String input, String expression, boolean insensitive, boolean multiline, boolean extended, boolean dotAll ) {
        return MqlFunctions.docRegexMatch( PolyString.of( input ), PolyString.of( expression ),
                PolyBoolean.of( insensitive ), PolyBoolean.of( multiline ), PolyBoolean.of( extended ), PolyBoolean.of( dotAll ) ).value;
    }

}

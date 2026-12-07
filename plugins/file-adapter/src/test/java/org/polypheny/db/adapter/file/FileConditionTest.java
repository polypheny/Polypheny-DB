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

package org.polypheny.db.adapter.file;


import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class FileConditionTest {

    @BeforeAll
    static void initializeTestHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void nullComparisonsDoNotSelectRows() {
        PolyString code = PolyString.of( "Bob" );
        for ( PolyValue absent : Arrays.asList( null, PolyString.of( null ) ) ) {
            for ( Kind kind : List.of( Kind.EQUALS, Kind.NOT_EQUALS, Kind.LESS_THAN, Kind.GREATER_THAN, Kind.LESS_THAN_OR_EQUAL, Kind.GREATER_THAN_OR_EQUAL ) ) {
                assertFalse( predicate( kind, code, absent ).matches( List.of(), List.of(), null ) );
                assertFalse( predicate( kind, absent, code ).matches( List.of(), List.of(), null ) );
                assertFalse( predicate( kind, absent, absent ).matches( List.of(), List.of(), null ) );
            }
            Condition unknown = predicate( Kind.EQUALS, code, absent );
            Condition isNull = predicate( Kind.IS_NULL, absent );
            assertTrue( isNull.matches( List.of(), List.of(), null ) );
            assertFalse( predicate( Kind.IS_NOT_NULL, absent ).matches( List.of(), List.of(), null ) );
            assertTrue( new Condition( Kind.OR, List.of( unknown, isNull ), List.of() ).matches( List.of(), List.of(), null ) );
            assertFalse( new Condition( Kind.AND, List.of( unknown, isNull ), List.of() ).matches( List.of(), List.of(), null ) );
        }
    }


    private static Condition predicate( Kind kind, PolyValue... operands ) {
        return new Condition( kind, List.of(), Arrays.stream( operands ).<Value>map( value -> new Value.LiteralValue( null, value ) ).toList() );
    }
}

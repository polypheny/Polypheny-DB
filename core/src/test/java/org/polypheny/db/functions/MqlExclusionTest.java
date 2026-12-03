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
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class MqlExclusionTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void mixedAndRepeatedExclusionsDetachOnlyProjectedFields() {
        PolyString missing = PolyString.of( "missing" );
        PolyString sibling = PolyString.of( "sibling" );
        PolyString nested = PolyString.of( "nested" );
        PolyString drop = PolyString.of( "drop" );
        PolyString keep = PolyString.of( "keep" );
        PolyDocument child = new PolyDocument( drop, PolyInteger.of( 3 ) );
        child.put( keep, PolyInteger.of( 4 ) );
        PolyDocument input = new PolyDocument( sibling, PolyInteger.of( 2 ) );
        input.put( drop, null );
        input.put( nested, child );

        assertSame( input, MqlFunctions.projectExcludes( input, List.of( List.of( missing ), List.of( missing ) ) ) );
        for ( var paths : List.of(
                List.of( List.of( missing ), List.of( drop ), List.of( nested, drop ), List.of( drop ) ),
                List.of( List.of( nested, drop ), List.of( drop ), List.of( missing ) ) ) ) {
            PolyDocument result = MqlFunctions.projectExcludes( input, paths ).asDocument();
            assertEquals( List.of( sibling, nested ), new ArrayList<>( result.keySet() ) );
            assertEquals( List.of( keep ), new ArrayList<>( result.get( nested ).asDocument().keySet() ) );
            assertEquals( List.of( sibling, drop, nested ), new ArrayList<>( input.keySet() ) );
            assertEquals( List.of( drop, keep ), new ArrayList<>( child.keySet() ) );
        }
    }

}

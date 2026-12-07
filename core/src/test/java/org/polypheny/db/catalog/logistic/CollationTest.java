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

package org.polypheny.db.catalog.logistic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.polypheny.db.catalog.logistic.Collation.CASE_INSENSITIVE;
import static org.polypheny.db.catalog.logistic.Collation.CASE_SENSITIVE;

import org.junit.jupiter.api.Test;

class CollationTest {

    @Test
    void comparisonUsesBothDeclarations() {
        assertEquals( CASE_INSENSITIVE, Collation.forComparison( CASE_INSENSITIVE, CASE_INSENSITIVE ) );
        assertEquals( CASE_SENSITIVE, Collation.forComparison( CASE_SENSITIVE, CASE_SENSITIVE ) );
        assertEquals( CASE_SENSITIVE, Collation.forComparison( CASE_SENSITIVE, CASE_INSENSITIVE ) );
        assertEquals( CASE_SENSITIVE, Collation.forComparison( CASE_INSENSITIVE, CASE_SENSITIVE ) );
        assertEquals( CASE_INSENSITIVE, Collation.forComparison( null, CASE_INSENSITIVE ) );
        assertEquals( CASE_INSENSITIVE, Collation.forComparison( CASE_INSENSITIVE, null ) );
        assertEquals( CASE_SENSITIVE, Collation.forComparison( null, null ) );
    }


    @Test
    void foldingPreservesSpacesAccentsAndOriginalCaseForSensitiveKeys() {
        // Greek final sigma, dotted I, and a supplementary Deseret letter each have case variants.
        String upper = " AΣİ𐐀 É ";
        String lower = " aςi𐐨 é ";
        assertEquals( upper, CASE_SENSITIVE.comparisonKey( upper ) );
        assertEquals( CASE_INSENSITIVE.comparisonKey( upper ), CASE_INSENSITIVE.comparisonKey( lower ) );
        assertNotEquals( CASE_INSENSITIVE.comparisonKey( upper ), CASE_INSENSITIVE.comparisonKey( lower.trim() ) );
        assertNotEquals( CASE_INSENSITIVE.comparisonKey( "é" ), CASE_INSENSITIVE.comparisonKey( "e" ) );
        assertNotEquals( CASE_INSENSITIVE.comparisonKey( "ß" ), CASE_INSENSITIVE.comparisonKey( "ss" ) );
    }

}

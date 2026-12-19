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

package org.polypheny.db.sql.language.parser;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.TimeZone;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.languages.ParserPos;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class MappingDateConversionTest {

    @BeforeAll
    static void initializeHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void mappingDatesMatchSqlLiteralValues() {
        for ( String text : List.of( "0001-01-01", "1000-10-10", "1500-02-29", "1582-10-04", "1582-10-15",
                "1965-05-18", "1969-12-31", "1970-01-01", "2024-02-29" ) ) {
            var expected = SqlParserUtil.parseDateLiteral( "'" + text + "'", ParserPos.ZERO ).getValue();
            for ( PolyType source : List.of( PolyType.CHAR, PolyType.VARCHAR, PolyType.TEXT ) ) {
                assertEquals( expected, ScalarConversions.convert( PolyString.of( " " + text + " " ), source, PolyType.DATE, -1, -1, null ), text );
            }
        }
    }


    @Test
    void mappingAndSqlRejectInvalidCalendarDates() {
        for ( String text : List.of( "bad", "0000-01-01", "1582-10-10", "1700-02-29", "2023-02-29", "2024-02-29junk" ) ) {
            assertThrows( RuntimeException.class, () -> SqlParserUtil.parseDateLiteral( "'" + text + "'", ParserPos.ZERO ), text );
            assertThrows( IllegalArgumentException.class,
                    () -> ScalarConversions.convert( PolyString.of( text ), PolyType.VARCHAR, PolyType.DATE, -1, -1, null ), text );
        }
    }


    @Test
    void mappingAndSqlUseTheSameDateValueInDifferentDefaultTimeZones() {
        TimeZone original = TimeZone.getDefault();
        try {
            var expected = SqlParserUtil.parseDateLiteral( "'1000-10-10'", ParserPos.ZERO ).getValue();
            for ( String zone : List.of( "UTC", "Europe/Zurich", "America/Los_Angeles" ) ) {
                TimeZone.setDefault( TimeZone.getTimeZone( zone ) );
                var literal = SqlParserUtil.parseDateLiteral( "'1000-10-10'", ParserPos.ZERO ).getValue();
                var mapped = ScalarConversions.convert( PolyString.of( "1000-10-10" ), PolyType.VARCHAR, PolyType.DATE, -1, -1, null );
                assertEquals( expected, literal, zone );
                assertEquals( literal, mapped, zone );
            }
        } finally {
            TimeZone.setDefault( original );
        }
    }
}

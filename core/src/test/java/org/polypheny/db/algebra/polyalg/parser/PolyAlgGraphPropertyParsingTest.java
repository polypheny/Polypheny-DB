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

package org.polypheny.db.algebra.polyalg.parser;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.io.StringReader;
import org.junit.jupiter.api.Test;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.graph.PolyPath;


class PolyAlgGraphPropertyParsingTest {

    @Test
    void distinguishesNullPropertiesFromTheStringNullOnNodesAndEdges() throws ParseException {
        var parser = new PolyAlgParserImpl( new StringReader(
                "(n:orders {a=NULL,b='null'})-[r:LINE {b='null',a=NULL}]->(m:orders {a=NULL})" ) );
        PolyPath path = parser.PolyPath().asPath();
        var key = PolyString.of( "a" );
        var text = PolyString.of( "b" );
        assertSame( PolyNull.NULL, path.getNodes().get( 0 ).properties.get( key ) );
        assertEquals( PolyString.of( "null" ), path.getNodes().get( 0 ).properties.get( text ) );
        assertSame( PolyNull.NULL, path.getEdges().get( 0 ).properties.get( key ) );
        assertEquals( PolyString.of( "null" ), path.getEdges().get( 0 ).properties.get( text ) );
        assertSame( PolyNull.NULL, path.getNodes().get( 1 ).properties.get( key ) );
    }

}

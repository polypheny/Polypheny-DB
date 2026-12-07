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

package org.polypheny.db.crossmodel;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.junit.jupiter.api.Test;
import org.polypheny.db.functions.CypherFunctions;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.graph.PolyEdge;
import org.polypheny.db.type.entity.graph.PolyNode;


class GraphReadCursorTest {

    @Test
    void fullGraphClosesBothEmptyInputStreams() {
        Enumerable<PolyNode[]> nodes = emptyInput();
        Enumerable<PolyEdge[]> edges = emptyInput();
        CypherFunctions.toGraph( nodes, edges );
        verify( nodes.enumerator() ).close();
        verify( edges.enumerator() ).close();
    }


    @Test
    void normalizedRowsCloseOnExhaustionAndOnDecoderFailure() {
        Enumerable<PolyValue[]> nodes = emptyInput();
        Enumerable<PolyValue[]> edges = emptyInput();
        CypherFunctions.toNode( nodes );
        verify( nodes.enumerator() ).close();

        var cursor = edges.enumerator();
        when( cursor.moveNext() ).thenReturn( true );
        when( cursor.current() ).thenReturn( new PolyValue[0] );
        assertThrows( ArrayIndexOutOfBoundsException.class, () -> CypherFunctions.toEdge( edges ) );
        verify( cursor ).close();
    }


    @SuppressWarnings("unchecked")
    private static <T> Enumerable<T> emptyInput() {
        Enumerable<T> source = mock( Enumerable.class );
        Enumerator<T> cursor = mock( Enumerator.class );
        when( source.enumerator() ).thenReturn( cursor );
        return source;
    }

}

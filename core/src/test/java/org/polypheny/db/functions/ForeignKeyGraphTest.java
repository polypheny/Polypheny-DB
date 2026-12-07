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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.linq4j.Linq4j;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.functions.ForeignKeyGraph.Key;
import org.polypheny.db.functions.ForeignKeyGraph.Link;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class ForeignKeyGraphTest {

    @BeforeAll
    static void initializeTestHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void selfReferencesUseTheNodeAllocatedForTheReferencedRow() {
        var key = new Key( 0, List.of( 0 ) );
        var view = new ForeignKeyGraph( List.of( "employees" ), List.of( List.of( "id", "manager" ) ),
                List.of( new Link( 1, PolyString.of( "reports_to" ), new Key( 0, List.of( 1 ) ), key ) ), Map.of( 0, new ForeignKeyGraph.PrimaryKey( 123, List.of( 0 ) ) ), new HashMap<>() );
        var rows = Linq4j.asEnumerable( List.of(
                new PolyValue[]{ PolyInteger.of( 1 ), PolyInteger.of( 1 ) },
                new PolyValue[]{ PolyInteger.of( 2 ), PolyNull.NULL } ) );

        var graph = view.build( List.of( rows ) ).single()[0].asGraph();
        assertEquals( 2, graph.getNodes().size() );
        assertEquals( 1, graph.getEdges().size() );
        var edge = graph.getEdges().values().iterator().next();
        assertEquals( edge.left, edge.right );
        assertEquals( List.of( PolyString.of( "reports_to" ) ), edge.labels );
        assertEquals( PolyInteger.of( 1 ), graph.getNodes().get( edge.left ).properties.get( PolyString.of( "id" ) ) );
    }


    @Test
    void binaryKeysUseByteContentAcrossDistinctRows() {
        var view = new ForeignKeyGraph( List.of( "children", "parents" ), List.of( List.of( "fk" ), List.of( "pk" ) ),
                List.of( new Link( 1, PolyString.of( "parent" ), new Key( 0, List.of( 0 ) ), new Key( 1, List.of( 0 ) ) ) ), Map.of(), new HashMap<>() );
        var children = Linq4j.asEnumerable( List.of( PolyBinary.of( new byte[]{ 0, -1 } ), PolyBinary.of( new byte[]{ 0, 1 } ) ) );
        var parents = Linq4j.singletonEnumerable( PolyBinary.of( new byte[]{ 0, -1 } ) );
        var graph = view.build( List.of( children, parents ) ).single()[0].asGraph();
        assertEquals( 3, graph.getNodes().size() );
        assertEquals( 1, graph.getEdges().size() );
    }


    @Test
    void scalarPrimaryKeyAndDifferentDecimalScalesUseSqlEquality() {
        var view = new ForeignKeyGraph( List.of( "invoices", "tariffs" ), List.of( List.of( "id", "amount" ), List.of( "amount" ) ),
                List.of( new Link( 1, PolyString.of( "tariff" ), new Key( 0, List.of( 1 ) ), new Key( 1, List.of( 0 ) ) ) ), Map.of(), new HashMap<>() );
        var invoices = Linq4j.singletonEnumerable( new PolyValue[]{ PolyInteger.of( 17 ), PolyBigDecimal.of( "2.00" ) } );
        var tariffs = Linq4j.singletonEnumerable( PolyBigDecimal.of( "2.0" ) );
        var graph = view.build( List.of( invoices, tariffs ) ).single()[0].asGraph();
        assertEquals( 2, graph.getNodes().size() );
        assertEquals( 1, graph.getEdges().size() );
        var edge = graph.getEdges().values().iterator().next();
        var target = graph.getNodes().get( edge.right );
        assertTrue( target.properties.get( PolyString.of( "amount" ) ).isString() );
        assertEquals( List.of( PolyString.of( "tariffs" ) ), target.labels );
    }

}

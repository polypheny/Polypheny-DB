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

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.calcite.linq4j.Linq4j;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.logistic.Collation;
import org.polypheny.db.functions.ForeignKeyGraph.Component;
import org.polypheny.db.functions.ForeignKeyGraph.Key;
import org.polypheny.db.functions.ForeignKeyGraph.Link;
import org.polypheny.db.functions.ForeignKeyGraph.StatementIdentities;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class ForeignKeyGraphTest {

    private static Key key( int table, int ordinal ) {
        return new Key( table, List.of( new Component( ordinal, null ) ) );
    }


    @BeforeAll
    static void initializeTestHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void selfReferencesUseTheNodeAllocatedForTheReferencedRow() {
        var key = key( 0, 0 );
        var view = new ForeignKeyGraph( List.of( "employees" ), List.of( List.of( "id", "manager" ) ),
                List.of( new Link( 1, PolyString.of( "reports_to" ), key( 0, 1 ), key ) ), List.of( 123L ), new StatementIdentities() );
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
    void reorderedKeylessInputsReuseEachOccurrenceAndItsProperties() {
        var statement = new StatementIdentities();
        var table = List.of( 1L );
        var first = new ForeignKeyGraph( List.of( "orders" ), List.of( List.of( "sku", "quantity" ) ), List.of(), table, statement );
        var second = new ForeignKeyGraph( List.of( "orders" ), List.of( List.of( "quantity", "sku" ) ), List.of(), table, statement );
        PolyValue sku = PolyString.of( "pear" );
        PolyValue quantity = PolyInteger.of( 2 );
        var rows = Linq4j.asEnumerable( List.of( new PolyValue[]{ sku, quantity }, new PolyValue[]{ sku, quantity } ) );
        var reordered = Linq4j.asEnumerable( List.of( new PolyValue[]{ quantity, sku }, new PolyValue[]{ quantity, sku } ) );

        var before = first.build( List.of( rows ) ).single()[0].asGraph().getNodes();
        var after = second.build( List.of( reordered ) ).single()[0].asGraph().getNodes();
        assertEquals( 2, before.size() );
        assertEquals( before.keySet(), after.keySet() );
        for ( var id : before.keySet() ) {
            assertEquals( sku, after.get( id ).properties.get( PolyString.of( "sku" ) ) );
            assertEquals( quantity, after.get( id ).properties.get( PolyString.of( "quantity" ) ) );
        }
    }


    @Test
    void duplicateKeysReuseEachOccurrenceAcrossReorderedScans() {
        var statement = new StatementIdentities();
        var first = new ForeignKeyGraph( List.of( "orders" ), List.of( List.of( "id", "payload" ) ), List.of(), List.of( 7L ), statement );
        var next = new ForeignKeyGraph( List.of( "orders" ), List.of( List.of( "payload", "id" ) ), List.of(), List.of( 7L ), statement );
        PolyValue key = PolyInteger.of( 7 );
        var rows = Linq4j.asEnumerable( List.of( new PolyValue[]{ key, PolyBinary.of( new byte[]{ 0 } ) },
                new PolyValue[]{ key, PolyBinary.of( new byte[]{ 1 } ) }, new PolyValue[]{ key, PolyBinary.of( new byte[]{ 0 } ) } ) );
        var reordered = Linq4j.asEnumerable( List.of( new PolyValue[]{ PolyBinary.of( new byte[]{ 1 } ), key },
                new PolyValue[]{ PolyBinary.of( new byte[]{ 0 } ), key }, new PolyValue[]{ PolyBinary.of( new byte[]{ 0 } ), key } ) );
        var before = first.build( List.of( rows ) ).single()[0].asGraph().getNodes();
        var after = next.build( List.of( reordered ) ).single()[0].asGraph().getNodes();
        assertEquals( 3, before.size() );
        assertEquals( before.keySet(), after.keySet() );
        for ( var id : before.keySet() ) {
            var field = PolyString.of( "payload" );
            assertEquals( before.get( id ).properties.get( field ), after.get( id ).properties.get( field ) );
        }
    }


    @Test
    void binaryKeysUseByteContentAcrossDistinctRows() {
        var view = new ForeignKeyGraph( List.of( "children", "parents" ), List.of( List.of( "fk" ), List.of( "pk" ) ),
                List.of( new Link( 1, PolyString.of( "parent" ), key( 0, 0 ), key( 1, 0 ) ) ),
                List.of( 1L, 2L ), new StatementIdentities() );
        var children = Linq4j.asEnumerable( List.of( PolyBinary.of( new byte[]{ 0, -1 } ), PolyBinary.of( new byte[]{ 0, 1 } ) ) );
        var parents = Linq4j.singletonEnumerable( PolyBinary.of( new byte[]{ 0, -1 } ) );
        var graph = view.build( List.of( children, parents ) ).single()[0].asGraph();
        assertEquals( 3, graph.getNodes().size() );
        assertEquals( 1, graph.getEdges().size() );
    }


    @Test
    void collationsAreAppliedPerComponentAndDistinguishIndexesOnTheSameTarget() {
        List<Component> folded = List.of( new Component( 1, Collation.CASE_INSENSITIVE ), new Component( 2, Collation.CASE_SENSITIVE ) );
        List<Component> exact = List.of( new Component( 1, Collation.CASE_SENSITIVE ), new Component( 2, Collation.CASE_SENSITIVE ) );
        List<String> fields = List.of( "id", "code", "market" );
        var view = new ForeignKeyGraph( List.of( "purchases", "buyers" ), List.of( fields, fields ), List.of(
                new Link( 1, PolyString.of( "folded" ), new Key( 0, folded ), new Key( 1, folded ) ),
                new Link( 2, PolyString.of( "exact" ), new Key( 0, exact ), new Key( 1, exact ) ) ), List.of( 1L, 2L ), new StatementIdentities() );
        var purchases = Linq4j.asEnumerable( List.of(
                row( 10, "alpha", "EU" ), row( 11, "ALPHA", "EU" ), row( 12, "ALPHA ", "EU" ), row( 13, "alpha", "eu" ), row( 14, null, "EU" ) ) );
        var buyers = Linq4j.asEnumerable( List.of( row( 1, "ALPHA", "EU" ), row( 2, "Alpha", "EU" ), row( 3, "ALPHA", "eu" ) ) );
        var graph = view.build( List.of( purchases, buyers ) ).single()[0].asGraph();

        record Match( String relationship, int purchase, int buyer ) {
        }
        PolyString id = PolyString.of( "id" );
        Set<Match> matches = graph.getEdges().values().stream().map( edge -> new Match(
                edge.labels.get( 0 ).value, graph.getNodes().get( edge.left ).properties.get( id ).asInteger().value,
                graph.getNodes().get( edge.right ).properties.get( id ).asInteger().value ) ).collect( Collectors.toSet() );
        assertEquals( 6, graph.getEdges().size() );
        assertEquals( Set.of( new Match( "folded", 10, 1 ), new Match( "folded", 10, 2 ), new Match( "folded", 11, 1 ),
                new Match( "folded", 11, 2 ), new Match( "folded", 13, 3 ), new Match( "exact", 11, 1 ) ), matches );
        PolyString code = PolyString.of( "code" );
        assertEquals( PolyString.of( "Alpha" ), graph.getNodes().values().stream()
                .filter( n -> n.properties.get( id ).equals( PolyInteger.of( 2 ) ) ).findFirst().orElseThrow().properties.get( code ) );
    }


    private static PolyValue[] row( int id, String code, String market ) {
        return new PolyValue[]{ PolyInteger.of( id ), code == null ? PolyNull.NULL : PolyString.of( code ), PolyString.of( market ) };
    }


    @Test
    void scalarPrimaryKeyAndDifferentDecimalScalesUseSqlEquality() {
        var view = new ForeignKeyGraph( List.of( "invoices", "tariffs" ), List.of( List.of( "id", "amount" ), List.of( "amount" ) ),
                List.of( new Link( 1, PolyString.of( "tariff" ), key( 0, 1 ), key( 1, 0 ) ) ),
                List.of( 1L, 2L ), new StatementIdentities() );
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

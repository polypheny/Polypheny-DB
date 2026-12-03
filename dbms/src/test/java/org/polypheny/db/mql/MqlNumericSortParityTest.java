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

package org.polypheny.db.mql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;

@Tag("adapter")
class MqlNumericSortParityTest {

    private static final String NAMESPACE = "mql_numeric_sort_parity";


    @BeforeAll
    static void createNamespace() {
        TestHelper.getInstance();
        MqlTestTemplate.initDatabase( NAMESPACE );
    }


    @AfterAll
    static void dropNamespace() {
        MqlTestTemplate.dropDatabase( NAMESPACE );
    }


    @Test
    void numericExpressionsKeepBsonPrecisionAndPropagateMissingValues() {
        command( """
                db.arithmetic.insertOne({_id:'one', x:5.5, y:0.1, large:1e16, negative:-1e16,
                    long:{$numberLong:'9007199254740993'}, decimal:{$numberDecimal:'5.5'}})
                """ );
        JsonObject actual = row( """
                db.arithmetic.aggregate([{$project:{_id:0,
                    remainder:{$mod:['$x','$y']},
                    decimalRemainder:{$mod:['$decimal',3]},
                    nullRemainder:{$mod:['$x','$missing']},
                    compensated:{$add:['$large',1,'$negative']},
                    emptyAddition:{$add:[]},
                    power:{$pow:['$long',1]},
                    nullPower:{$pow:['$missing',1]},
                    minLong:{$pow:[-2,63]}
                }}])
                """ );

        assertEquals( 0.0999999999999997, actual.get( "remainder" ).getAsDouble() );
        assertEquals( 0, new BigDecimal( "2.5" ).compareTo( actual.get( "decimalRemainder" ).getAsBigDecimal() ) );
        assertTrue( actual.get( "nullRemainder" ).isJsonNull() );
        assertEquals( 1.0, actual.get( "compensated" ).getAsDouble() );
        assertEquals( 0, actual.get( "emptyAddition" ).getAsInt() );
        assertEquals( 9007199254740993L, actual.get( "power" ).getAsLong() );
        assertTrue( actual.get( "nullPower" ).isJsonNull() );
        assertEquals( Long.MIN_VALUE, actual.get( "minLong" ).getAsLong() );
        assertEquals( List.of( "one" ), ids( "db.arithmetic.find({$expr:{$gt:[{$mod:['$x','$y']},0]}})" ) );
        assertThrows( RuntimeException.class, () -> command( "db.arithmetic.aggregate([{$project:{v:{$pow:[0,-1]}}}])" ) );
    }


    @Test
    void standardDeviationIgnoresNonNumericValues() {
        command( """
                db.measurements.insertMany([
                    {_id:'one',g:'pair',v:2},{_id:'two',g:'pair',v:4},{_id:'string',g:'pair',v:'100'},
                    {_id:'nil',g:'empty',v:null},{_id:'missing',g:'empty'},{_id:'lone',g:'single',v:9}
                ])
                """ );
        List<JsonObject> grouped = rows( """
                db.measurements.aggregate([
                    {$group:{_id:'$g',population:{$stdDevPop:'$v'},sample:{$stdDevSamp:'$v'}}},
                    {$sort:{_id:1}}
                ])
                """ );

        assertEquals( 3, grouped.size() );
        assertTrue( grouped.get( 0 ).get( "population" ).isJsonNull() );
        assertTrue( grouped.get( 0 ).get( "sample" ).isJsonNull() );
        assertEquals( 1.0, grouped.get( 1 ).get( "population" ).getAsDouble() );
        assertEquals( Math.sqrt( 2 ), grouped.get( 1 ).get( "sample" ).getAsDouble(), 1e-14 );
        assertEquals( 0.0, grouped.get( 2 ).get( "population" ).getAsDouble() );
        assertTrue( grouped.get( 2 ).get( "sample" ).isJsonNull() );
    }


    @Test
    void groupRoundsTheBinarySubtotalBeforeCombiningDecimal128Inputs() {
        command( """
                db.cancellation.insertMany([
                    {_id:'double',v:0.1},{_id:'decimal',v:{$numberDecimal:'-0.1000000000000000055511151231257827'}}
                ])
                """ );
        JsonObject actual = row( "db.cancellation.aggregate([{$group:{_id:null,sum:{$sum:'$v'},average:{$avg:'$v'}}}])" );

        assertEquals( 0, actual.get( "sum" ).getAsBigDecimal().signum() );
        assertEquals( 0, actual.get( "average" ).getAsBigDecimal().signum() );
    }


    @Test
    void positionalSortRejectsAmbiguousAndParallelArraysBeforeDeleting() {
        command( "db.positions.insertMany([{_id:'ambiguous',a:[{'0':42}]},{_id:'parallel',a:[1,2],b:[3,4]}])" );

        assertThrows( RuntimeException.class, () -> command( "db.positions.aggregate([{$match:{_id:'ambiguous'}},{$sort:{'a.0':1}}])" ) );
        assertThrows( RuntimeException.class, () -> command( "db.positions.aggregate([{$match:{_id:'parallel'}},{$sort:{'a.0':1,b:1}}])" ) );
        assertThrows( RuntimeException.class, () -> command( "db.positions.findOneAndDelete({_id:'ambiguous'},{sort:{'a.0':1}})" ) );
        assertThrows( RuntimeException.class, () -> command( "db.positions.findOneAndDelete({_id:'parallel'},{sort:{'a.0':1,b:1}})" ) );

        assertEquals( List.of( "ambiguous", "parallel" ), ids( "db.positions.aggregate([{$sort:{_id:1}}])" ) );
        assertEquals( List.of( "parallel" ), ids( "db.positions.aggregate([{$match:{_id:'parallel'}},{$sort:{'a.0':1,a:1}}])" ) );
    }


    private static JsonObject row( String query ) {
        List<JsonObject> result = rows( query );
        assertEquals( 1, result.size() );
        return result.get( 0 );
    }


    private static List<String> ids( String query ) {
        return rows( query ).stream().map( doc -> doc.get( "_id" ).getAsString() ).toList();
    }


    private static List<JsonObject> rows( String query ) {
        String[] data = MqlTestTemplate.execute( query, NAMESPACE ).getData();
        return data == null ? List.of() : Arrays.stream( data ).map( value -> JsonParser.parseString( value ).getAsJsonObject() ).toList();
    }


    private static void command( String query ) {
        MqlTestTemplate.execute( query, NAMESPACE );
    }

}

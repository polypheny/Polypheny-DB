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
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.webui.HttpServer;
import org.polypheny.db.webui.models.results.DocResult;


@Tag("adapter")
class MqlRereviewAggregateTest {

    private static final String NAMESPACE = "mql_rereview_aggregate";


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
    void groupSumAndAverageIgnoreNonNumericValues() {
        execute( "db.groups.insertMany([{_id:'number',n:10,g:'mixed'},{_id:'string',n:'20',g:'mixed'},{_id:'nil',n:null,g:'empty'},{_id:'missing',g:'empty'}])" );

        JsonObject mixed = row( "db.groups.aggregate([{$match:{g:'mixed'}},{$group:{_id:null,total:{$sum:'$n'},mean:{$avg:'$n'}}}])" );
        assertEquals( 10, mixed.get( "total" ).getAsInt() );
        assertEquals( 10, mixed.get( "mean" ).getAsInt() );

        JsonObject empty = row( "db.groups.aggregate([{$match:{g:'empty'}},{$group:{_id:null,total:{$sum:'$n'},mean:{$avg:'$n'}}}])" );
        assertEquals( 0, empty.get( "total" ).getAsInt() );
        assertTrue( empty.get( "mean" ).isJsonNull() );
    }


    @Test
    void arithmeticKeepsDecimalPromotionAndValidOperandCounts() {
        execute( """
                db.math.insert({_id:'value', n:0.12345678901234567, d:{"$numberDecimal":"3"}})
                """ );
        JsonObject result = row( "db.math.aggregate([{$project:{_id:0,d:{$divide:['$n','$d']},m:{$multiply:[2,3,4]},p:{$pow:['$d',2]},q:8/4/2}}])" );
        assertEquals( "0.04115226300411533333333333333333333", result.get( "d" ).getAsString() );
        assertEquals( 24, result.get( "m" ).getAsInt() );
        assertEquals( 9, result.get( "p" ).getAsInt() );
        assertEquals( 1, result.get( "q" ).getAsInt() );
    }


    @Test
    void rejectsMultipleOperatorsInOneAggregationStage() {
        execute( "db.stages.insertMany([{_id:'one',a:1},{_id:'two',a:2}])" );
        RuntimeException error = assertThrows( RuntimeException.class,
                () -> execute( "db.stages.aggregate([{$match:{a:{$exists:true}},$limit:1}])" ) );
        assertTrue( error.getMessage().contains( "exactly one operator" ) );
    }


    @Test
    void rejectsUnorderedAndDuplicateInsertsWithoutWritingAnyRows() {
        execute( "db.atomic.insert({_id:'existing'})" );
        RuntimeException unordered = assertThrows( RuntimeException.class,
                () -> execute( "db.atomic.insertMany([{_id:'first'},{_id:'existing'},{_id:'last'}],{ordered:false})" ) );
        assertTrue( unordered.getMessage().contains( "Unordered inserts" ) );

        RuntimeException duplicate = assertThrows( RuntimeException.class,
                () -> execute( "db.atomic.insertMany([{_id:'first'},{_id:'existing'},{_id:'last'}],{ordered:true})" ) );
        assertTrue( duplicate.getMessage().contains( "Duplicate _id" ) );
        RuntimeException withinBatch = assertThrows( RuntimeException.class,
                () -> execute( "db.atomic.insertMany([{_id:'new'},{_id:'new'}])" ) );
        assertTrue( withinBatch.getMessage().contains( "Duplicate _id" ) );
        assertEquals( List.of( "existing" ), Arrays.stream( execute( "db.atomic.find({})" ).getData() )
                .map( doc -> JsonParser.parseString( doc ).getAsJsonObject().get( "_id" ).getAsString() ).toList() );
    }


    @Test
    void documentResultsDeserializeLargeAffectedCounts() throws Exception {
        DocResult result = HttpServer.mapper.readValue( "{\"affectedTuples\":2147483648}", DocResult.class );
        assertEquals( 2147483648L, result.getAffectedTuples() );
    }


    private static JsonObject row( String query ) {
        String[] data = execute( query ).getData();
        assertEquals( 1, data.length );
        return JsonParser.parseString( data[0] ).getAsJsonObject();
    }


    private static DocResult execute( String query ) {
        return MqlTestTemplate.execute( query, NAMESPACE );
    }

}

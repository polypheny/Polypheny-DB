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
class MqlFollowupAggregateTest {

    private static final String NAMESPACE = "mql_followup_aggregate";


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
    void preservesLargeIntegersAndDecimalPrecisionInGroups() {
        MqlTestTemplate.execute( """
                db.precision.insertMany([
                  {_id:'l',g:'long',n:{$numberLong:'9007199254740993'}},
                  {_id:'d',g:'decimal',n:{$numberDecimal:'0.1234567890123456789012345678901234'}}
                ])
                """, NAMESPACE );

        List<JsonObject> rows = execute( "db.precision.aggregate([{$group:{_id:'$g',s:{$sum:'$n'},a:{$avg:'$n'}}},{$sort:{_id:1}}])" );
        assertEquals( 2, rows.size() );
        assertEquals( "decimal", rows.get( 0 ).get( "_id" ).getAsString() );
        BigDecimal decimal = new BigDecimal( "0.1234567890123456789012345678901234" );
        assertEquals( 0, decimal.compareTo( rows.get( 0 ).get( "s" ).getAsBigDecimal() ) );
        assertEquals( 0, decimal.compareTo( rows.get( 0 ).get( "a" ).getAsBigDecimal() ) );
        assertEquals( "long", rows.get( 1 ).get( "_id" ).getAsString() );
        assertEquals( 9007199254740993L, rows.get( 1 ).get( "s" ).getAsLong() );
    }


    @Test
    void minimumAndMaximumUseBsonTypeOrder() {
        MqlTestTemplate.execute( "db.extrema.insertMany([{_id:'number',n:9},{_id:'text',n:'2'},{_id:'bool',n:true},{_id:'nil',n:null},{_id:'missing'}])", NAMESPACE );
        List<JsonObject> rows = execute( "db.extrema.aggregate([{$group:{_id:null,lo:{$min:'$n'},hi:{$max:'$n'}}}])" );
        assertEquals( 1, rows.size() );
        assertEquals( 9, rows.get( 0 ).get( "lo" ).getAsInt() );
        assertTrue( rows.get( 0 ).get( "hi" ).getAsBoolean() );
    }


    @Test
    void groupsMissingAndNullTogetherWhilePreservingEmptyDocuments() {
        MqlTestTemplate.execute( "db.keys.insertMany([{_id:'missing',n:1},{_id:'nil',k:null,n:1},{_id:'empty',k:{},n:1},{_id:'array',k:[{v:2},{v:1}],n:1}])", NAMESPACE );
        List<JsonObject> rows = execute( "db.keys.aggregate([{$group:{_id:'$k',n:{$sum:'$n'}}}])" );
        assertEquals( 3, rows.size() );
        assertTrue( rows.stream().anyMatch( row -> row.get( "_id" ).isJsonNull() && row.get( "n" ).getAsInt() == 2 ) );
        assertTrue( rows.stream().anyMatch( row -> row.get( "_id" ).equals( new JsonObject() ) && row.get( "n" ).getAsInt() == 1 ) );
        assertTrue( rows.stream().anyMatch( row -> row.get( "_id" ).equals( JsonParser.parseString( "[{\"v\":2},{\"v\":1}]" ) ) ) );

        List<JsonObject> dotted = execute( "db.keys.aggregate([{$group:{_id:'$k.v',n:{$sum:'$n'}}}])" );
        assertEquals( 2, dotted.size() );
        assertTrue( dotted.stream().anyMatch( row -> row.get( "_id" ).isJsonNull() && row.get( "n" ).getAsInt() == 3 ) );
        assertTrue( dotted.stream().anyMatch( row -> row.get( "_id" ).equals( JsonParser.parseString( "[2,1]" ) ) && row.get( "n" ).getAsInt() == 1 ) );
    }


    @Test
    void acceptsCompoundGroupKeysAndConstantAccumulators() {
        MqlTestTemplate.execute( "db.compound.insertMany([{_id:'one',p:'A',q:1},{_id:'two',p:'A',q:1},{_id:'three',p:'A',q:2}])", NAMESPACE );
        List<JsonObject> rows = execute( "db.compound.aggregate([{$group:{_id:{part:'$p',rank:'$q'},n:{$sum:1}}},{$sort:{'_id.rank':1}}])" );
        assertEquals( List.of( JsonParser.parseString( "{\"_id\":{\"part\":\"A\",\"rank\":1},\"n\":2}" ).getAsJsonObject(),
                JsonParser.parseString( "{\"_id\":{\"part\":\"A\",\"rank\":2},\"n\":1}" ).getAsJsonObject() ), rows );
    }


    private static List<JsonObject> execute( String query ) {
        return Arrays.stream( MqlTestTemplate.execute( query, NAMESPACE ).getData() )
                .map( json -> JsonParser.parseString( json ).getAsJsonObject() ).toList();
    }

}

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

import com.google.gson.JsonParser;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.MongoConnection;
import org.polypheny.db.webui.models.results.DocResult;

@Tag("adapter")
class MqlParityFilterTest {

    private static final String NAMESPACE = "mql_parity_filter";
    private static final String COLLECTION = "documents";


    @BeforeAll
    static void prepareDocuments() {
        TestHelper.getInstance();
        MqlTestTemplate.initDatabase( NAMESPACE );
        MqlTestTemplate.createCollection( COLLECTION, NAMESPACE );
        execute( """
                insertMany([
                    {_id:"a", s:"a-b", text:["abc","other"], lines:"a\\nb", value:null,
                     nested:[{x:1,y:2},{x:2,y:9}]},
                    {_id:"b", s:"A-B", text:"ABC", lines:"ab", value:false,
                     nested:[{x:1,y:9},{y:8}]},
                    {_id:"c", s:"alpha", text:"abc", value:[null,1],
                     nested:{x:1,y:2}},
                    {_id:"d", s:["A","z"], text:"def", value:0,
                     nested:[{x:[1,2]}]},
                    {_id:"e", text:"other"}
                ])
                """ );
    }


    @AfterAll
    static void cleanup() {
        MqlTestTemplate.dropDatabase( NAMESPACE );
    }


    @Test
    void matchesDottedArrayPathsAndIndexes() {
        assertIds( "{'nested.x':1}", "a", "b", "c", "d" );
        assertIds( "{'nested.1.x':2}", "a" );
        assertIds( "{'nested.1.x':{$exists:true}}", "a" );
        assertIds( "{'nested.x':{$exists:false}}", "e" );
        assertIds( "{'nested.x':[1,2]}", "d" );
        assertIds( "{$expr:{$eq:['$nested.x',[1,2]]}}", "a" );
    }


    @Test
    void preservesNestedProjectionShape() {
        DocResult result = execute( "find({_id:{$in:['a','b','c']}},{'nested.x':1})" );
        List<String> rows = Arrays.stream( result.getData() )
                .map( JsonParser::parseString )
                .map( row -> row.getAsJsonObject().get( "_id" ).getAsString() + row.getAsJsonObject().get( "nested" ) )
                .sorted()
                .toList();
        assertEquals( List.of( "a[{\"x\":1},{\"x\":2}]", "b[{\"x\":1},{}]", "c{\"x\":1}" ), rows );
    }


    @Test
    void keepsElementMatchPredicatesOnTheSameArrayElement() {
        assertIds( "{'nested.x':1,'nested.y':9}", "a", "b" );
        assertIds( "{nested:{$elemMatch:{x:1,y:9}}}", "b" );
        assertIds( "{nested:{$elemMatch:{x:{$size:2}}}}", "d" );
    }


    @Test
    void matchesNullTypesAndTypeBracketedStringRanges() {
        assertIds( "{value:null}", "a", "c", "e" );
        assertIds( "{value:{$ne:null}}", "b", "d" );
        assertIds( "{value:{$type:'null'}}", "a", "c" );
        assertIds( "{nested:{$type:'object'}}", "a", "b", "c", "d" );
        assertIds( "{s:{$gt:'a'}}", "a", "c", "d" );
    }


    @Test
    void matchesRegexWithinArraysAndRespectsDotAndWhitespaceOptions() {
        assertIds( "{text:{$regex:'^abc$'}}", "a", "c" );
        assertIds( "{text:{$regex:'^abc$',$options:'i'}}", "a", "b", "c" );
        assertIds( "{lines:{$regex:'^a.b$'}}" );
        assertIds( "{lines:{$regex:'^a.b$',$options:'s'}}", "a" );
        assertIds( "{lines:{$regex:'^a b$',$options:'x'}}", "b" );
    }


    private static void assertIds( String query, String... ids ) {
        DocResult result = execute( "find(" + query + ",{_id:1})" );
        List<String> actual = Arrays.stream( result.getData() )
                .map( row -> JsonParser.parseString( row ).getAsJsonObject().get( "_id" ).getAsString() )
                .sorted()
                .toList();
        assertEquals( List.of( ids ), actual );
    }


    private static DocResult execute( String statement ) {
        return MongoConnection.executeGetResponse( "db." + COLLECTION + "." + statement, NAMESPACE );
    }

}

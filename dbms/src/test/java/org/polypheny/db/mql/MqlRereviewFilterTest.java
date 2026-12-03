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

import com.google.gson.JsonParser;
import java.util.Arrays;
import java.util.List;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.MongoConnection;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.webui.models.results.DocResult;

@Tag("adapter")
class MqlRereviewFilterTest {

    private static final String NAMESPACE = "mql_rereview_filters";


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
    void objectElementMatchesCannotReadOrDeleteScalarElements() {
        String collection = "objects";
        MqlTestTemplate.createCollection( collection, NAMESPACE );
        execute( collection, """
                insertMany([
                    {_id:"scalar",a:[1]},
                    {_id:"matching",a:[{x:2}]},
                    {_id:"kept",a:[{x:1}]}
                ])
                """ );

        String data = new PolyDocument( PolyString.of( "x" ), PolyInteger.of( 2 ) ).toTypedJson();
        BsonDocument encoded = new BsonDocument( "_id", new BsonString( "encoded" ) )
                .append( "a", new BsonArray( List.of( new BsonString( data ) ) ) );
        execute( collection, "insertOne(" + encoded.toJson() + ")" );

        assertIds( collection, "{a:{$elemMatch:{x:2}}}", "matching" );
        assertIds( collection, "{a:{$elemMatch:{x:{$ne:1}}}}", "matching" );
        assertIds( collection, "{a:{$elemMatch:{x:null}}}" );
        assertIds( collection, "{a:{$elemMatch:{$eq:1}}}", "scalar" );
        assertEquals( List.of( "1" ), Arrays.asList( execute( collection, "deleteMany({a:{$elemMatch:{x:{$ne:1}}}})" ).getData() ) );
        assertIds( collection, "{}", "encoded", "kept", "scalar" );
    }


    @Test
    void objectElementMatchesCanAddressNestedArraysAsNumericFields() {
        String collection = "array_elements";
        MqlTestTemplate.createCollection( collection, NAMESPACE );
        execute( collection, "insertMany([{_id:'array',a:[[1]]},{_id:'object',a:[{x:1}]},{_id:'scalar',a:[1]}])" );
        assertIds( collection, "{a:{$elemMatch:{'0':1}}}", "array" );
        assertIds( collection, "{a:{$elemMatch:{}}}", "array", "object" );
    }


    @Test
    void resolvesBothMeaningsOfANumericArrayPath() {
        String collection = "numeric_paths";
        MqlTestTemplate.createCollection( collection, NAMESPACE );
        execute( collection, """
                insertMany([
                    {_id:"offset",a:[{x:3}]},
                    {_id:"named",a:[{"0":{x:3}}]},
                    {_id:"no_path",a:[{x:2}]},
                    {_id:"nested_array",a:[[1]]}
                ])
                """ );
        assertIds( collection, "{'a.0.x':3}", "named", "offset" );
        assertIds( collection, "{'a.0.x':{$exists:true}}", "named", "no_path", "offset" );
        assertIds( collection, "{'a.0':[1]}", "nested_array" );
        assertIds( collection, "{'a.0':1}" );
    }


    @Test
    void regexExtendedModePreservesClassLiteralsAndUsesLfForLineBoundaries() {
        String collection = "regex_options";
        MqlTestTemplate.createCollection( collection, NAMESPACE );
        execute( collection, """
                insertMany([
                    {_id:"hash",text:"#"},
                    {_id:"space",text:" "},
                    {_id:"cr",text:"a\\rb"},
                    {_id:"lf",text:"a\\nb"},
                    {_id:"plain",text:"ab"},
                    {_id:"spaced",text:"a b"}
                ])
                """ );
        assertIds( collection, "{text:{$regex:'^[# ]$',$options:'x'}}", "hash", "space" );
        assertIds( collection, "{text:{$regex:'(?x)^[# ]$'}}", "hash", "space" );
        assertIds( collection, "{text:{$regex:'(?-x)^a b$',$options:'x'}}", "spaced" );
        assertIds( collection, "{text:{$regex:'^ a # comment\\n b $',$options:'x'}}", "plain" );
        assertIds( collection, "{text:{$regex:'^a.b$'}}", "cr", "spaced" );
        assertIds( collection, "{text:{$regex:'^a.b$',$options:'s'}}", "cr", "lf", "spaced" );
    }


    @Test
    void rejectsAllInvalidBsonTypeCodesBeforeItCanMatch() {
        String collection = "type_codes";
        MqlTestTemplate.createCollection( collection, NAMESPACE );
        execute( collection, "insertOne({_id:'item',text:'value'})" );
        assertIds( collection, "{text:{$type:[2,10]}}", "item" );
        for ( String query : List.of( "{text:{$type:[2,999]}}", "{text:{$type:[2,2.5]}}", "{text:{$type:[2,99]}}" ) ) {
            RuntimeException error = assertThrows( RuntimeException.class, () -> execute( collection, "find(" + query + ")" ) );
            assertTrue( error.getMessage().contains( "Invalid BSON type code" ) );
        }
    }


    private static void assertIds( String collection, String query, String... ids ) {
        DocResult result = execute( collection, "find(" + query + ",{_id:1})" );
        List<String> actual = Arrays.stream( result.getData() )
                .map( row -> JsonParser.parseString( row ).getAsJsonObject().get( "_id" ).getAsString() )
                .sorted()
                .toList();
        assertEquals( List.of( ids ), actual );
    }


    private static DocResult execute( String collection, String statement ) {
        return MongoConnection.executeGetResponse( "db." + collection + "." + statement, NAMESPACE );
    }

}

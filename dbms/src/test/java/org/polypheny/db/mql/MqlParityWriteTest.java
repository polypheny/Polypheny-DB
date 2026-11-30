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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.google.gson.JsonParser;
import java.util.List;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.webui.models.results.DocResult;


@Tag("adapter")
public class MqlParityWriteTest extends MqlTestTemplate {

    @Test
    public void updateOneWithOrWithoutFilterAffectsOneDocument() {
        insertMany( List.of( "{_id:'a',group:1}", "{_id:'b',group:1}" ) );

        assertEquals( 1, execute( "db.test.updateOne({group:1},{$set:{filtered:true}})" ).getAffectedTuples() );
        assertEquals( 1, find( "{filtered:true}", "{}" ).getData().length );

        assertEquals( 1, execute( "db.test.updateOne({},{$set:{unfiltered:true}})" ).getAffectedTuples() );
        assertEquals( 1, find( "{unfiltered:true}", "{}" ).getData().length );
    }


    @Test
    public void updatesMultipleFieldsAndPreservesNestedSiblings() {
        insertMany( List.of( "{_id:'a',nested:{keep:1,replace:0}}", "{_id:'b',nested:{keep:9}}" ) );

        DocResult update = execute( "db.test.updateMany({},{$set:{'nested.replace':2,'newBranch.field':3,independent:4}})" );

        assertEquals( 2, update.getAffectedTuples() );
        assertArrayEquals( new String[]{ "2" }, update.getData() );
        assertEquals(
                BsonDocument.parse( "{_id:'a',nested:{keep:1,replace:2},newBranch:{field:3},independent:4}" ),
                findOne( "{_id:'a'}", "{}" ) );
        assertEquals(
                BsonDocument.parse( "{_id:'b',nested:{keep:9,replace:2},newBranch:{field:3},independent:4}" ),
                findOne( "{_id:'b'}", "{}" ) );
    }


    @Test
    public void setsProjectsAndUpdatesEscapedFieldNames() {
        String field = "a\"-b";
        BsonDocument document = new BsonDocument( "_id", new BsonString( "a" ) )
                .append( field, new BsonString( "\"" ) );
        insert( document.toJson() );

        BsonDocument projection = new BsonDocument( field, new BsonInt32( 1 ) );
        assertEquals( document, findOne( "{_id:'a'}", projection.toJson() ) );

        BsonDocument update = new BsonDocument( "$set", new BsonDocument( field, new BsonString( "$a-b" ) ) );
        assertEquals( 1, execute( "db.test.updateMany({_id:'a'},%s)".formatted( update.toJson() ) ).getAffectedTuples() );
        document.put( field, new BsonString( "$a-b" ) );
        assertEquals( document, findOne( "{_id:'a'}", projection.toJson() ) );
        assertEquals(
                new BsonDocument( field, new BsonString( "$a-b" ) ),
                findOne( "{_id:'a'}", projection.append( "_id", new BsonInt32( 0 ) ).toJson() ) );
        assertEquals( 1, execute( "db.test.updateMany({_id:'a'},%s)".formatted( update.toJson() ) ).getAffectedTuples() );
    }


    @Test
    public void removesAndRenamesIndependentPaths() {
        insert( "{_id:'a',left:{old:null,drop:0,keep:1},right:{old:2,drop:0},unaffected:3,top:4}" );

        execute( """
                db.test.updateMany({_id:'a'},{
                  $set:{added:5},
                  $rename:{'left.old':'left.new','right.old':'renamed','missing':'unaffected'},
                  $unset:{'left.drop':1,'right.drop':1,top:1}
                })
                """ );

        assertEquals(
                BsonDocument.parse( "{_id:'a',left:{new:null,keep:1},right:{},unaffected:3,added:5,renamed:2}" ),
                findOne( "{_id:'a'}", "{}" ) );
    }


    @Test
    public void arithmeticPreservesExactAndApproximateResults() {
        insertMany( List.of( "{_id:'overflow',n:9223372036854775807}", "{_id:'product',n:1000000000}", "{_id:'double',n:0.1}" ) );

        execute( "db.test.updateOne({_id:'overflow'},{$inc:{n:1}})" );
        execute( "db.test.updateOne({_id:'product'},{$mul:{n:3}})" );
        execute( "db.test.updateOne({_id:'double'},{$inc:{n:0.2}})" );

        assertEquals( "9223372036854775808", storedNumber( "overflow" ) );
        assertEquals( "3000000000", storedNumber( "product" ) );
        assertEquals( "0.30000000000000004", storedNumber( "double" ) );
    }


    @Test
    public void addToSetInitializesMissingArrayAndKeepsOrder() {
        insertMany( List.of( "{_id:'miss'}", "{_id:'existing',items:[4,1]}" ) );

        execute( "db.test.updateMany({},{$addToSet:{items:3}})" );
        execute( "db.test.updateMany({},{$addToSet:{items:3}})" );
        assertEquals( BsonDocument.parse( "{_id:'miss',items:[3]}" ), findOne( "{_id:'miss'}", "{}" ) );
        assertEquals( BsonDocument.parse( "{_id:'existing',items:[4,1,3]}" ), findOne( "{_id:'existing'}", "{}" ) );
    }


    private String storedNumber( String id ) {
        DocResult result = find( "{_id:'%s'}".formatted( id ), "{}" );
        assertEquals( 1, result.getData().length );
        return JsonParser.parseString( result.getData()[0] ).getAsJsonObject().get( "n" ).getAsString();
    }


    private BsonDocument findOne( String filter, String projection ) {
        DocResult result = find( filter, projection );
        assertEquals( 1, result.getData().length );
        return BsonDocument.parse( result.getData()[0] );
    }

}

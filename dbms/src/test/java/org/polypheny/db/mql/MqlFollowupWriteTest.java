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

import java.util.Arrays;
import java.util.List;
import org.bson.BsonDocument;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.webui.models.results.DocResult;

@Tag("adapter")
public class MqlFollowupWriteTest extends MqlTestTemplate {

    @Test
    void rejectsChangesToThePrimaryKeyBeforeSelectingTheWrongDocument() {
        insertMany( List.of( "{_id:'a',n:17}", "{_id:'b',n:21}" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$set:{_id:'b',n:999}})" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$unset:{'_id.x':1}})" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$rename:{n:'_id'}})" ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:'a',n:17}" ), BsonDocument.parse( "{_id:'b',n:21}" ) ),
                documents( execute( "db.test.aggregate([{$sort:{_id:1}}])" ) ) );
    }


    @Test
    void dropsOnlyAnExactCollectionName() {
        execute( "db.createCollection('axb')" );
        try {
            execute( "db.axb.insert({_id:'keep',n:1})" );
            execute( "db.getCollection('a_b').drop()" );
            assertEquals( List.of( BsonDocument.parse( "{_id:'keep',n:1}" ) ), documents( execute( "db.axb.find({})" ) ) );
        } finally {
            execute( "db.axb.drop()" );
        }
    }


    @Test
    void rejectsCursorLimitsOnWritesAndHonorsLegacyMultiOptions() {
        insertMany( List.of( "{_id:'a',n:1}", "{_id:'b',n:1}", "{_id:'c',n:1}" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.deleteMany({}).limit(1);" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.drop().limit(1);" ) );
        assertEquals( 3, execute( "db.test.find({})" ).getAffectedTuples() );
        assertEquals( 1, execute( "db.test.update({n:1},{$set:{n:2}})" ).getAffectedTuples() );
        assertEquals( 1, execute( "db.test.update({n:1},{$set:{n:2}},{multi:false})" ).getAffectedTuples() );
        assertEquals( 1, execute( "db.test.update({n:1},{$set:{n:2}},{multi:true})" ).getAffectedTuples() );
        assertEquals( 3, execute( "db.test.update({n:2},{$set:{n:3}},{multi:true})" ).getAffectedTuples() );
    }


    @Test
    void returnsTheSortedDeletedDocumentWithItsProjection() {
        insertMany( List.of( "{_id:'a',n:1,tag:'keep'}", "{_id:'b',n:2,tag:'return'}" ) );

        assertEquals( List.of( BsonDocument.parse( "{tag:'return'}" ) ), documents(
                execute( "db.test.findOneAndDelete({n:{$gte:1}},{sort:{n:-1},projection:{_id:0,tag:1}})" ) ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:'a',n:1,tag:'keep'}" ) ), documents( execute( "db.test.find({})" ) ) );
        assertEquals( List.of(), documents( execute( "db.test.findOneAndDelete({_id:'missing'})" ) ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:'a',n:1,tag:'keep'}" ) ), documents(
                execute( "db.test.findOneAndDelete({_id:'a'})" ) ) );
    }


    @Test
    void rejectsNumericDuplicateIdsAtomicallyAndAllowsNullIds() {
        assertThrows( RuntimeException.class, () -> execute( "db.test.insertMany([{_id:1},{_id:1.0}])" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.insert({_id:[1,2]})" ) );
        assertEquals( 0, execute( "db.test.find({})" ).getAffectedTuples() );
        assertEquals( 1, execute( "db.test.insert({_id:null,x:1})" ).getAffectedTuples() );
        assertThrows( RuntimeException.class, () -> execute( "db.test.insert({_id:null,x:2})" ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:null,x:1}" ) ), documents( execute( "db.test.find({})" ) ) );
    }


    @Test
    void distinguishesDocumentIdsByFieldOrder() {
        assertEquals( 2, execute( "db.test.insertMany([{_id:{x:1,y:2},v:'first'},{_id:{y:2,x:1},v:'second'}])" ).getAffectedTuples() );
        assertThrows( RuntimeException.class, () -> execute( "db.test.insert({_id:{y:2,x:1},v:'duplicate'})" ) );
        assertEquals( 2, execute( "db.test.find({})" ).getAffectedTuples() );
    }


    @Test
    void updatesIndexedArrayFieldsWithLiteralAndComputedModifiers() {
        insert( "{_id:'a',arr:[{x:1},{x:2}],n:10}" );
        execute( "db.test.updateOne({_id:'a'},{$set:{'arr.0.x':9}})" );
        execute( "db.test.updateOne({_id:'a'},{$inc:{n:1},$set:{'arr.1.x':8}})" );
        execute( "db.test.updateOne({_id:'a'},{$inc:{n:1},$unset:{'arr.0.x':1}})" );
        assertEquals( BsonDocument.parse( "{_id:'a',arr:[{},{x:8}],n:12}" ), documents( execute( "db.test.find({})" ) ).get( 0 ) );
    }


    @Test
    void addsEachArrayValueAndUsesBsonOrderingInUpdateModifiers() {
        insert( "{_id:'a',items:[1],n:9,m:'a',nil:null}" );
        execute( "db.test.updateOne({_id:'a'},{$addToSet:{items:{$each:[2,3,2]}}})" );
        execute( "db.test.updateOne({_id:'a'},{$inc:{missing:2},$addToSet:{items:{$each:[3,4]}},$min:{n:2,m:7},$max:{flag:true}})" );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$inc:{nil:1}})" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$set:{items:[4],'items.0':5}})" ) );
        assertEquals( BsonDocument.parse( "{_id:'a',items:[1,2,3,4],n:2,m:7,nil:null,missing:2,flag:true}" ),
                documents( execute( "db.test.find({})" ) ).get( 0 ) );
    }


    @Test
    void countDocumentsAppliesSkipBeforeLimit() {
        insertMany( List.of( "{_id:'a',n:1}", "{_id:'b',n:2}", "{_id:'c',n:2}" ) );
        assertEquals( 1, documents( execute( "db.test.countDocuments({n:2},{skip:1,limit:1})" ) ).get( 0 ).getNumber( "count" ).intValue() );
    }


    @Test
    void updatePipelineAppliesStagesAndReportsMatches() {
        insertMany( List.of( "{_id:'a',n:1,old:true}", "{_id:'b',n:2,old:true}" ) );
        assertEquals( 2, execute( "db.test.updateMany({},[{$set:{next:{$add:['$n',2]}}},{$set:{n:'$next'}},{$unset:['next','old']}])" ).getAffectedTuples() );
        assertEquals( 0, execute( "db.test.updateOne({_id:'missing'},[{$set:{n:99}}])" ).getAffectedTuples() );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateMany({},[{$unset:'_id'}])" ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:'a',n:3}" ), BsonDocument.parse( "{_id:'b',n:4}" ) ),
                documents( execute( "db.test.aggregate([{$sort:{_id:1}}])" ) ) );
    }


    private static List<BsonDocument> documents( DocResult result ) {
        return Arrays.stream( result.getData() ).map( BsonDocument::parse ).toList();
    }

}

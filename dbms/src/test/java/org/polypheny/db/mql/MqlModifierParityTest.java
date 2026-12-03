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

import java.util.List;
import org.bson.BsonDocument;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("adapter")
public class MqlModifierParityTest extends MqlTestTemplate {

    @Test
    void emptyEachValidatesTheTargetBeforeApplyingOtherModifiers() {
        insertMany( List.of( "{_id:'invalid',a:[null],n:1}", "{_id:'valid',a:[[]],n:1}" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'invalid'},{$addToSet:{'a.0':{$each:[]}},$inc:{n:1}})" ) );
        assertEquals( 1, execute( "db.test.updateOne({_id:'valid'},{$addToSet:{'a.0':{$each:[]}},$inc:{n:1}})" ).getAffectedTuples() );
        assertEquals( BsonDocument.parse( "{_id:'invalid',a:[null],n:1}" ), find( "invalid" ) );
        assertEquals( BsonDocument.parse( "{_id:'valid',a:[[]],n:2}" ), find( "valid" ) );
    }


    @Test
    void renameRejectsAnArraySourceAndLeavesTheDocumentUnchanged() {
        insert( "{_id:'a',items:[{x:1}],n:1}" );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$rename:{'items.0.x':'y'}})" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$inc:{n:1},$rename:{'items.0.x':'y'}})" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$rename:{'items.x':'y'}})" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$inc:{n:1},$rename:{'items.x':'y'}})" ) );
        assertEquals( BsonDocument.parse( "{_id:'a',items:[{x:1}],n:1}" ), find( "a" ) );
    }


    @Test
    void setUpdatesEveryArrayPositionAndSupportsNestedArrays() {
        insert( "{_id:'a',items:[{qty:1},{qty:2}],matrix:[[1,2],[],[3]],n:1}" );
        assertEquals( 1, execute( "db.test.updateOne({_id:'a'},{$set:{'items.$[].qty':9}})" ).getAffectedTuples() );
        assertEquals( 1, execute( "db.test.updateOne({_id:'a'},{$inc:{n:1},$set:{'matrix.$[].$[]':8}})" ).getAffectedTuples() );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$set:{'n.$[]':0}})" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$set:{'missing.$[]':0}})" ) );
        assertEquals( BsonDocument.parse( "{_id:'a',items:[{qty:9},{qty:9}],matrix:[[8,8],[],[8]],n:2}" ), find( "a" ) );
    }


    @Test
    void currentDateStoresDistinctBsonTemporalTypes() {
        insert( "{_id:'a',n:1}" );
        long before = System.currentTimeMillis();
        assertEquals( 1, execute( "db.test.updateOne({_id:'a'},{$currentDate:{d:true,ts:{$type:'timestamp'}},$inc:{n:1}})" ).getAffectedTuples() );
        long after = System.currentTimeMillis();
        BsonDocument document = find( "a" );
        assertTrue( document.get( "d" ).isDateTime() );
        assertTrue( document.get( "ts" ).isTimestamp() );
        assertTrue( document.getDateTime( "d" ).getValue() >= before && document.getDateTime( "d" ).getValue() <= after );
        assertEquals( 1, execute( "db.test.find({d:{$type:'date'},ts:{$type:'timestamp'}})" ).getAffectedTuples() );
        assertEquals( 0, execute( "db.test.find({d:{$type:'string'}})" ).getAffectedTuples() );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$currentDate:{d:false}})" ) );
    }


    @Test
    void persistsAndComparesExtendedJsonTemporalValues() {
        String date = "{$date:{$numberLong:'1700000000123'}}";
        String timestamp = "{$timestamp:{t:1700000000,i:2}}";
        insert( "{_id:'a',d:" + date + ",ts:" + timestamp + "}" );
        assertEquals( BsonDocument.parse( "{_id:'a',d:" + date + ",ts:" + timestamp + "}" ), find( "a" ) );
        assertEquals( 1, execute( "db.test.find({d:" + date + ",ts:" + timestamp + "})" ).getAffectedTuples() );
        BsonDocument addition = BsonDocument.parse( execute( "db.test.aggregate([{$project:{_id:0,next:{$add:['$d',2]}}}])" ).getData()[0] );
        assertEquals( 1700000000125L, addition.getDateTime( "next" ).getValue() );
    }


    @Test
    void rejectsUnsupportedUpdateCollationRatherThanIgnoringIt() {
        insert( "{_id:'a',name:'Ada',n:1}" );
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({name:'ada'},{$set:{n:2}},{collation:{locale:'en',strength:2}})" ) );
        assertEquals( 1, execute( "db.test.updateOne({name:'Ada'},{$set:{n:3}},{collation:{locale:'simple'}})" ).getAffectedTuples() );
        assertEquals( BsonDocument.parse( "{_id:'a',name:'Ada',n:3}" ), find( "a" ) );
    }


    private static BsonDocument find( String id ) {
        return BsonDocument.parse( execute( "db.test.find({_id:'" + id + "'})" ).getData()[0] );
    }

}

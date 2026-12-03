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
public class MqlCommandValidationTest extends MqlTestTemplate {

    @Test
    void cursorMethodsSortBeforeProjectionAndAcceptSignedLimits() {
        insertMany( List.of( "{_id:'a',n:1,tag:'a' }", "{_id:'b',n:2,tag:').limit(7);'}", "{_id:'c',n:3,tag:'c'}" ) );
        assertEquals( 1, execute( "db.test.find({}).limit(-1)" ).getAffectedTuples() );
        assertEquals( 1, execute( "db.test.find({}).limit (1)" ).getAffectedTuples() );
        assertEquals( "c", BsonDocument.parse( execute( "db.test.find({}, {n:0}).limit(1).sort({n:-1})" ).getData()[0] ).getString( "_id" ).getValue() );
        assertEquals( "b", BsonDocument.parse( execute( "db.test.find({tag:').limit(7);'}).sort({_id:1}).limit(-1);" ).getData()[0] ).getString( "_id" ).getValue() );
    }

    @Test
    void rejectsExtraFindArgumentsInsteadOfDiscardingTheFilter() {
        insert( "{_id:'a',n:2,other:7}" );
        assertThrows( RuntimeException.class, () -> execute( "db.test.find({n:999},{n:1},{})" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.findOne({n:999},{n:1},{})" ) );
        assertEquals( List.of( BsonDocument.parse( "{n:2}" ) ), documents( execute( "db.test.find({n:2},{_id:0,n:1})" ) ) );
    }


    @Test
    void rejectsInvalidSortOptionsBeforeDeletingAnything() {
        insertMany( List.of( "{_id:'a',n:1}", "{_id:'b',n:2}" ) );
        for ( String sort : List.of( "{n:0}", "{n:2}", "{n:1.5}", "'invalid'" ) ) {
            assertThrows( RuntimeException.class, () -> execute( "db.test.findOneAndDelete({},{sort:" + sort + "})" ) );
        }
        assertThrows( RuntimeException.class, () -> execute( "db.test.aggregate([{$sort:{n:0}}])" ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:'a',n:1}" ), BsonDocument.parse( "{_id:'b',n:2}" ) ),
                documents( execute( "db.test.aggregate([{$sort:{n:1}}])" ) ) );
    }


    @Test
    void validatesPageBoundsAndKeepsTheFullIntegerRange() {
        insertMany( List.of( "{_id:'a',n:1}", "{_id:'b',n:2}" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.aggregate([{$limit:0}])" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.aggregate([{$limit:1.5}])" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.test.aggregate([{$skip:1.5}])" ) );
        assertEquals( 0, execute( "db.test.aggregate([{$sort:{n:1}},{$skip:4294967297}])" ).getAffectedTuples() );
        assertEquals( 2, execute( "db.test.aggregate([{$skip:0},{$limit:4294967297}])" ).getAffectedTuples() );
        assertEquals( 0, documents( execute( "db.test.countDocuments({},{skip:4294967297})" ) ).get( 0 ).getNumber( "count" ).longValue() );
    }


    @Test
    void autoCreatesEveryNewCollectionOnceInAMultiStatementRequest() {
        try {
            execute( """
                    db.auto_first.insert({_id:'a',n:1});
                    db.getCollection('auto_second').insert({_id:'b',n:2});
                    db.auto_first.insert({_id:'c',n:3});
                    """ );
            assertEquals( List.of( BsonDocument.parse( "{_id:'a',n:1}" ), BsonDocument.parse( "{_id:'c',n:3}" ) ),
                    documents( execute( "db.auto_first.aggregate([{$sort:{n:1}}])" ) ) );
            assertEquals( List.of( BsonDocument.parse( "{_id:'b',n:2}" ) ), documents( execute( "db.auto_second.find({})" ) ) );
        } finally {
            execute( "db.auto_first.drop()" );
            execute( "db.auto_second.drop()" );
        }
    }


    private static List<BsonDocument> documents( DocResult result ) {
        return Arrays.stream( result.getData() ).map( BsonDocument::parse ).toList();
    }

}

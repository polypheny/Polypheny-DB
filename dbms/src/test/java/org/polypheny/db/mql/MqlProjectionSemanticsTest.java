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

import org.bson.BsonDocument;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.webui.models.results.DocResult;

@Tag("adapter")
class MqlProjectionSemanticsTest {

    private static final String NAMESPACE = "mql_projection_semantics";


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
    void nestedAddFieldsAndUpdateSetPreserveSiblings() {
        execute( "db.profiles.insertOne({_id:'profile',profile:{name:'Ada',location:{city:'Paris',country:'FR'}}})" );
        String assignments = "{profile:{location:{city:'Berlin'}},'profile.zip':10115}";
        String expected = "{_id:'profile',profile:{name:'Ada',location:{city:'Berlin',country:'FR'},zip:10115}}";
        assertDocument( expected, "db.profiles.aggregate([{$addFields:" + assignments + "}])" );
        assertEquals( 1, execute( "db.profiles.updateOne({_id:'profile'},[{$set:" + assignments + "}])" ).getAffectedTuples() );
        assertDocument( expected, "db.profiles.find({_id:'profile'})" );

        assertThrows( RuntimeException.class,
                () -> execute( "db.profiles.updateOne({_id:'profile'},[{$set:{profile:{name:'new'},'profile.name':'conflict'}}])" ) );
        assertThrows( RuntimeException.class,
                () -> execute( "db.profiles.updateOne({_id:'profile'},[{$set:{_id:{nested:'invalid'}}}])" ) );
        assertDocument( expected, "db.profiles.find({_id:'profile'})" );

        execute( "db.profiles.updateOne({_id:'profile'},[{$set:{profile:{$literal:{city:'Berlin'}}}}])" );
        assertDocument( "{_id:'profile',profile:{city:'Berlin'}}", "db.profiles.find({_id:'profile'})" );
    }


    @Test
    void exclusionTraversesArraysForReadsAndUpdatePipelines() {
        String original = "{_id:'array',items:[{x:1,y:2},{x:3},0,[{x:4,y:5}],null]}";
        String projected = "{_id:'array',items:[{y:2},{},0,[{y:5}],null]}";
        execute( "db.arrays.insertOne(" + original + ")" );

        assertDocument( projected, "db.arrays.find({}, {'items.x':false})" );
        assertDocument( projected, "db.arrays.aggregate([{$unset:'items.x'}])" );
        assertDocument( original, "db.arrays.find({})" );

        execute( "db.arrays.updateOne({_id:'array'},{$unset:{'items.x':1}})" );
        assertDocument( original, "db.arrays.find({})" );

        assertEquals( 1, execute( "db.arrays.updateOne({_id:'array'},[{$unset:'items.x'}])" ).getAffectedTuples() );
        assertDocument( projected, "db.arrays.find({})" );
    }


    @Test
    void comparisonsAndBooleanProjectionFlagsWorkInQueriesAndUpdates() {
        execute( "db.comparisons.insertOne({_id:'one',n:3,tag:'$gift'})" );
        assertDocument( "{n:3}", "db.comparisons.find({}, {_id:false,n:true})" );
        assertDocument( "{n:3,greater:true}",
                "db.comparisons.aggregate([{$project:{_id:false,n:true,greater:{$gt:['$n',2]}}}])" );
        assertDocument( "{great:true}",
                "db.comparisons.aggregate([{$match:{_id:'one'}},{$project:{_id:0,great:{$gt:['$n',2]}}}])" );

        String expressions = """
                { greater:{$gt:['$n',2]}, equal:{$eq:['$tag',{$literal:'$gift'}]},
                  less:{$lt:['$n',3]}, unequal:{$ne:['$n',3]},
                  atMost:{$lte:['$n',3]}, atLeast:{$gte:['$n',3]} }
                """;
        String expected = "{_id:'one',n:3,tag:'$gift',greater:true,equal:true,less:false,unequal:false,atMost:true,atLeast:true}";
        assertDocument( expected, "db.comparisons.aggregate([{$addFields:" + expressions + "}])" );
        assertEquals( 1, execute( "db.comparisons.updateOne({},[{$set:" + expressions + "}])" ).getAffectedTuples() );
        assertDocument( expected, "db.comparisons.find({})" );
    }


    private static DocResult execute( String query ) {
        return MqlTestTemplate.execute( query, NAMESPACE );
    }


    private static void assertDocument( String expected, String query ) {
        String[] documents = execute( query ).getData();
        assertEquals( 1, documents.length, query );
        assertEquals( BsonDocument.parse( expected ), BsonDocument.parse( documents[0] ), query );
    }

}

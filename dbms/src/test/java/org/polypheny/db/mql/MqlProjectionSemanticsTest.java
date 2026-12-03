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

import java.util.List;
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


    @Test
    void findSlicesPreserveTheProjectionModeAndLeaveNonArraysUntouched() {
        execute( "db.slices.insertMany([{_id:'array',arr:[1,2,3],keep:7,omit:8},{_id:'scalar',arr:6,keep:9},{_id:'missing',keep:9}])" );

        assertDocument( "{_id:'array',arr:[1,2],keep:7,omit:8}", "db.slices.find({_id:'array'},{arr:{$slice:2}})" );
        assertDocument( "{_id:'array',arr:[2,3],keep:7,omit:8}", "db.slices.find({_id:'array'},{arr:{$slice:-2}})" );
        assertDocument( "{arr:[2],keep:7}", "db.slices.find({_id:'array'},{arr:{$slice:[-2,1]},_id:0,omit:0})" );
        assertDocument( "{arr:[1,2],keep:7}", "db.slices.find({_id:'array'},{arr:{$slice:[-10,2]},_id:0,keep:1})" );
        assertDocument( "{_id:'array',arr:[]}", "db.slices.find({_id:'array'},{arr:{$slice:0},_id:1})" );
        assertDocument( "{_id:'array',arr:[1,2],keep:7}", "db.slices.find({_id:'array'},{arr:{$slice:2},_id:1,omit:0})" );
        assertDocument( "{_id:'scalar',arr:6,keep:9}", "db.slices.find({_id:'scalar'},{arr:{$slice:2}})" );
        assertDocument( "{_id:'missing',keep:9}", "db.slices.find({_id:'missing'},{arr:{$slice:2}})" );
        assertThrows( RuntimeException.class, () -> execute( "db.slices.find({_id:'array'},{arr:{$slice:[0,0]}})" ) );

        execute( "db.slices.insertOne({_id:'nested',groups:[{scores:[1,2],name:'first'},{scores:[3,4],name:'second'}]})" );
        assertDocument( "{_id:'nested',groups:[{scores:[1],name:'first'},{scores:[3],name:'second'}]}",
                "db.slices.find({_id:'nested'},{'groups.scores':{$slice:1}})" );
        assertDocument( "{_id:'nested',groups:[{scores:[2]},{scores:[4]}]}",
                "db.slices.find({_id:'nested'},{'groups.scores':{$slice:-1},_id:1})" );
    }


    @Test
    void aggregationSliceUsesExpressionOperands() {
        execute( "db.sliceExpressions.insertOne({_id:'array',arr:[1,2,3],size:2})" );
        assertDocument( "{tail:[2,3],middle:[2],absent:null,all:[1,2,3],empty:[]}",
                """
                db.sliceExpressions.aggregate([{$project:{_id:0,
                    tail:{$slice:['$arr',-2]}, middle:{$slice:['$arr',-2,1]},
                    absent:{$slice:['$absent','$size']}, all:{$slice:['$arr',-10]}, empty:{$slice:['$arr',0]}}}])
                """ );
        assertThrows( RuntimeException.class,
                () -> execute( "db.sliceExpressions.aggregate([{$project:{v:{$slice:['$arr',0,-2]}}}])" ) );
    }


    @Test
    void inclusionKeepsSourceFieldOrderThroughNestedArrays() {
        execute( "db.includedItems.insertOne({_id:'one',items:[0,[{z:1,omit:2,a:3}],null]})" );
        String[] documents = execute( "db.includedItems.find({},{_id:0,'items.a':1,'items.z':1})" ).getData();
        assertEquals( 1, documents.length );
        BsonDocument projected = BsonDocument.parse( documents[0] );
        assertEquals( BsonDocument.parse( "{items:[[{z:1,a:3}]]}" ), projected );
        assertEquals( List.of( "z", "a" ), List.copyOf( projected.getArray( "items" ).get( 0 ).asArray().get( 0 ).asDocument().keySet() ) );
    }


    @Test
    void projectionsValidatePathsAndHonorExplicitIdAndDecimalFlags() {
        execute( "db.projectionPaths.insertOne({_id:'a',obj:{one:1,two:2},keep:7,omit:8})" );
        assertThrows( RuntimeException.class, () -> execute( "db.projectionPaths.aggregate([{$project:{}}])" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.projectionPaths.aggregate([{$project:{obj:1,'obj.one':1}}])" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.projectionPaths.aggregate([{$project:{obj:{one:1},'obj.one':1}}])" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.projectionPaths.find({},{'obj.':0})" ) );
        assertDocument( "{_id:'a',obj:{one:1}}", "db.projectionPaths.aggregate([{$project:{obj:{one:1}}}])" );
        assertDocument( "{_id:'a',obj:{one:1,two:2},keep:7}", "db.projectionPaths.find({},{_id:true,omit:false})" );
        assertDocument( "{_id:'a',keep:7}", "db.projectionPaths.find({},{keep:{$numberDecimal:'1E-6176'}})" );
    }


    @Test
    void addFieldsMaterializesDottedParentsAndAcceptsEmptyObjects() {
        execute( "db.addFieldsParents.insertOne({_id:'a',x:9,items:[2,{keep:7}],obj:{keep:1,nested:{old:2}}})" );
        String assignments = "{'x.y':'$missing','absent.child':'$missing','items.child':'$missing',obj:{nested:{}}}";
        String expected = "{_id:'a',x:{},items:[{},{keep:7}],obj:{keep:1,nested:{}},absent:{}}";
        assertDocument( expected, "db.addFieldsParents.aggregate([{$addFields:" + assignments + "}])" );
        assertEquals( 1, execute( "db.addFieldsParents.updateOne({},[{$set:" + assignments + "}])" ).getAffectedTuples() );
        assertDocument( expected, "db.addFieldsParents.find({})" );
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

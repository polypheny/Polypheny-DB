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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;


@Tag("adapter")
class MqlParitySortAggregateTest {

    private static final String NAMESPACE = "mql_sort_aggregate_parity";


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
    void sortsByDottedPathAndAllRequestedDirections() {
        MqlTestTemplate.createCollection( "compound", NAMESPACE );
        execute( """
                db.compound.insertMany([
                  {_id:'a', rank:1, value:3, nested:{value:1}},
                  {_id:'b', rank:2, value:1, nested:{value:3}},
                  {_id:'c', rank:2, value:2, nested:{value:2}},
                  {_id:'d', rank:1, value:4, nested:{value:0}}
                ])
                """ );

        assertIds( List.of( "d", "a", "c", "b" ), "db.compound.aggregate([{$sort:{'nested.value':1}}])" );
        assertIds( List.of( "c", "b", "d", "a" ), "db.compound.aggregate([{$sort:{rank:-1,'nested.value':1}}])" );
        assertIds( List.of( "b", "d" ), "db.compound.aggregate([{$sort:{rank:-1,'nested.value':1}},{$skip:1},{$limit:2}])" );
    }


    @Test
    void sortsMixedBsonTypesUsingArrayExtrema() {
        MqlTestTemplate.createCollection( "mixed", NAMESPACE );
        execute( """
                db.mixed.insertMany([
                  {_id:'string', n:'2'},
                  {_id:'one', n:1},
                  {_id:'null', n:null},
                  {_id:'array', n:[3,0]},
                  {_id:'bool', n:true},
                  {_id:'missing'},
                  {_id:'two', n:2},
                  {_id:'empty', n:[]}
                ])
                """ );

        assertIds( List.of( "empty", "missing", "null", "array", "one", "two", "string", "bool" ),
                "db.mixed.aggregate([{$sort:{n:1,_id:1}}])" );
        assertIds( List.of( "bool", "string", "array", "two", "one", "missing", "null", "empty" ),
                "db.mixed.aggregate([{$sort:{n:-1,_id:1}}])" );
    }


    @Test
    void sortsDottedArrayPathsByTerminalValues() {
        MqlTestTemplate.createCollection( "arraypaths", NAMESPACE );
        execute( """
                db.arraypaths.insertMany([
                  {_id:'direct',a:{k:0}},
                  {_id:'array',a:[{k:4},{k:-1}]},
                  {_id:'partial',a:[{}, {k:-2}]},
                  {_id:'missing'},
                  {_id:'scalar',a:[5, {k:-3}]},
                  {_id:'nested',a:[[{k:-4}]]},
                  {_id:'terminal',a:[{k:[7,-9]},{k:[4,-7]}]},
                  {_id:'both',a:[{k:[]}, {k:-8}]},
                  {_id:'emptyIntermediate',a:[]},
                  {_id:'emptyTerminal',a:{k:[]}},
                  {_id:'null',a:{k:null}}
                ])
                """ );

        assertIds( List.of( "both", "emptyTerminal", "emptyIntermediate", "missing", "nested", "null", "partial", "scalar", "terminal", "array", "direct" ),
                "db.arraypaths.aggregate([{$sort:{'a.k':1,_id:1}}])" );
        assertIds( List.of( "terminal", "array", "direct", "partial", "scalar", "both", "emptyIntermediate", "missing", "nested", "null", "emptyTerminal" ),
                "db.arraypaths.aggregate([{$sort:{'a.k':-1,_id:1}}])" );
    }


    @Test
    void positionalSortKeepsTheSelectedArrayIntact() {
        MqlTestTemplate.createCollection( "positionalsort", NAMESPACE );
        execute( "db.positionalsort.insertMany([{_id:'A',a:[[9,1]]},{_id:'B',a:[[5,4]]}])" );

        assertIds( List.of( "B", "A" ), "db.positionalsort.aggregate([{$sort:{'a.0':1,_id:1}}])" );
        assertIds( List.of( "A", "B" ), "db.positionalsort.aggregate([{$sort:{'a.0':-1,_id:1}}])" );
    }


    @Test
    void correlatesCompoundSortKeysFromTheSameArrayElement() {
        MqlTestTemplate.createCollection( "correlated", NAMESPACE );
        execute( """
                db.correlated.insertMany([
                  {_id:'a', items:[{x:1,y:100},{x:2,y:0}]},
                  {_id:'b', items:[{x:1,y:1}]}
                ])
                """ );

        assertIds( List.of( "b", "a" ), "db.correlated.aggregate([{$sort:{'items.x':1,'items.y':1}}])" );
        assertIds( List.of( "a", "b" ), "db.correlated.aggregate([{$sort:{'items.x':1,'items.y':-1}}])" );
        assertIds( List.of( "b" ), "db.correlated.aggregate([{$sort:{'items.x':1,'items.y':1}},{$limit:1}])" );
    }


    @Test
    void rejectsSortKeysFromParallelArrays() {
        MqlTestTemplate.createCollection( "parallel", NAMESPACE );
        execute( "db.parallel.insert({_id:'a',x:[1,2],y:[2,3]})" );

        assertThrows( RuntimeException.class, () -> execute( "db.parallel.aggregate([{$sort:{x:1,y:1}}])" ) );
    }


    @Test
    void combinesInclusionAndComputedProjectionPaths() {
        MqlTestTemplate.createCollection( "projects", NAMESPACE );
        execute( "db.projects.insert({_id:'a',a:[{b:2},{b:3},5,[{b:8}]],x:4})" );

        assertEquals( List.of( BsonDocument.parse( "{_id:'a',a:[{b:2},{b:3},[{b:8}]],z:4}" ) ),
                documents( "db.projects.aggregate([{$project:{'a.b':1,z:'$x'}}])" ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:'a',a:[{b:2,c:4},{b:3,c:4},{c:4},[{b:8,c:4}]]}" ) ),
                documents( "db.projects.aggregate([{$project:{'a.b':1,'a.c':'$x'}}])" ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:'a',a:[{b:[2,3]},{b:[2,3]},{b:[2,3]},[{b:[2,3]}]]}" ) ),
                documents( "db.projects.aggregate([{$project:{'a.b':'$a.b'}}])" ) );
        assertEquals( List.of( BsonDocument.parse( "{v:[2,3],missing:{}}" ) ),
                documents( "db.projects.aggregate([{$project:{_id:0,v:'$a.b','missing.field':'$absent'}}])" ) );
    }


    @Test
    void distinguishesCountDocumentsFromEmptyAggregation() {
        MqlTestTemplate.createCollection( "counts", NAMESPACE );
        assertEquals( List.of( BsonDocument.parse( "{count:0}" ) ), documents( "db.counts.countDocuments({})" ) );
        assertEquals( List.of(), documents( "db.counts.aggregate([{$count:'n'}])" ) );
        assertEquals( List.of(), documents( "db.counts.aggregate([{$group:{_id:null,total:{$sum:'$v'}}}])" ) );

        execute( "db.counts.insertMany([{_id:'a',v:2},{_id:'b',v:4}])" );
        assertEquals( List.of( BsonDocument.parse( "{count:2}" ) ), documents( "db.counts.countDocuments({})" ) );
        assertEquals( List.of( BsonDocument.parse( "{n:2}" ) ), documents( "db.counts.aggregate([{$count:'n'}])" ) );

        List<BsonDocument> groups = documents( "db.counts.aggregate([{$group:{_id:null,total:{$sum:'$v'},mean:{$avg:'$v'}}}])" );
        assertEquals( 1, groups.size() );
        BsonDocument group = groups.get( 0 );
        assertEquals( BsonDocument.parse( "{_id:null}" ).get( "_id" ), group.get( "_id" ) );
        assertEquals( 6.0, group.getNumber( "total" ).doubleValue() );
        assertEquals( 3.0, group.getNumber( "mean" ).doubleValue() );
    }


    @Test
    void unwindsArraysWithAnIndexAndRetainsMissingValuesWhenRequested() {
        MqlTestTemplate.createCollection( "elements", NAMESPACE );
        execute( """
                db.elements.insertMany([
                  {_id:'array', nested:{a:[7,5],keep:1}},
                  {_id:'empty', nested:{a:[],keep:2}},
                  {_id:'missing', nested:{keep:3}},
                  {_id:'null', nested:{a:null,keep:4}},
                  {_id:'scalar', nested:{a:9,keep:5}}
                ])
                """ );

        assertIds( List.of( "array", "array", "scalar" ),
                "db.elements.aggregate([{$unwind:'$nested.a'},{$sort:{_id:1,'nested.a':1}}])" );
        assertEquals( List.of(
                        BsonDocument.parse( "{_id:'array',nested:{a:7,keep:1},idx:0}" ),
                        BsonDocument.parse( "{_id:'array',nested:{a:5,keep:1},idx:1}" ),
                        BsonDocument.parse( "{_id:'empty',nested:{keep:2},idx:null}" ),
                        BsonDocument.parse( "{_id:'missing',nested:{keep:3},idx:null}" ),
                        BsonDocument.parse( "{_id:'null',nested:{a:null,keep:4},idx:null}" ),
                        BsonDocument.parse( "{_id:'scalar',nested:{a:9,keep:5},idx:null}" ) ),
                documents( """
                        db.elements.aggregate([
                          {$unwind:{path:'$nested.a',includeArrayIndex:'idx',preserveNullAndEmptyArrays:true}},
                          {$sort:{_id:1,idx:1}}
                        ])
                        """ ) );
    }


    private static void assertIds( List<String> expected, String query ) {
        assertEquals( expected, documents( query ).stream().map( doc -> doc.getString( "_id" ).getValue() ).toList() );
    }


    private static List<BsonDocument> documents( String query ) {
        return Arrays.stream( execute( query ) ).map( BsonDocument::parse ).toList();
    }


    private static String[] execute( String query ) {
        return MqlTestTemplate.execute( query, NAMESPACE ).getData();
    }

}

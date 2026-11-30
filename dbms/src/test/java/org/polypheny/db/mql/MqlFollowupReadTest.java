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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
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
import org.polypheny.db.webui.models.results.DocResult;

@Tag("adapter")
class MqlFollowupReadTest {

    private static final String NAMESPACE = "mql_followup_read";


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
    void arrayElementExpressionsUseNegativeIndicesAndDistinguishMissingFromNull() {
        execute( "db.arrays.insertMany([{_id:'list',a:[2,3],i:-2},{_id:'missing'},{_id:'null',a:null}])" );
        JsonObject list = oneRow( """
                db.arrays.aggregate([{$match:{_id:'list'}},{$project:{
                    _id:0,first:{$arrayElemAt:['$a','$i']},last:{$arrayElemAt:['$a',-1]},
                    out:{$arrayElemAt:['$a',2]},before:{$arrayElemAt:['$a',-3]},
                    expression:{$arrayElemAt:[[1,'$i'],1]}
                }}])
                """ );
        assertEquals( 2, list.get( "first" ).getAsInt() );
        assertEquals( 3, list.get( "last" ).getAsInt() );
        assertEquals( -2, list.get( "expression" ).getAsInt() );
        assertFalse( list.has( "out" ) );
        assertFalse( list.has( "before" ) );

        List<JsonObject> nulls = rows( "db.arrays.aggregate([{$match:{_id:{$in:['missing','null']}}},{$project:{v:{$arrayElemAt:['$a',0]}}}])" );
        assertEquals( 2, nulls.size() );
        assertTrue( nulls.stream().allMatch( row -> row.has( "v" ) && row.get( "v" ).isJsonNull() ) );
        assertRejected( "db.arrays.aggregate([{$project:{v:{$arrayElemAt:['$a']}}}])", "$arrayElemAt requires exactly two operands" );
    }


    @Test
    void invalidTypeSetsAndCountNamesAreRejectedDuringConversion() {
        execute( "db.validation.insertOne({_id:'one',v:1})" );
        assertRejected( "db.validation.find({v:{$type:[]}})", "$type requires at least one BSON type" );
        for ( String name : List.of( "", "a.b", "$total" ) ) {
            assertRejected( "db.validation.aggregate([{$count:'" + name + "'}])", "$count requires a nonempty field name" );
        }
        assertEquals( 1, oneRow( "db.validation.aggregate([{$count:'valid'}])" ).get( "valid" ).getAsInt() );
    }


    @Test
    void cursorLimitZeroKeepsAllResults() {
        execute( "db.limits.insertMany([{_id:'one'},{_id:'two'}])" );
        assertEquals( List.of( "one", "two" ), ids( "db.limits.find({}).limit(0);" ) );
        assertEquals( 1, ids( "db.limits.find({}).limit(1)" ).size() );
    }


    @Test
    void regexCharacterClassesUseLiteralAmpersandsAndRetainOptionsWithOtherPredicates() {
        execute( """
                db.regex.insertMany([
                    {_id:'a',v:'a'},{_id:'amp',v:'&'},{_id:'b',v:'b'},{_id:'other',v:'c'},
                    {_id:'upper',v:'ABC'},{_id:'lower',v:'abc'}
                ])
                """ );
        assertEquals( List.of( "a", "amp", "b" ), ids( "db.regex.find({v:{$regex:'^[a&&b]$'}})" ) );
        assertEquals( List.of( "upper" ), ids( "db.regex.find({v:{$regex:'^abc$',$options:'i',$ne:'abc'}})" ) );
    }


    @Test
    void infixArithmeticPreservesPrecedenceAndLeftAssociativity() {
        execute( "db.arithmetic.insertOne({_id:'one',n:{$numberLong:'9007199254740993'},a:[1,'2',3]})" );
        JsonObject result = oneRow( """
                db.arithmetic.aggregate([{$project:{_id:0,
                    addition:8-4+2, subtraction:8-4-2, multiplication:8/4*2, precedence:3+4*5,
                    signed:-1+2, exponent:1e+2/4-2, nested:{$subtract:[8,{$subtract:[4,2]}]},
                    variadic:{$add:[1,2,3]}, largeAdd:{$add:[1,'$n']}, largeMultiply:{$multiply:[3,'$n']},
                    sumArray:{$sum:'$a'}, sumOperands:{$sum:[1,2,3]}, sumDoesNotTraverseNestedArray:{$sum:['$a',4]}
                }}])
                """ );
        assertEquals( 6, result.get( "addition" ).getAsInt() );
        assertEquals( 2, result.get( "subtraction" ).getAsInt() );
        assertEquals( 4, result.get( "multiplication" ).getAsInt() );
        assertEquals( 23, result.get( "precedence" ).getAsInt() );
        assertEquals( 1, result.get( "signed" ).getAsInt() );
        assertEquals( 23, result.get( "exponent" ).getAsInt() );
        assertEquals( 6, result.get( "nested" ).getAsInt() );
        assertEquals( 6, result.get( "variadic" ).getAsInt() );
        assertEquals( 9007199254740994L, result.get( "largeAdd" ).getAsLong() );
        assertEquals( 27021597764222979L, result.get( "largeMultiply" ).getAsLong() );
        assertEquals( 4, result.get( "sumArray" ).getAsInt() );
        assertEquals( 6, result.get( "sumOperands" ).getAsInt() );
        assertEquals( 4, result.get( "sumDoesNotTraverseNestedArray" ).getAsInt() );
    }


    @Test
    void sumTraversesArraysResolvedByExactlyOneArgument() {
        execute( "db.sumarity.insertOne({_id:'one',scores:[2,3]})" );
        JsonObject result = oneRow( """
                db.sumarity.aggregate([{$project:{_id:0,direct:{$sum:'$scores'},
                    singleton:{$sum:['$scores']}, multi:{$sum:['$scores',4]},
                    literal:{$sum:[[2,3]]}, nested:{$sum:[[[2,3]]]}
                }}])
                """ );

        assertEquals( 5, result.get( "direct" ).getAsInt() );
        assertEquals( 5, result.get( "singleton" ).getAsInt() );
        assertEquals( 4, result.get( "multi" ).getAsInt() );
        assertEquals( 5, result.get( "literal" ).getAsInt() );
        assertEquals( 0, result.get( "nested" ).getAsInt() );
    }


    @Test
    void decimalAddKeepsTheRepresentedDoubleValue() {
        execute( """
                db.decimaladd.insertOne({_id:'one',x:0.1,zero:{$numberDecimal:'0'},
                    inverse:{$numberDecimal:'-0.1000000000000000055511151231257827'}})
                """ );
        JsonObject result = oneRow( """
                db.decimaladd.aggregate([{$project:{_id:0,
                    addLeft:{$add:['$x','$zero']}, addRight:{$add:['$zero','$x']},
                    cancel:{$add:['$x','$inverse']}, subtract:{$subtract:['$x','$zero']}
                }}])
                """ );

        BigDecimal expected = new BigDecimal( "0.1000000000000000055511151231257827" );
        assertEquals( 0, expected.compareTo( result.get( "addLeft" ).getAsBigDecimal() ) );
        assertEquals( 0, expected.compareTo( result.get( "addRight" ).getAsBigDecimal() ) );
        assertEquals( 0, BigDecimal.ZERO.compareTo( result.get( "cancel" ).getAsBigDecimal() ) );
        assertEquals( 0, new BigDecimal( "0.1" ).compareTo( result.get( "subtract" ).getAsBigDecimal() ) );
    }


    @Test
    void addFieldsEvaluatesEachAssignmentAgainstTheOriginalDocument() {
        execute( "db.additions.insertOne({_id:'one',a:1,b:2,nested:{v:4},obsolete:0})" );
        JsonObject result = oneRow( """
                db.additions.aggregate([{$addFields:{a:'$b',b:'$a',snapshot:'$nested',
                    'nested.v':5, computed:{original:'$a'}, obsolete:'$$REMOVE'}}])
                """ );
        assertEquals( 2, result.get( "a" ).getAsInt() );
        assertEquals( 1, result.get( "b" ).getAsInt() );
        assertEquals( 4, result.getAsJsonObject( "snapshot" ).get( "v" ).getAsInt() );
        assertEquals( 5, result.getAsJsonObject( "nested" ).get( "v" ).getAsInt() );
        assertEquals( 1, result.getAsJsonObject( "computed" ).get( "original" ).getAsInt() );
        assertFalse( result.has( "obsolete" ) );
        assertRejected( "db.additions.aggregate([{$addFields:{a:1,'a.b':2}}])", "Conflicting $addFields paths" );
    }


    private static JsonObject oneRow( String query ) {
        List<JsonObject> rows = rows( query );
        assertEquals( 1, rows.size() );
        return rows.get( 0 );
    }


    private static List<JsonObject> rows( String query ) {
        return Arrays.stream( execute( query ).getData() )
                .map( row -> JsonParser.parseString( row ).getAsJsonObject() ).toList();
    }


    private static List<String> ids( String query ) {
        return rows( query ).stream().map( row -> row.get( "_id" ).getAsString() ).sorted().toList();
    }


    private static void assertRejected( String query, String message ) {
        RuntimeException error = assertThrows( RuntimeException.class, () -> execute( query ) );
        assertTrue( error.getMessage().contains( message ), error.getMessage() );
    }


    private static DocResult execute( String query ) {
        return MqlTestTemplate.execute( query, NAMESPACE );
    }

}

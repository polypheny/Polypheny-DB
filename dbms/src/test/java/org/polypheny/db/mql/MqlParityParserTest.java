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
import org.polypheny.db.webui.models.results.DocResult;

@Tag("adapter")
class MqlParityParserTest {

    private static final String NAMESPACE = "mql_parity_parser";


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
    void statementSeparatorPreservesSemicolonsInStringsAndRegexes() {
        execute( "db.createCollection('separators')" );
        DocResult result = execute( """
                db.separators.insertMany([{_id:'quoted',s:'a;b'},{_id:'plain',s:'ab'}]);
                db.separators.find({s:/^a;b$/})
                """ );
        assertEquals( List.of( "quoted" ), ids( result ) );
    }


    @Test
    void limitSuffixDoesNotRewriteMatchingTextInAString() {
        execute( "db.limits.insertMany([{_id:'plain',s:'x'},{_id:'literal',s:'x.limit(1)'}])" );
        assertEquals( List.of( "literal" ), ids( execute( "db.limits.find({s:'x.limit(1)'}).limit(1)" ) ) );
    }


    @Test
    void scientificNotationAndInfixDivisionAreDistinct() {
        execute( "db.numbers.insertMany([{_id:'small',n:1e-2},{_id:'large',n:1e+2},{_id:'two',n:2}])" );
        assertEquals( List.of( "small" ), ids( execute( "db.numbers.find({n:1e-2})" ) ) );
        assertEquals( List.of( "large" ), ids( execute( "db.numbers.find({n:1e+2})" ) ) );
        assertEquals( List.of( "two" ), ids( execute( "db.numbers.find({$expr:{$eq:['$n',6/3]}})" ) ) );
        DocResult projection = execute( "db.numbers.aggregate([{$match:{_id:'two'}},{$project:{_id:0,d:{$divide:[6,3]}}}])" );
        assertEquals( List.of( "{\"d\":2.0}" ), Arrays.asList( projection.getData() ) );
    }


    @Test
    void insertManyAcceptsAnOptionsDocument() {
        execute( "db.options.insertMany([{_id:'one'},{_id:'two'}],{ordered:false})" );
        assertEquals( List.of( "one", "two" ), ids( execute( "db.options.find({})" ) ) );
    }


    private static DocResult execute( String query ) {
        return MqlTestTemplate.execute( query, NAMESPACE );
    }


    private static List<String> ids( DocResult result ) {
        return Arrays.stream( result.getData() )
                .map( row -> JsonParser.parseString( row ).getAsJsonObject().get( "_id" ).getAsString() )
                .sorted()
                .toList();
    }

}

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

package org.polypheny.db.languages.mql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Optional;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.logical.document.LogicalDocumentUnwind;
import org.polypheny.db.catalog.entity.logical.LogicalCollection;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.snapshot.LogicalDocSnapshot;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.languages.MongoLanguagePlugin;
import org.polypheny.db.languages.ParserPos;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.languages.mql2alg.MqlToAlgConverter;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class MqlUnwindConverterTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        if ( !QueryLanguage.containsLanguage( "mongo" ) ) {
            MongoLanguagePlugin.startup();
        } else if ( !MongoLanguagePlugin.isInit() ) {
            MongoLanguagePlugin.registerOperators();
        }
    }

    @Test
    void retainsOriginalStringAndObjectPathSyntax() {
        var simple = convert( "[{\"$unwind\":\"$parent.items\"}]" );
        assertEquals( "parent.items", simple.path );
        var preserved = convert( "[{\"$unwind\":{\"path\":\"$parent.items\",\"preserveNullAndEmptyArrays\":true}}]" );
        assertEquals( simple.path, preserved.path );
    }

    @Test
    void composesMultipleQueryUnwindsWithTheSameNodeType() {
        var outer = convert( "[{\"$unwind\":\"$items\"},{\"$unwind\":\"$items.colors\"}]" );
        assertEquals( "items.colors", outer.path );
        var inner = assertInstanceOf( LogicalDocumentUnwind.class, outer.getInput() );
        assertEquals( "items", inner.path );
    }

    @Test
    void retainsOriginalMalformedPathAndUnrecognizedOptionHandling() {
        for ( String stage : List.of( "{\"preserveNullAndEmptyArrays\":true}", "{\"path\":7}", "{\"path\":\"items\"}" ) ) {
            assertThrows( RuntimeException.class, () -> convert( "[{\"$unwind\":" + stage + "}]" ) );
        }
        assertEquals( "items", convert( "[{\"$unwind\":{\"path\":\"$items\",\"preserveNullAndEmptyArrays\":1}}]" ).path );
    }

    private LogicalDocumentUnwind convert( String pipeline ) {
        var namespace = new LogicalNamespace( 0, "docs", DataModel.DOCUMENT, true, false );
        var collection = new LogicalCollection( 1, "items", 0, EntityType.ENTITY, true );
        var doc = (LogicalDocSnapshot) Proxy.newProxyInstance( LogicalDocSnapshot.class.getClassLoader(), new Class[]{ LogicalDocSnapshot.class },
                ( proxy, method, args ) -> {
                    if ( method.getName().equals( "getCollection" ) ) {
                        return Optional.of( collection );
                    }
                    throw new UnsupportedOperationException( method.getName() );
                } );
        var snapshot = (Snapshot) Proxy.newProxyInstance( Snapshot.class.getClassLoader(), new Class[]{ Snapshot.class }, ( proxy, method, args ) -> {
            return switch ( method.getName() ) {
                case "getNamespace" -> Optional.of( namespace );
                case "doc" -> doc;
                case "id" -> 0L;
                default -> throw new UnsupportedOperationException( method.getName() );
            };
        } );
        var planner = new VolcanoPlanner();
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        var cluster = AlgCluster.createDocument( planner, new RexBuilder( new JavaTypeFactoryImpl() ), snapshot );
        var converter = new MqlToAlgConverter( snapshot, cluster );
        var query = new MqlAggregate( ParserPos.ZERO, "items", "docs", BsonArray.parse( pipeline ), new BsonDocument() );
        return assertInstanceOf( LogicalDocumentUnwind.class, converter.convert( query ).alg );
    }
}

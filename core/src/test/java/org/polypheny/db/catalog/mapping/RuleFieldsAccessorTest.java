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

package org.polypheny.db.catalog.mapping;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelConstantColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RuleFieldsAccessor;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class RuleFieldsAccessorTest {

    @BeforeAll
    static void initializeHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void readsDefaultsAcrossFamiliesAndPreservesExplicitNull() {
        for ( var fallback : Arrays.asList( null, PolyNull.NULL, PolyString.of( "fallback" ) ) ) {
            List<MappingRule> rules = List.of(
                    new RelCopyColumnMappingRule( 1, fallback, false ),
                    new RelConvertColumnMappingRule( 1, fallback, false ),
                    new RelToDocumentCopyColumnMappingRule( 1, List.of( "target" ), fallback ),
                    new DocumentCopyFieldMappingRule( List.of( "source" ), List.of( "target" ), fallback ),
                    new DocumentConvertFieldMappingRule( List.of( "source" ), List.of( "target" ), PolyType.VARCHAR, 30, null, fallback, false ),
                    new RelToDocumentConvertColumnMappingRule( 1, List.of( "target" ), PolyType.VARCHAR, 30, null, fallback, false ) );
            for ( var rule : rules ) {
                assertSame( fallback, RuleFieldsAccessor.getDefaultValue( rule ), rule.getClass().getSimpleName() );
                assertFalse( RuleFieldsAccessor.isErrorAsDefault( rule ) );
            }
        }
    }


    @Test
    void readsErrorFlagsAcrossFamilies() {
        List<MappingRule> rules = List.of(
                new RelCopyColumnMappingRule( 1, null, true ),
                new RelConvertColumnMappingRule( 1, null, true ),
                new DocumentConvertFieldMappingRule( List.of( "source" ), List.of( "target" ), PolyType.INTEGER, null, null, null, true ),
                new RelToDocumentConvertColumnMappingRule( 1, List.of( "target" ), PolyType.INTEGER, null, null, null, true ) );
        for ( var rule : rules ) {
            assertTrue( RuleFieldsAccessor.isErrorAsDefault( rule ), rule.getClass().getSimpleName() );
            assertNull( RuleFieldsAccessor.getDefaultValue( rule ) );
        }
    }


    @Test
    void readsConfiguredTargetPathsWithoutInterpretingThem() {
        var target = List.of( "address", "city" );
        List<MappingRule> rules = List.of(
                new DocumentCopyFieldMappingRule( List.of( "city" ), target, null ),
                new DocumentConvertFieldMappingRule( List.of( "city" ), target, PolyType.VARCHAR, 30, null, null, false ),
                new DocumentConstantMappingRule( target, PolyNull.NULL ),
                new DocumentUnwindFieldMappingRule( List.of( "cities", "*" ), target ),
                new RelToDocumentCopyColumnMappingRule( 1, target, null ),
                new RelToDocumentConvertColumnMappingRule( 1, target, PolyType.VARCHAR, 30, null, null, false ) );
        for ( var rule : rules ) {
            assertEquals( target, RuleFieldsAccessor.getTargetPath( rule ), rule.getClass().getSimpleName() );
            assertNull( RuleFieldsAccessor.getTargetLogicalColumnId( rule ) );
        }
    }


    @Test
    void readsLogicalColumnIdentitiesWithoutConfusingSourceColumnIds() {
        List<MappingRule> rules = List.of(
                new RelCopyColumnMappingRule( 12, null, false ),
                new RelConvertColumnMappingRule( 12, null, false ),
                new RelConstantColumnMappingRule( 12, PolyNull.NULL ) );
        for ( var rule : rules ) {
            assertEquals( Long.valueOf( 12 ), RuleFieldsAccessor.getTargetLogicalColumnId( rule ) );
            assertEquals( List.of(), RuleFieldsAccessor.getTargetPath( rule ) );
        }
        assertNull( RuleFieldsAccessor.getTargetLogicalColumnId( new RelToDocumentCopyColumnMappingRule( 12, List.of( "target" ), null ) ) );
    }


    @Test
    void returnsAbsentValuesForRulesWithoutThoseFields() {
        List<MappingRule> rules = Arrays.asList(
                null, new DocumentCopyEntireMappingRule(),
                new DocumentExcludeFieldMappingRule( List.of( "internal" ) ),
                new DocumentConstantMappingRule( List.of( "constant" ), PolyString.of( "value" ) ),
                new RelConstantColumnMappingRule( 1, PolyString.of( "value" ) ),
                new RelToDocumentCopyColumnMappingRule( 1, List.of( "copy" ), null ) );
        for ( var rule : rules ) {
            assertNull( RuleFieldsAccessor.getDefaultValue( rule ) );
            assertFalse( RuleFieldsAccessor.isErrorAsDefault( rule ) );
        }
        assertEquals( List.of(), RuleFieldsAccessor.getTargetPath( null ) );
        assertNull( RuleFieldsAccessor.getTargetLogicalColumnId( null ) );
    }

}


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

package org.polypheny.db.webui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.mapping.RelConstantColumnTransformer;
import org.polypheny.db.algebra.mapping.expression.RelMappingExpressionBuilder;
import org.polypheny.db.catalog.mapping.binding.RelMappingBinding;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.RelConstantColumnMappingRule;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class RelMappedTableShowDataReaderTest {

    @BeforeAll
    static void initializeHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    private final JavaTypeFactoryImpl factory = new JavaTypeFactoryImpl();
    private final RexBuilder rexBuilder = new RexBuilder( factory );


    @Test
    void showsConstantsAlongsideCopiedColumnsForEverySourceRow() {
        var constants = List.of( PolyString.of( "myValue" ), PolyInteger.of( 42 ),
                PolyBigDecimal.of( new BigDecimal( "12.5" ) ), PolyBoolean.of( false ) );
        var sourceType = factory.builder().add( "id", null, factory.createPolyType( PolyType.INTEGER ) ).build();
        List<RexNode> projects = new ArrayList<>();
        projects.add( rexBuilder.makeInputRef( sourceType.getFields().get( 0 ).getType(), 0 ) );
        for ( var value : constants ) {
            projects.add( constant( value ) );
        }

        for ( int id : List.of( 1, 2 ) ) {
            var preview = MappingResultReader.convertRelationalRow( List.of( PolyInteger.of( id ) ), projects, null, id );
            List<PolyValue> expected = new ArrayList<>();
            expected.add( PolyInteger.of( id ) );
            expected.addAll( constants );
            assertEquals( expected, preview.values() );
            assertTrue( preview.errors().isEmpty() );
        }
    }


    @Test
    void showsNullConstantsWithoutCellErrorsOrSourceColumns() {
        for ( PolyValue value : Arrays.asList( null, PolyNull.NULL ) ) {
            var preview = MappingResultReader.convertRelationalRow( List.of(), List.of( constant( value ) ), null, 0 );
            assertEquals( 1, preview.values().size() );
            assertTrue( ScalarConversions.isNull( preview.values().get( 0 ) ) );
            assertTrue( preview.errors().isEmpty() );
        }
    }


    private RexNode constant( PolyValue value ) {
        var type = factory.createPolyType( ScalarConversions.isNull( value ) ? PolyType.VARCHAR : value.type );
        type = factory.createTypeWithNullability( type, ScalarConversions.isNull( value ) );
        var target = factory.builder().add( 99L, "constant", "constant", type ).build().getFields().get( 0 );
        var rule = new RelConstantColumnMappingRule( 99, value );
        var mapping = new SchemaMapping( 1, "Constants", MappingKind.PHYSICAL_TO_LOGICAL, null, 20,
                DataModel.RELATIONAL, DataModel.RELATIONAL, List.of( rule ), 30L, Map.of(), true );
        var binding = new RelMappingBinding( 30, 20, 40, 50, Map.of() );
        var builder = new RelMappingExpressionBuilder( mapping, binding, factory.builder().build(), rexBuilder, null );
        return new RelConstantColumnTransformer().transform( rule, target, builder );
    }

}

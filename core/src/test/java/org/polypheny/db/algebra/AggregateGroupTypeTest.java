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

package org.polypheny.db.algebra;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.core.Aggregate;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.ImmutableBitSet;


class AggregateGroupTypeTest {

    @Test
    void groupKeysRetainInputNullabilityOnlyWhenPresentInEverySet() {
        AlgDataTypeFactory factory = AlgDataTypeFactory.DEFAULT;
        AlgDataTypeFactory.Builder fields = factory.builder();
        for ( int i = 0; i < 130; i++ ) {
            fields.add( "f" + i, null, PolyType.INTEGER ).nullable( i == 64 );
        }
        AlgDataType input = fields.build();
        ImmutableBitSet all = ImmutableBitSet.of( 1, 64, 129 );
        for ( List<ImmutableBitSet> groups : List.of( List.of( all ), List.of( all, ImmutableBitSet.of( 1, 64 ), ImmutableBitSet.of( 64, 129 ) ),
                List.of( all, ImmutableBitSet.of() ), List.<ImmutableBitSet>of() ) ) {
            AlgDataType result = Aggregate.deriveRowType( factory, input, true, all, groups, List.of() );
            assertEquals( List.of( "f1", "f64", "f129", "i$f1", "i$f64", "i$f129" ), result.getFieldNames() );
            int position = 0;
            for ( int key : all ) {
                boolean nullable = input.getFields().get( key ).getType().isNullable() || groups.stream().anyMatch( set -> !set.get( key ) );
                assertEquals( nullable, result.getFields().get( position++ ).getType().isNullable() );
            }
        }
        assertEquals( List.of( "f1", "f64", "f129" ),
                Aggregate.deriveRowType( factory, input, false, all, null, List.of() ).getFieldNames() );
    }

}

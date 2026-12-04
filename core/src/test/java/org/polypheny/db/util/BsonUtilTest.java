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

package org.polypheny.db.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import org.bson.BsonInt64;
import org.bson.BsonNull;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.category.PolyTemporal;
import org.polypheny.db.type.entity.temporal.PolyDate;
import org.polypheny.db.type.entity.temporal.PolyTime;
import org.polypheny.db.type.entity.temporal.PolyTimestamp;

class BsonUtilTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void encodesTemporalNullsAndPreservesMilliseconds() {
        for ( PolyTemporal value : List.of( new PolyDate( null ), new PolyTime( null ), new PolyTimestamp( null ) ) ) {
            var transformer = BsonUtil.getBsonTransformer( new ArrayDeque<>( List.of( Pair.of( value.type, Optional.<Integer>empty() ) ) ), null );
            assertEquals( BsonNull.VALUE, BsonUtil.getAsBson( PolyNull.NULL, value.type, null ) );
            assertEquals( BsonNull.VALUE, BsonUtil.getAsBson( value, value.type, null ) );
            assertEquals( BsonNull.VALUE, transformer.apply( value ) );
        }
        for ( PolyTemporal value : List.of( PolyDate.of( 86400000L ), PolyTime.of( 123 ), PolyTimestamp.of( 987654321L ) ) ) {
            assertEquals( new BsonInt64( value.getMillisSinceEpoch() ), BsonUtil.getAsBson( value, value.type, null ) );
        }
    }

}

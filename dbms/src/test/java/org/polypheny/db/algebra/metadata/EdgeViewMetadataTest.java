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

package org.polypheny.db.algebra.metadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.Join;
import org.polypheny.db.algebra.core.Union;
import org.polypheny.db.algebra.metadata.BuiltInMetadata.PercentageOriginalRows;


class EdgeViewMetadataTest {

    @Test
    void unknownInputSelectivityPropagatesThroughJoinsAndUnions() {
        AlgNode left = mock( AlgNode.class );
        AlgNode right = mock( AlgNode.class );
        AlgMetadataQuery mq = mock( AlgMetadataQuery.class );
        Join join = mock( Join.class );
        when( join.getLeft() ).thenReturn( left );
        when( join.getRight() ).thenReturn( right );
        Union union = mock( Union.class );
        when( union.getInputs() ).thenReturn( List.of( left, right ) );
        var md = (AlgMdPercentageOriginalRows) AlgMdPercentageOriginalRows.SOURCE.handlers( PercentageOriginalRows.DEF ).values().iterator().next();
        when( mq.getTupleCount( left ) ).thenReturn( Optional.of( 10d ) );
        when( mq.getTupleCount( right ) ).thenReturn( Optional.of( 10d ) );
        when( mq.getPercentageOriginalRows( left ) ).thenReturn( 0.25 );
        when( mq.getPercentageOriginalRows( right ) ).thenReturn( null );
        assertNull( md.getPercentageOriginalRows( join, mq ) );
        assertNull( md.getPercentageOriginalRows( union, mq ) );
        when( mq.getPercentageOriginalRows( right ) ).thenReturn( 0.5 );
        assertEquals( 0.125, md.getPercentageOriginalRows( join, mq ) );
        assertEquals( 1d / 3, md.getPercentageOriginalRows( union, mq ) );
    }

}

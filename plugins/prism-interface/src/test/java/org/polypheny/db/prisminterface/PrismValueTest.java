/*
 * Copyright 2019-2024 The Polypheny Project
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

package org.polypheny.db.prisminterface;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Time;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.prisminterface.utils.PolyValueSerializer;
import org.polypheny.db.prisminterface.utils.PrismValueDeserializer;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.graph.PolyDictionary;
import org.polypheny.db.type.entity.graph.PolyEdge;
import org.polypheny.db.type.entity.graph.PolyEdge.EdgeDirection;
import org.polypheny.db.type.entity.graph.PolyGraph;
import org.polypheny.db.type.entity.graph.PolyNode;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyFloat;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.type.entity.relational.PolyMap;
import org.polypheny.db.type.entity.temporal.PolyDate;
import org.polypheny.db.type.entity.temporal.PolyTime;
import org.polypheny.db.type.entity.temporal.PolyTimestamp;
import org.polypheny.prism.ProtoBoolean;
import org.polypheny.prism.ProtoEdge;
import org.polypheny.prism.ProtoGraph;
import org.polypheny.prism.ProtoNode;
import org.polypheny.prism.ProtoNull;
import org.polypheny.prism.ProtoValue;
import org.polypheny.prism.ProtoValue.ValueCase;

public class PrismValueTest {

    @BeforeAll
    public static void init() {
        // needed to launch polypheny
        TestHelper.getInstance();
    }


    @Test
    public void polyBigDecimalSerializationTest() {
        BigDecimal expectedValue = new BigDecimal( 1691879380700L );
        PolyBigDecimal expected = new PolyBigDecimal( expectedValue );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        int scale = protoValue.getBigDecimal().getScale();
        BigInteger value = new BigInteger( protoValue.getBigDecimal().getUnscaledValue().toByteArray() );
        BigDecimal result = new BigDecimal( value, scale );
        assertEquals( expectedValue, result );
    }


    @Test
    public void polyBinarySerializationTest() {
        byte[] data = new byte[]{ 0x01, 0x02, 0x03 };
        PolyBinary expected = PolyBinary.of( data );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );

        assertArrayEquals( data, protoValue.getBinary().getBinary().toByteArray() );
        assertEquals( ValueCase.BINARY, protoValue.getValueCase() );

        PolyValue deserialized = PrismValueDeserializer.deserializeProtoValue( protoValue );

        assertEquals( PolyType.BINARY, deserialized.type );
        assertArrayEquals( data, deserialized.asBinary().getValue() );
    }


    @Test
    public void polyBooleanSerializationTest() {
        for ( boolean flag : List.of( false, true ) ) {
            ProtoValue expected = ProtoValue.newBuilder().setBoolean( ProtoBoolean.newBuilder().setBoolean( flag ) ).build();
            assertArrayEquals( expected.toByteArray(), PolyValueSerializer.serialize( PolyBoolean.of( flag ) ).toByteArray() );
        }
        ProtoValue absent = ProtoValue.newBuilder().setNull( ProtoNull.getDefaultInstance() ).build();
        assertEquals( absent, PolyValueSerializer.serialize( null ) );
        assertEquals( absent, PolyValueSerializer.serializeAsProtoBoolean( new PolyBoolean( null ) ) );
    }


    @Test
    public void polyDateSerializationTest() {
        int daysSinceEpoch = 119581;
        PolyDate expected = PolyDate.ofDays( daysSinceEpoch );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( daysSinceEpoch, protoValue.getDate().getDate() );
    }


    @Test
    public void polyDoubleSerializationTest() {
        PolyDouble expected = new PolyDouble( 123.456 );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( 123.456, protoValue.getDouble().getDouble(), 1e-9 );
    }


    @Test
    public void polyFloatSerializationTest() {
        PolyFloat expected = new PolyFloat( 45.67f );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( 45.67f, protoValue.getFloat().getFloat(), 1e-9 );
    }


    @Test
    public void polyIntegerSerializationTest() {
        PolyInteger expected = new PolyInteger( 1234 );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( 1234, protoValue.getInteger().getInteger() );
    }


    @Test
    public void polyListSerializationTest() {
        PolyList<PolyInteger> expected = new PolyList<>(
                new PolyInteger( 1 ),
                new PolyInteger( 2 ),
                new PolyInteger( 3 ),
                new PolyInteger( 4 )
        );
        List<ProtoValue> protoValues = PolyValueSerializer.serialize( expected ).getList().getValuesList();
        assertEquals( 1, protoValues.get( 0 ).getInteger().getInteger() );
        assertEquals( 2, protoValues.get( 1 ).getInteger().getInteger() );
        assertEquals( 3, protoValues.get( 2 ).getInteger().getInteger() );
        assertEquals( 4, protoValues.get( 3 ).getInteger().getInteger() );
    }


    @Test
    public void polyLongSerializationTest() {
        PolyLong expected = new PolyLong( 1234567890L );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( 1234567890L, protoValue.getLong().getLong() );
    }


    @Test
    public void polyStringSerializationTest() {
        PolyString expected = new PolyString( "sample string" );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( "sample string", protoValue.getString().getString() );
    }


    @Test
    public void polyTimeSerializationTest() {
        long time = (3600 * 9 + 60 * 42 + 11) * 1000;
        PolyTime expected = PolyTime.of( time );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( time, protoValue.getTime().getTime() );
    }


    @Test
    public void polyTimeStampSerializationTest() {
        PolyTimestamp expected = new PolyTimestamp( 1691879380700L );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( 1691879380700L, protoValue.getTimestamp().getTimestamp() );
    }


    @Test
    public void polyDocumentSerializationTest() {
        PolyDocument document = new PolyDocument();
        document.put( new PolyString( "1st" ), new PolyBoolean( false ) );
        document.put( new PolyString( "2nd" ), PolyBinary.of( new byte[]{ 0, 1, 2, 3, 4 } ) );
        document.put( new PolyString( "3rd" ), new PolyDocument( new PolyString( "nested" ), PolyNull.NULL ) );

        ProtoValue serialized = PolyValueSerializer.serialize( document );

        assertEquals( ValueCase.DOCUMENT, serialized.getValueCase() );
        assertEquals( 3, serialized.getDocument().getEntriesCount() );
        assertEquals( ValueCase.NULL, serialized.getDocument().getEntriesOrThrow( "3rd" )
                .getDocument().getEntriesOrThrow( "nested" ).getValueCase() );
        assertEquals( document, PrismValueDeserializer.deserializeProtoValue( serialized ) );
    }


    @Test
    public void graphValuesKeepTheirTypesInsideNestedContainers() {
        PolyNode start = new PolyNode( PolyString.of( "start" ),
                PolyDictionary.ofDict( Map.of( PolyString.of( "name" ), PolyString.of( "first" ) ) ),
                List.of( PolyString.of( "Point" ) ), PolyString.of( "a" ) );
        PolyNode end = new PolyNode( PolyString.of( "end" ), new PolyDictionary(),
                List.of( PolyString.of( "Point" ) ), null );
        PolyEdge edge = new PolyEdge( PolyString.of( "link" ),
                PolyDictionary.ofDict( Map.of( PolyString.of( "weight" ), PolyInteger.of( 4 ) ) ),
                List.of( PolyString.of( "LINK" ) ), start.id, end.id, EdgeDirection.RIGHT_TO_LEFT, PolyString.of( "r" ) );
        PolyGraph graph = new PolyGraph( PolyMap.of( Map.of( start.id, start, end.id, end ) ), PolyMap.of( Map.of( edge.id, edge ) ) );
        PolyList<PolyValue> graphValues = PolyList.of( graph, start, edge, PolyNull.NULL );

        ProtoValue cell = PolyValueSerializer.serialize( new PolyDocument( PolyString.of( "items" ), graphValues ) );
        List<ProtoValue> items = cell.getDocument().getEntriesOrThrow( "items" ).getList().getValuesList();

        assertEquals( List.of( ValueCase.GRAPH, ValueCase.NODE, ValueCase.EDGE, ValueCase.NULL ),
                items.stream().map( ProtoValue::getValueCase ).toList() );
        ProtoGraph contents = items.get( 0 ).getGraph();
        assertEquals( 2, contents.getNodesCount() );
        assertEquals( Set.of( "start", "end" ), Set.copyOf( contents.getNodesList().stream().map( ProtoNode::getId ).toList() ) );
        assertEquals( 1, contents.getEdgesCount() );
        ProtoNode node = items.get( 1 ).getNode();
        assertEquals( "a", node.getName() );
        assertEquals( "first", node.getPropertiesOrThrow( "name" ).getString().getString() );
        ProtoEdge relationship = items.get( 2 ).getEdge();
        assertEquals( relationship, contents.getEdges( 0 ) );
        assertEquals( "link", relationship.getId() );
        assertEquals( "r", relationship.getName() );
        assertEquals( "start", relationship.getLeft() );
        assertEquals( "end", relationship.getRight() );
        assertEquals( ProtoEdge.Direction.RIGHT_TO_LEFT, relationship.getDirection() );
        assertEquals( 4, relationship.getPropertiesOrThrow( "weight" ).getInteger().getInteger() );
    }


    @Test
    public void polyFileSerializationTest() {

    }


    @Test
    public void polyAudioSerializationTest() {

    }


    @Test
    public void polyImageSerializationTest() {

    }


    @Test
    public void polyVideoSerializationTest() {

    }


    @Test
    public void polyBigDecimalSerializationCorrectTypeTest() {
        PolyBigDecimal expected = new PolyBigDecimal( new BigDecimal( 1691879380700L ) );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.BIG_DECIMAL, protoValue.getValueCase() );
    }


    @Test
    public void polyBinarySerializationCorrectTypeTest() {
        PolyBinary expected = PolyBinary.of( new byte[]{ 0x01, 0x02, 0x03 } );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.BINARY, protoValue.getValueCase() );
    }


    @Test
    public void polyBooleanSerializationCorrectTypeTest() {
        PolyBoolean expected = new PolyBoolean( true );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.BOOLEAN, protoValue.getValueCase() );
    }


    @Test
    public void polyDateSerializationCorrectTypeTest() {
        long daysSinceEpoch = 119581;
        PolyDate expected = new PolyDate( daysSinceEpoch );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.DATE, protoValue.getValueCase() );
    }


    @Test
    public void polyDoubleSerializationCorrectTypeTest() {
        PolyDouble expected = new PolyDouble( 123.456 );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.DOUBLE, protoValue.getValueCase() );
    }


    @Test
    public void polyFloatSerializationCorrectTypeTest() {
        PolyFloat expected = new PolyFloat( 45.67f );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.FLOAT, protoValue.getValueCase() );
    }


    @Test
    public void polyIntegerSerializationCorrectTypeTest() {
        PolyInteger expected = new PolyInteger( 1234 );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.INTEGER, protoValue.getValueCase() );
    }


    @Test
    public void polyListSerializationCorrectTypeTest() {
        PolyList<PolyInteger> expected = new PolyList<>(
                new PolyInteger( 1 ),
                new PolyInteger( 2 ),
                new PolyInteger( 3 ),
                new PolyInteger( 4 )
        );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.LIST, protoValue.getValueCase() );
    }


    @Test
    public void polyLongSerializationCorrectTypeTest() {
        PolyLong expected = new PolyLong( 1234567890L );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.LONG, protoValue.getValueCase() );
    }


    @Test
    public void polyNullSerializationCorrectTypeTest() {
        PolyNull expected = new PolyNull();
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.NULL, protoValue.getValueCase() );
    }


    @Test
    public void polyStringSerializationCorrectTypeTest() {
        PolyString expected = new PolyString( "sample string" );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.STRING, protoValue.getValueCase() );
    }


    @Test
    public void polyTimeSerializationCorrectTypeTest() {
        PolyTime expected = PolyTime.of( new Time( 1691879380700L ) );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.TIME, protoValue.getValueCase() );
    }


    @Test
    public void polyTimeStampSerializationCorrectTypeTest() {
        PolyTimestamp expected = new PolyTimestamp( 1691879380700L );
        ProtoValue protoValue = PolyValueSerializer.serialize( expected );
        assertEquals( ValueCase.TIMESTAMP, protoValue.getValueCase() );
    }


}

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

package org.polypheny.db.schema.document;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import lombok.Getter;
import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonMaxKey;
import org.bson.BsonMinKey;
import org.bson.BsonNull;
import org.bson.BsonObjectId;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.relational.RelScan;
import org.polypheny.db.algebra.logical.document.LogicalDocumentAggregate;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.nodes.Operator;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.type.entity.temporal.PolyDate;
import org.polypheny.db.type.entity.temporal.PolyTimestamp;
import org.polypheny.db.util.Pair;

public class DocumentUtil {

    public static final String REPLACE_WHOLE_DOCUMENT = "";


    public static int updateArrayPosition( String component ) {
        int position = 0;
        if ( component.isEmpty() ) {
            return -1;
        }
        for ( int i = 0; i < component.length(); i++ ) {
            int digit = component.charAt( i ) - '0';
            if ( digit < 0 || digit > 9 || position > (Integer.MAX_VALUE - 1 - digit) / 10 ) {
                return -1;
            }
            position = position * 10 + digit;
        }
        return position;
    }


    public static boolean validateJson( String json ) {
        try {
            final ObjectMapper mapper = new ObjectMapper();
            mapper.readTree( json );
            return true;
        } catch ( JsonProcessingException e ) {
            return false;
        }

    }


    public static Pair<Class<? extends BsonValue>, Class<?>> getBsonClass( int typeNumber ) {
        return switch ( typeNumber ) {
            case 1 -> new Pair<>( BsonDouble.class, PolyDouble.class );
            case 2 -> new Pair<>( BsonString.class, PolyString.class );
            case 3 -> new Pair<>( BsonDocument.class, PolyDocument.class );
            case 4 -> new Pair<>( BsonArray.class, PolyList.class );
            case 5 -> new Pair<>( BsonBinary.class, PolyBinary.class );
            case 6 -> throw new GenericRuntimeException( "DEPRECATED" );
            case 7 -> new Pair<>( BsonObjectId.class, ObjectId.class );
            case 8 -> new Pair<>( BsonBoolean.class, PolyBoolean.class );
            case 9 -> new Pair<>( BsonDateTime.class, PolyDate.class );
            case 10 -> new Pair<>( BsonNull.class, null );
            case 11 -> new Pair<>( BsonRegularExpression.class, PolyString.class );
            case 12 -> throw new GenericRuntimeException( "DEPRECATED" );
            case 13 -> throw new GenericRuntimeException( "UNSUPPORTED" );
            case 14 -> throw new GenericRuntimeException( "DEPRECATED" );
            case 15 -> throw new GenericRuntimeException( "UNSUPPORTED" );
            case 16 -> new Pair<>( BsonInt32.class, PolyInteger.class );
            case 17 -> new Pair<>( BsonTimestamp.class, PolyTimestamp.class );
            case 18 -> new Pair<>( BsonInt64.class, PolyLong.class );
            case 19 -> new Pair<>( BsonDecimal128.class, PolyBigDecimal.class );
            case -1 -> new Pair<>( BsonMinKey.class, BsonMinKey.class );
            case 127 -> new Pair<>( BsonMaxKey.class, BsonMaxKey.class );
            default -> throw new GenericRuntimeException( String.format( "Type %d does not exist.", typeNumber ) );
        };
    }


    public static int getTypeNumber( String value ) {
        return switch ( value ) {
            case "double" -> 1;
            case "string" -> 2;
            case "object" -> 3;
            case "array" -> 4;
            case "binData" -> 5;
            case "undefined" -> throw new GenericRuntimeException( "DEPRECATED" );
            case "objectId" -> 7;
            case "bool" -> 8;
            case "date" -> 9;
            case "null" -> 10;
            case "regex" -> 11;
            case "dbPointer" -> throw new GenericRuntimeException( "DEPRECATED" );
            case "javascript" -> throw new GenericRuntimeException( "UNSUPPORTED" );
            case "symbol" -> throw new GenericRuntimeException( "DEPRECATED" );
            case "javascriptWithScope" -> throw new GenericRuntimeException( "DEPRECATED" );
            case "int" -> 16;
            case "timestamp" -> 17;
            case "long" -> 18;
            case "decimal" -> 19;
            case "minKey" -> -1;
            case "maxKey" -> 127;
            case "number" -> 99; // not official mongodb
            default -> throw new GenericRuntimeException( String.format( "Type %s does not exist.", value ) );
        };
    }


    public static BsonValue getBson( Object object ) {
        if ( object instanceof String ) {
            return new BsonString( (String) object );
        } else if ( object instanceof Integer ) {
            return new BsonInt32( (Integer) object );
        } else if ( object instanceof Long ) {
            return new BsonInt64( (Long) object );
        } else if ( object instanceof BigDecimal ) {
            return new BsonDecimal128( new Decimal128( ((BigDecimal) object) ) );
        } else if ( object instanceof Double ) {
            return new BsonDouble( (Double) object );
        } else if ( object instanceof List ) {
            return new BsonArray( ((List<?>) object).stream().map( DocumentUtil::getBson ).collect( Collectors.toList() ) );
        } else {
            throw new GenericRuntimeException( "Type not considered" );
        }
    }


    public static List<Integer> removePlaceholderTypes( List<Integer> types ) {
        List<Integer> typeNumbers = new ArrayList<>( types );
        if ( typeNumbers.contains( 99 ) ) {
            // number type matches to double, 32int, 64int, decimal
            typeNumbers.remove( (Integer) 99 );
            typeNumbers.add( 1 );
            typeNumbers.add( 16 );
            typeNumbers.add( 18 );
            typeNumbers.add( 19 );
        }
        return typeNumbers;
    }


    /**
     * Updates contain RENAME, REMOVE, REPLACE parts and are merged into a single DOC_UPDATE in this method
     *
     * @param rowType the default rowtype at this point
     * @param node the transformed operation up to this step e.g. {@link RelScan} or {@link LogicalDocumentAggregate}
     * @return the unified UPDATE AlgNode
     */
    public static Pair<List<String>, List<RexNode>> transformUpdateRelational(
            Map<String, ? extends RexNode> updates,
            List<String> removes,
            Map<String, String> renames,
            AlgDataType rowType,
            AlgNode node ) {
        if ( updates.containsKey( REPLACE_WHOLE_DOCUMENT ) ) {
            return Pair.of( List.of( DocumentType.DOCUMENT_DATA ), List.of( updates.get( REPLACE_WHOLE_DOCUMENT ) ) );
        }
        AlgCluster cluster = node.getCluster();
        RexNode updateChain = cluster.getRexBuilder().makeInputRef( rowType, 0 );

        // replace
        if ( !updates.isEmpty() ) {
            updateChain = new RexCall(
                    new DocumentType(),
                    OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_UPDATE_REPLACE ),
                    Arrays.asList(
                            updateChain,
                            getStringArray( List.copyOf( updates.keySet() ), cluster ),
                            getArray( List.copyOf( updates.values() ), new DocumentType() ) ) );
        }

        // rename
        if ( !renames.isEmpty() ) {
            updateChain = new RexCall(
                    new DocumentType(),
                    OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_UPDATE_RENAME ),
                    Arrays.asList(
                            updateChain,
                            getUpdatePaths( List.copyOf( renames.keySet() ), cluster ),
                            getUpdatePaths( List.copyOf( renames.values() ), cluster ) ) );
        }

        // remove
        if ( !removes.isEmpty() ) {
            updateChain = new RexCall(
                    new DocumentType(),
                    OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_REMOVE ),
                    Arrays.asList(
                            updateChain,
                            getUpdatePaths( removes, cluster ) ) );
        }

        return Pair.of(
                List.of( DocumentType.DOCUMENT_DATA ),
                List.of( updateChain ) );
    }


    private static RexLiteral getUpdatePaths( List<String> paths, AlgCluster cluster ) {
        AlgDataType pathType = getNestedArrayType( cluster, 2, cluster.getTypeFactory().createPolyType( PolyType.CHAR, 255 ) );
        List<PolyValue> names = paths.stream()
                .map( path -> (PolyValue) PolyList.of( Arrays.stream( path.split( "\\." ) ).map( PolyString::of ).toList() ) )
                .toList();
        return cluster.getRexBuilder().makeArray( pathType, names );
    }


    public static RexCall getStringArray( List<String> elements, AlgCluster cluster ) {
        List<RexNode> rexNodes = new ArrayList<>();
        int maxSize = 0;
        for ( String name : elements ) {
            rexNodes.add( cluster.getRexBuilder().makeLiteral( name ) );
            maxSize = Math.max( name.length(), maxSize );
        }

        AlgDataType type = cluster.getTypeFactory().createArrayType(
                cluster.getTypeFactory().createPolyType( PolyType.CHAR, maxSize ),
                rexNodes.size() );
        return getArray( rexNodes, type );
    }


    public static RexCall getArray( List<RexNode> elements, AlgDataType type ) {
        return new RexCall( type, OperatorRegistry.get( OperatorName.ARRAY_VALUE_CONSTRUCTOR ), elements );
    }


    public static RexLiteral getArrayLiteral( List<String> elements, AlgCluster cluster ) {
        AlgDataType type = cluster.getTypeFactory().createArrayType(
                cluster.getTypeFactory().createPolyType( PolyType.CHAR, 255 ),
                elements.size() );
        return new RexLiteral( PolyList.of( elements.stream().map( PolyString::of ).collect( Collectors.toList() ) ), type, PolyType.ARRAY );
    }


    public static AlgDataType getNestedArrayType( AlgCluster cluster, int depth, AlgDataType componentType ) {
        if ( depth == 0 ) {
            return componentType;
        } else {
            return cluster.getTypeFactory().createArrayType( getNestedArrayType( cluster, depth - 1, componentType ), -1 );
        }
    }


    /**
     * Defines one of the possible doc update operations
     */
    @Getter
    public enum UpdateOperation {
        RENAME( OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_UPDATE_RENAME ) ),
        REPLACE( OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_UPDATE_REPLACE ) ),
        REMOVE( OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_REMOVE ) );

        private final Operator operator;


        UpdateOperation( Operator operator ) {
            this.operator = operator;
        }
    }

}

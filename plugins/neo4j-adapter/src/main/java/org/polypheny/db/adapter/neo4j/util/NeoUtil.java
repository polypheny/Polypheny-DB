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

package org.polypheny.db.adapter.neo4j.util;

import static org.polypheny.db.adapter.neo4j.util.NeoStatements.edge_;
import static org.polypheny.db.adapter.neo4j.util.NeoStatements.node_;
import static org.polypheny.db.adapter.neo4j.util.NeoStatements.quoteIdentifier;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.NonNull;
import org.apache.calcite.linq4j.function.Function1;
import org.apache.commons.lang3.NotImplementedException;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.PrecisionModel;
import org.neo4j.driver.Record;
import org.neo4j.driver.Value;
import org.neo4j.driver.internal.InternalPoint2D;
import org.neo4j.driver.internal.value.FloatValue;
import org.neo4j.driver.internal.value.IntegerValue;
import org.neo4j.driver.internal.value.ListValue;
import org.neo4j.driver.internal.value.PointValue;
import org.neo4j.driver.internal.value.StringValue;
import org.neo4j.driver.types.Entity;
import org.neo4j.driver.types.Node;
import org.neo4j.driver.types.Path;
import org.neo4j.driver.types.Point;
import org.neo4j.driver.types.Relationship;
import org.polypheny.db.adapter.neo4j.types.NestedListType;
import org.polypheny.db.adapter.neo4j.types.NestedPolyType;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.core.Filter;
import org.polypheny.db.algebra.core.Project;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.functions.CrossModelFunctions;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexUtil;
import org.polypheny.db.rex.RexVisitorImpl;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.type.ArrayType;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolySymbol;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.category.PolyBlob;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.graph.PolyDictionary;
import org.polypheny.db.type.entity.graph.PolyEdge;
import org.polypheny.db.type.entity.graph.PolyEdge.EdgeDirection;
import org.polypheny.db.type.entity.graph.PolyNode;
import org.polypheny.db.type.entity.graph.PolyPath;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyFloat;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.type.entity.relational.PolyMap;
import org.polypheny.db.type.entity.spatial.InvalidGeometryException;
import org.polypheny.db.type.entity.spatial.PolyGeometry;
import org.polypheny.db.type.entity.spatial.PolyPoint;
import org.polypheny.db.type.entity.temporal.PolyDate;
import org.polypheny.db.type.entity.temporal.PolyTime;
import org.polypheny.db.type.entity.temporal.PolyTimestamp;
import org.polypheny.db.util.Pair;
import org.polypheny.db.util.UnsupportedRexCallVisitor;

public interface NeoUtil {

    String GRAPH_PROPERTY_ESCAPE = "__polypheny_user_property__";
    Set<String> GRAPH_METADATA_PROPERTIES = Set.of( "_id", "__sourceId__", "__targetId__" );

    static Function1<Value, PolyValue> getTypeFunction( NestedPolyType type, boolean isNested, String mappingLabel ) {
        Function1<Value, PolyValue> getter = getUnnullableTypeFunction( type, isNested, mappingLabel );
        return o -> {
            if ( o.isNull() ) {
                return PolyNull.NULL;
            }
            return getter.apply( o );
        };
    }

    static Function1<Value, PolyValue> getUnnullableTypeFunction( NestedPolyType type, boolean isNested, String mappingLabel ) {

        return switch ( type.getType() ) {
            case NULL -> o -> PolyNull.NULL;
            case BOOLEAN -> value -> PolyBoolean.of( value.asBoolean() );
            case TINYINT, SMALLINT, INTEGER -> v -> PolyInteger.of( v.asNumber() );
            case DATE -> v -> PolyDate.of( v.asNumber() );
            case TIME -> v -> PolyTime.of( v.asNumber() );
            case TIMESTAMP -> v -> PolyTimestamp.of( v.asNumber() );
            case BIGINT -> v -> PolyLong.of( v.asLong() );
            case DECIMAL -> v -> v instanceof StringValue ? PolyBigDecimal.of( v.asString() ) : PolyBigDecimal.of( v.asDouble() );
            case FLOAT, REAL -> v -> v instanceof StringValue ? PolyFloat.of( Float.valueOf( v.asString() ) ) : PolyFloat.of( v.asNumber() );
            case DOUBLE -> v -> v instanceof StringValue ? PolyDouble.of( Double.valueOf( v.asString() ) ) : PolyDouble.of( v.asNumber() );
            case ANY -> NeoUtil::asPolyValue;
            case CHAR, VARCHAR, TEXT -> v -> PolyString.of( v.asString() );
            case BINARY, VARBINARY -> v -> PolyBinary.of( v.asByteArray() );
            case FILE, IMAGE, VIDEO, AUDIO -> v -> PolyBlob.of( v.asByteArray() );
            case SYMBOL -> v -> PolySymbol.of( v.asObject() );
            case ARRAY -> {
                if ( isNested ) {
                    yield v -> PolyValue.fromTypedJson( v.asString(), PolyList.class );
                }
                Function1<Value, PolyValue> componentFunc = getTypeFunction( type.asList().types.get( 0 ), true, mappingLabel );
                yield el -> PolyList.of( el.asList( componentFunc::apply ) );
            }
            case MAP -> value -> PolyString.of( value.asString() );
            case DOCUMENT, JSON -> value -> PolyDocument.deserialize( value.asString() );
            case GRAPH -> o -> (PolyValue) o;
            case NODE -> o -> asPolyNode( o.asNode(), mappingLabel );
            case EDGE -> o -> asPolyEdge( o.asRelationship() );
            case PATH -> o -> {
                if ( !(o instanceof ListValue) ) {
                    return asPolyPath( o.asPath(), mappingLabel );
                }
                NestedListType pathType = type.asList();
                if ( o.size() != pathType.names.size() + 1 ) {
                    throw new GenericRuntimeException( "Unexpected Neo4j path binding result." );
                }
                Map<PolyString, PolyValue> bindings = new HashMap<>();
                for ( int i = 0; i < pathType.names.size(); i++ ) {
                    PolyValue value = getTypeFunction( pathType.types.get( i ), false, mappingLabel ).apply( o.get( i + 1 ) );
                    bindings.put( PolyString.of( pathType.names.get( i ) ), value );
                }
                return asPolyPath( o.get( 0 ).asPath(), mappingLabel ).withBindings( bindings );
            };
            case GEOMETRY -> NeoUtil::asPolyGeometry;
            default -> throw new GenericRuntimeException( String.format( "Object of type %s was not transformable.", type ) );
        };


    }

    static PolyGeometry asPolyGeometry( Value value ) {
        if ( value instanceof PointValue pointValue ) {
            Point point = pointValue.asPoint();

            // These are the only real SRIDs that Neo4j uses, the others are only used
            // internally for the cartesian 2D / 3D case, which we will represent as 0.
            int srid = 0;
            if ( point.srid() == 4326 || point.srid() == 4979 ) {
                srid = point.srid();
            }

            GeometryFactory geometryFactory = new GeometryFactory( new PrecisionModel(), srid );
            Coordinate coordinate = new Coordinate( point.x(), point.y() );
            if ( !Double.isNaN( point.z() ) ) {
                coordinate.setZ( point.z() );
            }
            return PolyGeometry.of( geometryFactory.createPoint( coordinate ) );
        } else if ( value instanceof StringValue stringValue ) {
            try {
                return new PolyGeometry( stringValue.asString() );
            } catch ( InvalidGeometryException e ) {
                throw new RuntimeException( e );
            }
        }

        throw new GenericRuntimeException( String.format( "Could not transform object of type %s to PolyGeometry", value.type() ) );
    }

    static PolyPath asPolyPath( Path path, String mappingLabel ) {
        Iterator<Node> nodeIter = path.nodes().iterator();
        Iterator<Relationship> edgeIter = path.relationships().iterator();
        List<Pair<PolyString, PolyNode>> nodes = new ArrayList<>();
        List<Pair<PolyString, PolyEdge>> edges = new ArrayList<>();
        while ( nodeIter.hasNext() ) {
            nodes.add( Pair.of( null, asPolyNode( nodeIter.next(), mappingLabel ) ) );
            if ( nodeIter.hasNext() ) {
                edges.add( Pair.of( null, asPolyEdge( edgeIter.next() ) ) );
            }
        }

        return PolyPath.create(
                nodes,
                edges );
    }

    static PolyNode asPolyNode( Node node, String mappingLabel ) {
        PolyString id = PolyString.of( readGraphId( node ) );
        List<PolyString> labels = new ArrayList<>();
        node.labels().forEach( label -> {
            if ( !label.equals( mappingLabel ) ) {
                labels.add( PolyString.of( label ) );
            }
        } );
        return new PolyNode( id, readGraphProperties( node, false ), labels, null );
    }


    static PolyEdge asPolyEdge( Relationship relationship ) {
        PolyString id = PolyString.of( readGraphId( relationship ) );
        PolyString sourceId = PolyString.of( relationship.get( "__sourceId__" ).asString() );
        PolyString targetId = PolyString.of( relationship.get( "__targetId__" ).asString() );
        return new PolyEdge( id, readGraphProperties( relationship, true ), List.of( PolyString.of( relationship.type() ) ), sourceId, targetId, EdgeDirection.LEFT_TO_RIGHT, null );
    }


    static boolean requiresEscapedGraphKey( String key ) {
        return GRAPH_METADATA_PROPERTIES.contains( key ) || key.startsWith( GRAPH_PROPERTY_ESCAPE );
    }


    static String graphStorageKey( String key ) {
        return requiresEscapedGraphKey( key ) ? GRAPH_PROPERTY_ESCAPE + key : key;
    }


    static boolean hasEscapedGraphKeys( PolyDictionary properties ) {
        return properties.keySet().stream().anyMatch( key -> requiresEscapedGraphKey( key.value ) );
    }


    private static String readGraphId( Entity entity ) {
        // Legacy records store their logical ID as a string. The singleton array marks escaped property keys.
        Value id = entity.get( "_id" );
        return id instanceof ListValue ? id.get( 0 ).asString() : id.asString();
    }


    private static PolyDictionary readGraphProperties( Entity entity, boolean relationship ) {
        boolean escaped = entity.get( "_id" ) instanceof ListValue;
        Map<PolyString, PolyValue> properties = new HashMap<>();
        entity.keys().forEach( key -> {
            if ( key.equals( "_id" ) || (relationship && GRAPH_METADATA_PROPERTIES.contains( key )) ) {
                return;
            }
            String userKey = escaped && key.startsWith( GRAPH_PROPERTY_ESCAPE )
                    ? key.substring( GRAPH_PROPERTY_ESCAPE.length() )
                    : key;
            properties.put( PolyString.of( userKey ), readGraphProperty( entity.get( key ) ) );
        } );
        return new PolyDictionary( properties );
    }


    static PolyValue encodeGraphProperty( PolyValue value ) {
        if ( value != null && !value.isNull()
                && (value.getType() == PolyType.DECIMAL || isGraphTemporal( value.getType() )
                || value.isList() || value.isMap() || value.isString()) ) {
            // Preserve typed graph values in the shared codec and escape tagged user strings.
            return PolyString.of( CrossModelFunctions.graphPropertyStorageValue( value ) );
        }
        return value;
    }


    private static PolyValue readGraphProperty( Value value ) {
        return value instanceof StringValue
                ? CrossModelFunctions.readGraphPropertyStorageValue( PolyString.of( value.asString() ) )
                : getComparableOrString( value );
    }


    static PolyValue getComparableOrString( Value e ) {
        if ( e.isNull() ) {
            return null;
        }
        Object obj = e.asObject();
        if ( obj instanceof PolyValue value ) {
            return value;
        }

        return asPolyValue( e );
    }

    static PolyValue asPolyValue( @NonNull Value value ) {
        if ( value instanceof IntegerValue ) {
            return PolyLong.of( value.asLong() );
        } else if ( value instanceof StringValue ) {
            return PolyString.of( value.asString() );
        } else if ( value instanceof FloatValue ) {
            return PolyDouble.of( value.asDouble() );
        } else if ( value instanceof ListValue ) {
            return new PolyList<>( value.asList( NeoUtil::getComparableOrString ) );
        } else if ( value instanceof PointValue ) {
            return asPolyGeometry( value );
        }
        Object raw = value.asObject();
        if ( raw instanceof Boolean bool ) {
            return PolyBoolean.of( bool );
        }
        if ( raw instanceof byte[] bytes ) {
            return PolyBinary.of( bytes );
        }
        return PolyString.of( raw.toString() );
    }

    static Function1<Record, PolyValue[]> getTypesFunction( NestedPolyType types ) {
        return getTypesFunction( types, null );
    }


    static Function1<Record, PolyValue[]> getTypesFunction( NestedPolyType types, String mappingLabel ) {

        List<Function1<Value, PolyValue>> functions = new ArrayList<>();
        for ( NestedPolyType type : types.asList().types ) {
            functions.add( mappingLabel != null && type.getType() == PolyType.ANY
                    ? value -> value.isNull() ? PolyNull.NULL : readGraphProperty( value )
                    : getTypeFunction( type, false, mappingLabel ) );
        }
        if ( functions.size() == 1 ) {
            // SCALAR
            return o -> new PolyValue[]{ functions.get( 0 ).apply( o.get( 0 ) ) };
        }

        // ARRAY
        return o -> Pair.zip( o.fields(), functions ).stream()
                .map( e -> e.right.apply( e.left.value() ) )
                .toArray( PolyValue[]::new );
    }


    static boolean needsGraphValueDecoding( PolyType type ) {
        return type == PolyType.ANY || type == PolyType.DECIMAL || type == PolyType.ARRAY || type == PolyType.MAP || isGraphTemporal( type );
    }

    private static boolean isGraphTemporal( PolyType type ) {
        return switch ( type ) {
            case DATE, TIME, TIMESTAMP, INTERVAL, CYPHER_TEMPORAL -> true;
            default -> false;
        };
    }

    static boolean isStructuralGraphType( PolyType type ) {
        return type == PolyType.NODE || type == PolyType.EDGE || type == PolyType.PATH || type == PolyType.GRAPH;
    }

    static String asParameter( long key, boolean withDollar ) {
        if ( withDollar ) {
            return String.format( "$p%s", key );
        } else {
            return String.format( "p%s", key );
        }
    }

    static String fixParameter( String name ) {
        if ( name.charAt( 0 ) == '$' ) {
            return "_" + name;
        }
        if ( name.contains( "." ) ) {
            // [namespace].[entity].[field] adjustment
            String[] splits = name.split( "\\." );
            return splits[splits.length - 1];
        }
        return name;
    }


    static String rexAsString( RexLiteral literal, String mappingLabel, boolean isLiteral ) {
        Object ob = literal.getValue();
        if ( ob == null ) {
            return null;
        }
        return switch ( literal.getPolyType() ) {
            case BOOLEAN -> literal.value.asBoolean().toString();
            case TINYINT, SMALLINT, INTEGER, DATE, TIME -> literal.value.asNumber().toString();
            case BIGINT, INTERVAL, SYMBOL -> literal.getValue().toString();
            case TIMESTAMP -> literal.value.asTemporal().getMillisSinceEpoch().toString();
            case DECIMAL, FLOAT, REAL, DOUBLE -> literal.getValue().toString();
            case CHAR, VARCHAR, TEXT -> isLiteral ? quoteStringLiteral( literal.value.asString().value ) : literal.value.asString().value;
            case ARRAY -> NeoStatements._literalOrString( literal.value ).build();
            case MAP, DOCUMENT -> literal.value.asList().toString();
            case BINARY, VARBINARY -> literal.value.asBinary().as64String();
            case FILE, IMAGE, VIDEO, AUDIO -> Arrays.toString( literal.value.asBlob().asByteArray() );
            case NULL -> null;
            case NODE -> {
                PolyNode node = literal.value.asNode();
                if ( node.isVariable() ) {
                    yield node_( node, null, false ).build();
                }
                yield node_( node, PolyString.of( mappingLabel ), isLiteral ).build();
            }
            case EDGE -> edge_( literal.value.asEdge(), isLiteral ).build();
            default -> throw new UnsupportedOperationException( "Type is not supported by the Neo4j adapter." );
        };

    }

    private static String propertyIdentifier( RexNode operand ) {
        return quoteIdentifier( operand.unwrapOrThrow( RexLiteral.class ).value.asString().value );
    }


    static String quoteStringLiteral( String value ) {
        return "'" + value.replace( "\\", "\\\\" )
                .replace( "'", "\\'" )
                .replace( "\n", "\\n" )
                .replace( "\r", "\\r" )
                .replace( "\t", "\\t" )
                .replace( "\b", "\\b" )
                .replace( "\f", "\\f" ) + "'";
    }

    static Function1<List<String>, String> getOpAsNeo( OperatorName operatorName, List<RexNode> operands, AlgDataType returnType, List<AlgDataTypeField> beforeFields ) {
        return switch ( operatorName ) {
            case AND -> o -> o.stream().map( e -> String.format( "(%s)", e ) ).collect( Collectors.joining( " AND " ) );
            case DIVIDE -> handleDivide( operatorName, operands, returnType );
            case DIVIDE_INTEGER -> o -> String.format( "%s / %s", o.get( 0 ), o.get( 1 ) );
            case EQUALS, CYPHER_EQUALS, IS_DISTINCT_FROM -> o -> String.format( "%s = %s", o.get( 0 ), o.get( 1 ) );
            case GREATER_THAN -> o -> String.format( "%s > %s", o.get( 0 ), o.get( 1 ) );
            case GREATER_THAN_OR_EQUAL -> o -> String.format( "%s >= %s", o.get( 0 ), o.get( 1 ) );
            case LESS_THAN -> o -> String.format( "%s < %s", o.get( 0 ), o.get( 1 ) );
            case LESS_THAN_OR_EQUAL -> o -> String.format( "%s <= %s", o.get( 0 ), o.get( 1 ) );
            case MINUS -> o -> String.format( "%s - %s", o.get( 0 ), o.get( 1 ) );
            case MULTIPLY -> o -> String.format( "%s * %s", o.get( 0 ), o.get( 1 ) );
            case NOT_EQUALS, CYPHER_NOT_EQUALS, IS_NOT_DISTINCT_FROM -> o -> String.format( "%s <> %s", o.get( 0 ), o.get( 1 ) );
            case OR -> o -> o.stream().map( e -> String.format( "(%s)", e ) ).collect( Collectors.joining( " OR " ) );
            case PLUS -> o -> String.format( "%s + %s", o.get( 0 ), o.get( 1 ) );
            case IS_NOT_NULL -> o -> String.format( "%s IS NOT NULL ", o.get( 0 ) );
            case IS_NULL -> o -> String.format( "%s IS NULL", o.get( 0 ) );
            case IS_NOT_TRUE, IS_FALSE -> o -> String.format( "NOT %s", o.get( 0 ) );
            case IS_TRUE, IS_NOT_FALSE -> o -> String.format( "%s", o.get( 0 ) );
            case IS_EMPTY -> o -> String.format( "%s = []", o.get( 0 ) );
            case IS_NOT_EMPTY -> o -> String.format( "%s <> []", o.get( 0 ) );
            case EXISTS -> o -> String.format( "exists(%s)", o.get( 0 ) );
            case NOT -> o -> String.format( "NOT %s", o.get( 0 ) );
            case UNARY_MINUS -> o -> String.format( "-%s", o.get( 0 ) );
            case UNARY_PLUS -> o -> o.get( 0 );
            case COALESCE -> o -> "coalesce(" + String.join( ", ", o ) + ")";
            case NOT_LIKE -> handleLike( operands, true );
            case CYPHER_LIKE -> handleLike( operands, false );
            case STARTS_WITH -> o -> o.get( 0 ) + " STARTS WITH " + o.get( 1 );
            case ENDS_WITH -> o -> o.get( 0 ) + " ENDS WITH " + o.get( 1 );
            case CYPHER_CONTAINS -> o -> o.get( 0 ) + " CONTAINS " + o.get( 1 );
            case LIKE -> handleLike( operands, false );
            case POWER -> o -> String.format( "%s^%s", o.get( 0 ), o.get( 1 ) );
            case SQRT -> o -> String.format( "sqrt(%s)", o.get( 0 ) );
            case MOD -> o -> o.get( 0 ) + " % " + o.get( 1 );
            case LOG10 -> o -> String.format( "log10(toFloat(%s))", o.get( 0 ) );
            case ABS -> o -> String.format( "abs(toFloat(%s))", o.get( 0 ) );
            case ACOS -> o -> String.format( "acos(toFloat(%s))", o.get( 0 ) );
            case ASIN -> o -> String.format( "asin(toFloat(%s))", o.get( 0 ) );
            case ATAN -> o -> String.format( "atan(toFloat(%s))", o.get( 0 ) );
            case ATAN2 -> o -> String.format( "atan2(toFloat(%s), toFloat(%s))", o.get( 0 ), o.get( 1 ) );
            case COS -> o -> String.format( "cos(toFloat(%s))", o.get( 0 ) );
            case COT -> o -> String.format( "cot(toFloat(%s))", o.get( 0 ) );
            case RADIANS -> o -> String.format( "radians(toFloat(%s))", o.get( 0 ) );
            case ROUND -> {
                if ( operands.size() == 1 ) {
                    yield o -> String.format( "round(toFloat(%s))", o.get( 0 ) );
                } else {
                    yield o -> String.format( "round(toFloat(%s), toInteger(%s))", o.get( 0 ), o.get( 1 ) );
                }
            }
            case SIGN -> o -> String.format( "sign(toFloat(%s))", o.get( 0 ) );
            case SIN -> o -> String.format( "sin(toFloat(%s))", o.get( 0 ) );
            case TAN -> o -> String.format( "tan(toFloat(%s))", o.get( 0 ) );
            case CAST -> handleCast( operands );
            case ITEM -> o -> String.format( "%s[toInteger(%s - 1)]", o.get( 0 ), o.get( 1 ) );
            case ARRAY_VALUE_CONSTRUCTOR, CYPHER_LIST_CONSTRUCTOR -> o -> "[" + String.join( ", ", o ) + "]";
            case CYPHER_EXTRACT_FROM_PATH -> o -> o.get( 0 );
            case CYPHER_ADJUST_EDGE -> o -> String.format( "%s%s%s", o.get( 1 ), o.get( 0 ), o.get( 2 ) );
            case CYPHER_REMOVE_LABELS -> Object::toString;
            case CYPHER_SET_LABELS -> o -> {
                String name = o.get( 0 );
                for ( int i = 1; i < o.size(); i++ ) {
                    name += ":" + o.get( i );
                }
                return name;
            };
            case CYPHER_SET_PROPERTIES -> throw new GenericRuntimeException( "No values should land here" );
            case CYPHER_SET_PROPERTY -> o -> String.format( "%s.%s = %s", o.get( 0 ), maybeUnquote( o.get( 1 ) ), o.get( 2 ) );
            case CYPHER_EXTRACT_PROPERTY -> o -> String.format( "%s.%s", o.get( 0 ), propertyIdentifier( operands.get( 1 ) ) );
            case CYPHER_EXTRACT_ID -> o -> String.format( " %s.id ", o.get( 0 ) );
            case CYPHER_HAS_PROPERTY -> o -> String.format( " EXISTS(%s.%s) ", o.get( 0 ), propertyIdentifier( operands.get( 1 ) ) );
            case COUNT -> o -> String.format( "count(%s)", String.join( ",", o ) );
            case AVG -> o -> String.format( "avg(%s)", o.get( 0 ) );
            case MIN -> o -> String.format( "min(%s)", o.get( 0 ) );
            case MAX -> o -> String.format( "max(%s)", o.get( 0 ) );
            case CYPHER_POINT -> handlePoint( operands, returnType, beforeFields );
            case DISTANCE_NEO4J -> o -> String.format( "distance(%s, %s)", o.get( 0 ), o.get( 1 ) );
            case CYPHER_WITHIN_BBOX -> o -> String.format( "point.withinBBox(%s, %s, %s)", o.get( 0 ), o.get( 1 ), o.get( 2 ) );
            default -> null;
        };

    }

    static String maybeUnquote( String key ) {
        return key.startsWith( "'" ) && key.endsWith( "'" ) ? key.substring( 1, key.length() - 1 ) : key;
    }

    private static Function1<List<String>, String> handleCast( List<RexNode> operands ) {
        if ( operands.get( 0 ).getType().getPolyType() == PolyType.DATE ) {
            return null;
        }
        return o -> o.get( 0 );
    }

    static Function1<List<String>, String> handlePoint( List<RexNode> operands, AlgDataType returnType, List<AlgDataTypeField> beforeFields ) {
        // return point( { argName1: argValue1, argName2: argValue2 } )
        List<String> arguments = new ArrayList<>();
        for ( int i = 0; i < operands.size(); i += 2 ) {
            RexNode argName = operands.get( i );
            RexNode argValue = operands.get( i + 1 );

            if ( argName instanceof RexLiteral argNameLiteral && argValue instanceof RexLiteral argValueLiteral ) {
                if ( argNameLiteral.value == null ) {
                    // Unknown value, we are done.
                    break;
                }
                String arg = argNameLiteral.value.toString() + ":" + rexAsString( argValueLiteral, null, true );
                arguments.add( arg );
            }

            if ( argName instanceof RexLiteral argNameLiteral &&
                    argValue instanceof RexCall cypherExtractProperty &&
                    cypherExtractProperty.getOperator().getOperatorName() == OperatorName.CYPHER_EXTRACT_PROPERTY ) {
                if ( argNameLiteral.value == null ) {
                    // Unknown value, we are done.
                    break;
                }

                ArrayList<String> cypherExtractPropertyOperands = new ArrayList<String>( 2 );
                for ( int operandIndex = 0; operandIndex < cypherExtractProperty.operands.size(); operandIndex++ ) {
                    RexNode operand = cypherExtractProperty.operands.get( operandIndex );

                    if ( operand instanceof RexIndexRef rexIndexRef && !beforeFields.isEmpty() ) {
                        for ( AlgDataTypeField field : beforeFields ) {
                            if ( field.getIndex() == rexIndexRef.getIndex() ) {
                                cypherExtractPropertyOperands.add( field.getName() );
                                break;
                            }
                        }
                    } else {
                        cypherExtractPropertyOperands.add( maybeUnquote( operand.toString() ) );
                    }
                }
                String path = String.join( ".", cypherExtractPropertyOperands );

                String arg = argNameLiteral.value.toString() + ":" + path;
                arguments.add( arg );
            }

        }

        return o -> "point({" + String.join( ",", arguments ) + "})";
    }

    static Function1<List<String>, String> handleDivide( OperatorName operatorName, List<RexNode> operands, AlgDataType returnType ) {
        if ( PolyType.APPROX_TYPES.contains( returnType.getPolyType() ) ) {
            return o -> String.format( "toFloat(%s) / %s", o.get( 0 ), o.get( 1 ) );
        }
        return o -> String.format( "toInteger(toFloat(%s) / %s)", o.get( 0 ), o.get( 1 ) );
    }

    static Function1<List<String>, String> handleLike( List<RexNode> operands, boolean negate ) {
        if ( operands.get( 1 ).isA( Kind.DYNAMIC_PARAM ) ) {
            return null;
        }

        Function1<List<String>, String> func = o -> {
            String rendered = o.get( 1 );
            if ( rendered == null ) {
                return o.get( 0 ) + " =~ null";
            }
            String pattern = operands.get( 1 ) instanceof RexLiteral literal
                    ? literal.value.asString().value
                    : maybeUnquote( rendered );
            return o.get( 0 ) + " =~ " + quoteStringLiteral( getAsRegex( pattern ) );
        };
        if ( operands.get( 1 ).isA( Kind.INPUT_REF ) ) {
            func = o -> String.format( "%s = %s", o.get( 0 ), o.get( 1 ) );
        }
        if ( negate ) {
            Function1<List<String>, String> finalFunc = func;
            func = o -> String.format( " NOT (%s)", finalFunc.apply( o ) );
        }
        return func;
    }

    static String getAsRegex( String like ) {
        String adjusted = like.replace( "\\.", "." );
        //adjusted = adjusted.replace( ".", "_dot_" );
        adjusted = adjusted.replace( "\\*", "*" );
        adjusted = adjusted.replace( "*", "_star_" );
        adjusted = adjusted.replace( "%", ".*" );
        //adjusted = adjusted.replace( ".", "_" );
        adjusted = adjusted.replace( "_dot_", "." );
        adjusted = adjusted.replace( "_star_", "*" );
        return adjusted;
    }

    static boolean supports( Filter r ) {
        if ( r.getTraitSet().contains( ModelTrait.GRAPH ) ) {
            return false;
        }
        NeoSupportVisitor visitor = new NeoSupportVisitor();
        r.getCondition().accept( visitor );
        return visitor.supports;
    }

    static boolean supports( Project p ) {
        if ( p.getTraitSet().contains( ModelTrait.GRAPH ) ) {
            return false;
        }

        if ( p.getTupleType().getFieldNames().stream().anyMatch( n -> n.matches( "^[0-9].*" ) ) ) {
            return false;
        }

        NeoSupportVisitor visitor = new NeoSupportVisitor();
        p.getProjects().forEach( project -> project.accept( visitor ) );
        return visitor.supports && !UnsupportedRexCallVisitor.containsModelItem( p.getProjects() );
    }


    public static boolean isSqlIntegerCastTarget( PolyType type ) {
        return type == PolyType.TINYINT || type == PolyType.SMALLINT || type == PolyType.INTEGER;
    }

    static Object fixParameterValue( PolyValue value, NestedPolyType type, boolean isNested ) {
        if ( value == null ) {
            return null;
        }
        if ( type == null ) {
            return value;
        }

        if ( value.isNumber() ) {
            if ( type.getType() == PolyType.DECIMAL ) {
                return value.asNumber().bigDecimalValue().toPlainString();
            }
        }
        if ( value.isList() ) {
            if ( isNested || value.asList().stream().anyMatch( e -> e == null || e.isNull() ) ) {
                return value.toTypedJson();
            }
            return value.asList().value.stream().map( e -> fixParameterValue( e, type.asList().types.get( 0 ), true ) ).toList();
        }

        return switch ( type.getType() ) {
            case DATE, TIME, TIMESTAMP -> value.asTemporal().getMillisSinceEpoch();
            case DOCUMENT -> value.asDocument().toTypedJson();
            case TINYINT, INTEGER, SMALLINT -> value.asNumber().IntValue();
            case BIGINT -> value.asNumber().LongValue();
            case VARCHAR, TEXT, CHAR -> value.asString().value;
            case BOOLEAN -> value.asBoolean().value;
            case BINARY, VARBINARY, FILE, IMAGE, VIDEO, AUDIO -> value.asBinary().value;
            case FLOAT, REAL, DOUBLE -> value.asNumber().doubleValue();
            case DECIMAL -> value.asNumber().bigDecimalValue();
            case GEOMETRY -> {
                if ( value.asGeometry().isPoint() ) {
                    PolyPoint point = value.asGeometry().asPoint();
                    yield new PointValue( new InternalPoint2D( point.getSRID(), point.getX(), point.getY() ) );
                } else {
                    yield value.asGeometry().toWKT();
                }
            }
            case ARRAY -> value.asList().value.stream().map( e -> {
                if ( isNested ) {
                    return e.toTypedJson();
                }
                return fixParameterValue( e, type.asList().types.get( 0 ), true );
            } ).toList();
            default -> throw new NotImplementedException( "Poly to Neo4j value" );
        };
    }

    @Getter
    class NeoSupportVisitor extends RexVisitorImpl<Void> {

        private boolean supports;
        private final boolean graph;


        public NeoSupportVisitor() {
            this( false );
        }


        public NeoSupportVisitor( boolean graph ) {
            super( true );
            this.graph = graph;
            this.supports = true;
        }


        @Override
        public Void visitCall( RexCall call ) {
            if ( !graph && requiresRelationalEvaluation( call ) ) {
                supports = false;
                return null;
            }
            if ( graph && readsEscapedGraphKey( call ) ) {
                // Decode user keys from both legacy and escaped Neo4j records in the Enumerable engine.
                supports = false;
            }
            if ( graph && ordersGraphValues( call ) ) {
                // Polypheny orders graph elements by their stored IDs, which need not follow Neo4j's internal IDs.
                supports = false;
            }
            // Graph mutations in a projection construct values for the row writer.
            // Their native spelling is a SET/REMOVE clause, never a return expression.
            switch ( call.op.getOperatorName() ) {
                case CYPHER_SET_PROPERTY, CYPHER_SET_PROPERTIES, CYPHER_SET_LABELS, CYPHER_REMOVE_LABELS, CYPHER_REMOVE_PROPERTY -> supports = false;
                default -> {
                    if ( NeoUtil.getOpAsNeo( call.op.getOperatorName(), call.operands, call.type, List.of() ) == null ) {
                        supports = false;
                    }
                    if ( call.op.getOperatorName() == OperatorName.CYPHER_LIST_CONSTRUCTOR
                            && needsGraphValueDecoding( call.type.getComponentType().getPolyType() ) ) {
                        // The native decoder cannot recover the original types inside a heterogeneous list.
                        supports = false;
                    }
                    if ( graph && call.operands.stream().anyMatch( operand -> needsGraphValueDecoding( operand.getType().getPolyType() ) )
                            && call.op.getOperatorName() != OperatorName.IS_NULL && call.op.getOperatorName() != OperatorName.IS_NOT_NULL ) {
                        supports = false;
                    }
                }
            }
            return super.visitCall( call );
        }


        private static boolean requiresRelationalEvaluation( RexCall call ) {
            return switch ( call.op.getOperatorName() ) {
                // The Cypher translation elides these casts and the Neo4j reader expects a number.
                case CAST -> RexUtil.changesCharacterWidth( call ) || PolyType.CHAR_TYPES.contains( call.operands.get( 0 ).getType().getPolyType() )
                        && isSqlIntegerCastTarget( call.type.getPolyType() );
                // Cypher division has different numeric and failure semantics from SQL division.
                case DIVIDE, DIVIDE_INTEGER -> true;
                default -> false;
            };
        }


        private static boolean readsEscapedGraphKey( RexCall call ) {
            return switch ( call.op.getOperatorName() ) {
                case CYPHER_EXTRACT_PROPERTY, CYPHER_HAS_PROPERTY -> call.operands.get( 1 ) instanceof RexLiteral literal
                        && literal.value != null && literal.value.isString() && requiresEscapedGraphKey( literal.value.asString().value );
                default -> false;
            };
        }


        private static boolean ordersGraphValues( RexCall call ) {
            return switch ( call.op.getOperatorName() ) {
                case LESS_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL,
                        CYPHER_LESS_THAN, CYPHER_LESS_THAN_OR_EQUAL, CYPHER_GREATER_THAN, CYPHER_GREATER_THAN_OR_EQUAL ->
                        call.operands.stream().anyMatch( operand -> isStructuralGraphType( operand.getType().getPolyType() ) );
                default -> false;
            };
        }


        @Override
        public Void visitLiteral( RexLiteral literal ) {
            if ( literal.getPolyType() == PolyType.BINARY || literal.getPolyType() == PolyType.VARBINARY
                    || literal.getPolyType() == PolyType.DECIMAL ) {
                // Native Cypher literals do not preserve byte arrays or exact decimals.
                supports = false;
            }
            if ( graph && containsGraphValueRequiringDecoding( literal.value ) ) {
                // Keep the type of map and temporal literals in the Enumerable engine.
                supports = false;
            }
            if ( literal.getType() instanceof ArrayType arrayType && arrayType.getDimension() < 1 ) {
                // The native result decoder needs a declared dimension to decode arrays.
                supports = false;
            }
            return super.visitLiteral( literal );
        }


        private static boolean containsGraphValueRequiringDecoding( PolyValue value ) {
            return value != null && (isGraphTemporal( value.getType() ) || value instanceof PolyMap<?, ?>
                    || value instanceof PolyList<?> list && list.stream().anyMatch( NeoSupportVisitor::containsGraphValueRequiringDecoding ));
        }

    }

}

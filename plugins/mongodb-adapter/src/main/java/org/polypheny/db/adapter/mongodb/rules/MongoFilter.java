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

package org.polypheny.db.adapter.mongodb.rules;

import com.google.common.collect.ImmutableList;
import com.mongodb.client.gridfs.GridFSBucket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.NotImplementedException;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.locationtech.jts.geom.Coordinate;
import org.polypheny.db.adapter.mongodb.MongoAlg;
import org.polypheny.db.adapter.mongodb.bson.BsonDynamic;
import org.polypheny.db.adapter.mongodb.bson.BsonFunctionHelper;
import org.polypheny.db.adapter.mongodb.bson.BsonKeyValue;
import org.polypheny.db.adapter.mongodb.bson.MongoDocumentSerializer;
import org.polypheny.db.adapter.mongodb.util.RexToMongoTranslator;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.core.Filter;
import org.polypheny.db.algebra.metadata.AlgMetadataQuery;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.nodes.Operator;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgOptCost;
import org.polypheny.db.plan.AlgOptUtil;
import org.polypheny.db.plan.AlgPlanner;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexDynamicParam;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNameRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.sql.language.fun.SqlItemOperator;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.spatial.PolyGeometry;
import org.polypheny.db.type.entity.spatial.PolyLinearRing;
import org.polypheny.db.type.entity.spatial.PolyPoint;
import org.polypheny.db.util.BsonUtil;
import org.polypheny.db.util.JsonBuilder;


/**
 * Implementation of a {@link org.polypheny.db.algebra.core.Filter}
 * relational expression in MongoDB.
 */
public class MongoFilter extends Filter implements MongoAlg {

    public MongoFilter( AlgCluster cluster, AlgTraitSet traitSet, AlgNode child, RexNode condition ) {
        super( cluster, traitSet, child, condition );
        assert getConvention() == CONVENTION;
        assert getConvention() == child.getConvention();
    }


    @Override
    public AlgOptCost computeSelfCost( AlgPlanner planner, AlgMetadataQuery mq ) {
        return super.computeSelfCost( planner, mq ).multiplyBy( 0.1 );
    }


    @Override
    public MongoFilter copy( AlgTraitSet traitSet, AlgNode input, RexNode condition ) {
        return new MongoFilter( getCluster(), traitSet, input, condition );
    }


    @Override
    public void implement( Implementor implementor ) {
        implementor.visitChild( 0, getInput() );
        Translator translator = new Translator( MongoRules.mongoFieldNames( getTupleType() ), getTupleType(), implementor, getModel() == DataModel.RELATIONAL );

        if ( condition.getKind() == Kind.MQL_NEAR ) {
            // $near, $nearSphere and $geoNear are not allowed in an aggregation pipeline, which is why we cannot translate them inside the match stage.
            // Instead, we will translate them into a $geoNear stage.
            translator.translateNearAsGeoNear( condition, implementor );
        } else if ( condition.getKind() == Kind.MQL_GEO_NEAR ) {
            // Translate $geoNear to $geoNear, without a match stage.
            translator.translateGeoNear( condition, implementor );
        } else {
            translator.translateMatch( condition, implementor );
        }
    }


    /**
     * Translates {@link RexNode} expressions into MongoDB expression strings.
     */
    static class Translator {

        final JsonBuilder builder = new JsonBuilder();
        private final List<String> fieldNames;
        private final AlgDataType rowType;
        private final List<BsonDocument> ors = new ArrayList<>();
        private final GridFSBucket bucket;
        private final BsonDocument preProjections = new BsonDocument();
        private final Implementor implementor;
        private final boolean relational;
        private Map<String, List<BsonValue>> map = new HashMap<>();
        private RexNode tempElem = null;

        private String modifier = null;


        Translator( List<String> fieldNames, AlgDataType rowType, Implementor implementor, boolean relational ) {
            this.relational = relational;
            this.builder.setMongo( true );
            this.fieldNames = fieldNames;
            this.rowType = rowType;
            this.bucket = implementor.bucket;
            this.implementor = implementor;
        }


        public static BsonDocument getFilter( BsonDocument filter ) {
            if ( filter.size() != 1 ) {
                return filter;
            }
            String key = filter.keySet().iterator().next();
            BsonValue value = filter.values().iterator().next();
            if ( !key.equals( "$or" ) && !key.equals( "$and" ) ) {
                return filter;
            }

            if ( !value.isArray() || value.asArray().size() != 1 ) {
                return filter;
            }
            return getFilter( value.asArray().get( 0 ).asDocument() );
        }


        private void translateMatch( RexNode condition, Implementor implementor ) {
            BsonDocument value = translateFinalOr( condition );
            if ( !value.isEmpty() ) {
                if ( !preProjections.isEmpty() ) {
                    implementor.add( null, MongoAlg.Implementor.toJson( new BsonDocument( "$addFields", preProjections ) ) );
                }

                implementor.filter.add( value );
                implementor.add( null, MongoAlg.Implementor.toJson( new BsonDocument( "$match", getFilter( value ) ) ) );
            }

        }


        private BsonDocument translateFinalOr( RexNode condition ) {
            for ( RexNode node : AlgOptUtil.disjunctions( condition ) ) {
                Map<String, List<BsonValue>> shallowCopy = new HashMap<>( this.map );
                this.map = new HashMap<>();
                translateAnd( node );

                String op = "$or";
                if ( modifier != null ) {
                    // we have a negation and have to flip the operator
                    op = modifier.equals( "$not" ) ? "$and" : "$or";
                }

                mergeMaps( this.map, shallowCopy, op );
                this.map = shallowCopy;
            }

            return removeUnnecessaryGate( asConditionDocument( this.map ) ).asDocument();
        }


        private BsonValue removeUnnecessaryGate( BsonValue raw ) {
            BsonValue value = raw;
            if ( raw.isDocument() ) {
                BsonDocument document = raw.asDocument();
                if ( document.size() == 1 && (document.getFirstKey().equals( "$and" ) || document.getFirstKey().equals( "$or" )) && document.get( document.getFirstKey() ).isArray() && document.get( document.getFirstKey() ).asArray().size() == 1 ) {
                    return removeUnnecessaryGate( document.get( document.getFirstKey() ).asArray().get( 0 ) );
                } else {
                    BsonDocument newDoc = new BsonDocument();
                    document.forEach( ( key, operand ) -> newDoc.append( key, switch ( key ) {
                        // Comparison operands and expression literals can contain ordinary fields named $and or $or.
                        case "$eq", "$ne", "$lt", "$lte", "$gt", "$gte", "$literal" -> operand;
                        default -> removeUnnecessaryGate( operand );
                    } ) );
                    value = newDoc;
                }


            } else if ( raw.isArray() ) {
                List<BsonValue> values = new ArrayList<>();
                for ( BsonValue v : raw.asArray() ) {
                    values.add( removeUnnecessaryGate( v ) );
                }
                value = new BsonArray( values );
            }
            return value;

        }


        private BsonDocument asConditionDocument( Map<String, List<BsonValue>> map ) {
            if ( map.isEmpty() ) {
                return new BsonDocument();
            }
            BsonDocument doc = new BsonDocument();
            List<BsonValue> ands = new ArrayList<>();
            for ( Entry<String, List<BsonValue>> entry : map.entrySet() ) {
                if ( entry.getValue().size() == 1 && !entry.getKey().equals( "$or" ) && !entry.getKey().equals( "$and" ) ) {
                    doc.put( entry.getKey(), entry.getValue().get( 0 ) );
                } else if ( entry.getKey().equals( "$or" ) || entry.getKey().equals( "$and" ) ) {
                    doc.put( entry.getKey(), new BsonArray( entry.getValue() ) );
                } else {
                    ands.addAll( entry.getValue().stream().map( e -> new BsonDocument( entry.getKey(), e ) ).toList() );
                }
            }
            if ( !ands.isEmpty() ) {
                doc.put( "$and", new BsonArray( ands ) );
            }
            return doc;
        }


        private BsonValue asCondition( List<BsonValue> bsonValues, String key ) {
            if ( bsonValues.size() == 1 ) {
                return bsonValues.get( 0 );
            } else {
                if ( key.equals( "$and" ) ) {
                    return new BsonDocument( key, new BsonArray( bsonValues ) );
                } else {
                    return new BsonDocument( "$or", new BsonArray( bsonValues ) );
                }

            }
        }


        /**
         * Translates a condition that may be an AND of other conditions. Gathers together conditions that apply to the same field.
         */
        private void translateAnd( RexNode node0 ) {
            for ( RexNode node : AlgOptUtil.conjunctions( node0 ) ) {
                Map<String, List<BsonValue>> shallowCopy = new HashMap<>( this.map );
                this.map = new HashMap<>();
                translateMatch2( node );
                String op = "$and";
                if ( modifier != null ) {
                    // we have a negation and have to flip the operator
                    op = "$or";
                }
                mergeMaps( this.map, shallowCopy, op );
                this.map = shallowCopy;
            }
        }


        private void translateMatch2( RexNode node ) {
            switch ( node.getKind() ) {
                case EQUALS:
                    translateBinary( null, null, (RexCall) node );
                    return;
                case LESS_THAN:
                    translateBinary( "$lt", "$gt", (RexCall) node );
                    return;
                case LESS_THAN_OR_EQUAL:
                    translateBinary( "$lte", "$gte", (RexCall) node );
                    return;
                case NOT_EQUALS:
                    translateBinary( "$ne", "$ne", (RexCall) node );
                    return;
                case GREATER_THAN:
                    translateBinary( "$gt", "$lt", (RexCall) node );
                    return;
                case GREATER_THAN_OR_EQUAL:
                    translateBinary( "$gte", "$lte", (RexCall) node );
                    return;
                case IS_NOT_NULL:
                    translateIsNull( (RexCall) node, true );
                    return;
                case IS_NULL:
                    translateIsNull( (RexCall) node, false );
                    return;
                case LIKE:
                    translateLike( (RexCall) node );
                    return;
                case MQL_SIZE_MATCH:
                    translateSize( (RexCall) node );
                    return;
                case MQL_REGEX_MATCH:
                    translateRegex( (RexCall) node );
                    return;
                case MQL_TYPE_MATCH:
                    translateTypeMatch( (RexCall) node );
                    return;
                case MQL_ELEM_MATCH:
                    translateElemMatch( (RexCall) node );
                    return;
                case MQL_GEO_INTERSECTS:
                    translateGeoIntersects( (RexCall) node );
                    return;
                case MQL_GEO_WITHIN:
                    translateGeoWithin( (RexCall) node );
                    return;
                case MQL_NEAR:
                    translateNear( (RexCall) node );
                    return;
                case IS_NOT_TRUE:
                    translateIsTrue( (RexCall) node, true );
                    return;
                case IS_TRUE:
                    translateIsTrue( (RexCall) node, false );
                    return;
                case NOT:
                case IS_FALSE:
                    translateNot( (RexCall) node );
                    return;
                case OR:
                    translateOr( (RexCall) node );
                    return;
                case MQL_EXISTS:
                    translateExists( (RexCall) node );
                    return;
                case DYNAMIC_PARAM:
                    translateBooleanDyn( (RexDynamicParam) node );
                    return;
                case INPUT_REF:
                    // means is true
                    attachCondition( "$eq", getParamAsKey( node ), new BsonBoolean( true ) );
                    return;
                default:
                    throw new AssertionError( "cannot translate " + node );
            }
        }


        /**
         * Single true or false statements are handled with function logic
         * e.g. SELECT * FROM table where true
         *
         * @param node the dynamic boolean operation
         */
        private void translateBooleanDyn( RexDynamicParam node ) {
            assert node.getType().getPolyType() == PolyType.BOOLEAN;
            String name = getRandomName();
            preProjections.put( name, new BsonDynamic( node ) );
            attachCondition( null, "$expr", new BsonDocument(
                    "$function",
                    new BsonDocument()
                            .append( "body", new BsonString( "function(val){ return val }" ) )
                            .append( "args", new BsonArray( Collections.singletonList( new BsonString( "$" + name ) ) ) )
                            .append( "lang", new BsonString( "js" ) ) ) );
        }


        private void translateOr( RexCall node ) {
            for ( RexNode operand : node.operands ) {
                Map<String, List<BsonValue>> shallowCopy = new HashMap<>( this.map );
                this.map = new HashMap<>();
                translateNode( operand );
                mergeMaps( this.map, shallowCopy, "$or" );
                this.map = shallowCopy;
            }
        }


        private void translateNot( RexCall node ) {
            Map<String, List<BsonValue>> shallowCopy = new HashMap<>( this.map );
            this.map = new HashMap<>();

            this.modifier = "$not";

            if ( node.operands.size() == 1 ) {
                translateNode( node.operands.get( 0 ) );
            } else {
                translateMatch2( node );
            }

            this.modifier = null;

        }


        private void translateNode( RexNode node0 ) {
            if ( node0.getKind() == Kind.AND ) {
                translateAnd( node0 );
            } else if ( node0.getKind() == Kind.OR ) {
                translateFinalOr( node0 );
            } else {
                translateMatch2( node0 );
            }
        }


        private void mergeMaps( Map<String, List<BsonValue>> newValueMap, Map<String, List<BsonValue>> finalValueMap, String op ) {
            if ( !op.equals( "$or" ) && !op.equals( "$and" ) ) {
                for ( Entry<String, List<BsonValue>> values : newValueMap.entrySet() ) {
                    BsonValue entry = asCondition( values.getValue(), values.getKey() );
                    if ( finalValueMap.containsKey( values.getKey() ) ) {
                        finalValueMap.get( values.getKey() ).add( new BsonDocument( op, entry ) );
                    } else {
                        List<BsonValue> bsons = new ArrayList<>();
                        bsons.add( new BsonDocument( op, entry ) );
                        finalValueMap.put( values.getKey(), bsons );
                    }
                }
            } else {
                List<BsonValue> ors = new ArrayList<>();

                for ( Entry<String, List<BsonValue>> entry : newValueMap.entrySet() ) {
                    switch ( entry.getKey() ) {
                        case "$or" -> ors.addAll( entry.getValue() );
                        case "$and" -> ors.add( new BsonDocument( "$and", new BsonArray( entry.getValue() ) ) );
                        case "$not" -> ors.add( new BsonDocument( entry.getKey(), new BsonArray( entry.getValue() ) ) );
                        default -> {
                            List<BsonValue> ands = new ArrayList<>();
                            for ( BsonValue value : entry.getValue() ) {
                                ands.add( new BsonDocument( entry.getKey(), value ) );
                            }
                            if ( ands.size() == 1 ) {
                                ors.add( ands.get( 0 ) );
                            } else {
                                ors.add( new BsonDocument( "$and", new BsonArray( ands ) ) );
                            }
                        }
                    }
                }

                if ( finalValueMap.containsKey( op ) ) {
                    if ( !op.equals( "$and" ) ) {
                        finalValueMap.get( op ).addAll( ors );
                    } else {
                        finalValueMap.get( op ).add( new BsonDocument( "$or", new BsonArray( ors ) ) );
                    }

                } else {
                    if ( !op.equals( "$and" ) ) {
                        finalValueMap.put( op, ors );
                    } else {
                        finalValueMap.put( op, new ArrayList<>( Collections.singletonList( new BsonDocument( "$or", new BsonArray( ors ) ) ) ) );
                    }
                }
            }
        }


        /**
         * Normally, negation can be handled by just prefixing with "$not":
         * key: value -> $not:{key:value}
         * <p>
         * but especially for complex queries it has to be pushed into the statement
         * key: value -> key:{$not:value}
         *
         * @param entry the child entry, which is negated
         * @return the transformed value
         */
        private BsonValue negate( BsonValue entry ) {
            // tryPushDown changes the structure of entry
            // and we need a clean copy if push down does not work
            BsonValue copy = copy( entry );
            if ( !tryPushDown( entry ) ) {
                if ( (!entry.isDocument() && !entry.isArray()) || entry instanceof BsonDynamic ) {
                    return new BsonDocument( "$ne", copy );
                } else {
                    return new BsonDocument( "$not", copy );
                }
            }
            return entry;
        }


        private BsonValue copy( BsonValue entry ) {
            BsonDocument doc = new BsonDocument();
            doc.put( "_temp", entry );
            String json = doc.toJson( JsonWriterSettings.builder().outputMode( JsonMode.EXTENDED ).build() );
            doc = BsonDocument.parse( json );
            return doc.get( "_temp" );
        }


        private boolean tryPushDown( BsonValue entry ) {
            boolean successful = false;
            if ( entry instanceof BsonDynamic ) {
                return false;
            } else if ( entry.isDocument() ) {
                List<String> toRemove = new ArrayList<>();
                for ( Entry<String, BsonValue> valueEntry : entry.asDocument().entrySet() ) {
                    // functions are structured like documents, and we cannot push it into them
                    if ( valueEntry.getKey().equals( "$function" ) ) {
                        return false;
                    }
                    if ( !valueEntry.getKey().startsWith( "$" ) ) {
                        if ( (!valueEntry.getValue().isDocument() && !valueEntry.getValue().isArray()) || valueEntry.getValue() instanceof BsonDynamic ) {
                            entry.asDocument().put( valueEntry.getKey(), new BsonDocument( "$ne", valueEntry.getValue() ) );
                        } else {
                            entry.asDocument().put( valueEntry.getKey(), new BsonDocument( "$not", valueEntry.getValue() ) );
                        }

                        successful = true;
                    } else {
                        String opposite = null;
                        if ( valueEntry.getKey().equals( "$and" ) ) {
                            opposite = "$or";
                        } else if ( valueEntry.getKey().equals( "$or" ) ) {
                            opposite = "$and";
                        }
                        if ( opposite != null ) {
                            if ( entry.asDocument().containsKey( opposite ) ) {
                                BsonValue child = entry.asDocument().get( opposite );
                                if ( child.isArray() ) {
                                    child.asArray().add( valueEntry.getValue() );
                                } else {
                                    entry.asDocument().put( opposite, new BsonArray( Arrays.asList( child, valueEntry.getValue() ) ) );
                                }

                            } else {
                                entry.asDocument().put( opposite, valueEntry.getValue() );
                            }
                            toRemove.add( valueEntry.getKey() );
                        }

                        successful |= tryPushDown( valueEntry.getValue() );
                    }
                }

                toRemove.forEach( k -> entry.asDocument().remove( k ) );

            } else if ( entry.isArray() ) {
                for ( BsonValue value : entry.asArray() ) {
                    successful |= tryPushDown( value );
                }
            }

            return successful;
        }


        private void translateExists( RexCall node ) {
            assert node.operands.size() == 3; // where / if exists / key
            assert node.operands.get( 0 ) instanceof RexIndexRef;
            String key = getParamAsKey( node.operands.get( 0 ) );

            if ( node.operands.get( 1 ).isA( Kind.DYNAMIC_PARAM ) ) {
                BsonDynamic identifier = new BsonDynamic( node.operands.get( 2 ).unwrap( RexDynamicParam.class )
                        .orElseThrow() )
                        .setPolyFunction( "joinPoint" )
                        .adjustType( PolyType.VARCHAR );
                BsonKeyValue keyValue = new BsonKeyValue( identifier, new BsonDocument().append( "$exists", new BsonDynamic( node.operands.get( 1 ).unwrapOrThrow( RexDynamicParam.class ) ) ) );
                attachCondition( null, keyValue.placeholderKey, keyValue );
            } else if ( node.operands.get( 2 ).unwrap( RexCall.class ).isPresent() ) {
                key += "." + ((RexCall) node.operands.get( 2 ))
                        .operands
                        .stream()
                        .map( o -> ((RexLiteral) o).value.asString().value )
                        .collect( Collectors.joining( "." ) );
                attachCondition( "$exists", key, BsonBoolean.valueOf( node.operands.get( 1 ).unwrapOrThrow( RexLiteral.class ).value.asBoolean().value ) );
            }

        }


        /**
         * Translate a Kind.DOC_ELEM_MATCH condition into the Bson format "$elemMatch":[<query1>,<query2>,,,]
         *
         * @param node the untranslated DOC_ELEM_MATCH
         */
        private void translateElemMatch( RexCall node ) {
            if ( node.operands.size() == 3 ) {
                String field = getParamAsKey( node.operands.get( 0 ) );
                String filter = getLiteralAs( node, 2, value -> value.asString().value );
                attachCondition( "$elemMatch", field, BsonDocument.parse( filter ) );
                return;
            }
            if ( node.operands.size() != 2 ) {
                return;
            }

            Map<String, List<BsonValue>> shallowCopy = new HashMap<>( this.map );
            this.map = new HashMap<>();

            this.tempElem = node.operands.get( 0 );

            translateNode( node.operands.get( 1 ) );

            this.tempElem = null;

            mergeMaps( this.map, shallowCopy, "$elemMatch" );
            this.map = shallowCopy;

        }


        /**
         * Translates a {@link Kind#MQL_TYPE_MATCH } to its {"$type": 3} form
         *
         * @param node the untranslated node
         */
        private void translateTypeMatch( RexCall node ) {
            if ( node.operands.size() != 2 || node.operands.get( 0 ).unwrap( RexNameRef.class ).isEmpty() ) {
                return;
            }

            String key = MongoRules.translateDocValueAsKey( rowType, node.operands.get( 0 ).unwrapOrThrow( RexNameRef.class ) );

            if ( node.operands.get( 1 ).unwrap( RexCall.class ).isPresent() ) {
                List<BsonInt32> types = ((RexCall) node.operands.get( 1 )).operands
                        .stream()
                        .map( el -> ((RexLiteral) el).value.asNumber().intValue() )
                        .map( BsonInt32::new )
                        .toList();
                attachCondition( "$type", key, new BsonArray( types ) );
            } else if ( node.operands.get( 1 ).isA( Kind.DYNAMIC_PARAM ) ) {
                attachCondition( "$type", key, new BsonDynamic( (RexDynamicParam) node.operands.get( 1 ) ) );
            }


        }


        /**
         * Translates a {@link Kind#EXISTS } to its {"$exists": true} form
         *
         * @param node the untranslated node
         */
        private void translateRegex( RexCall node ) {
            if ( node.operands.size() != 6 ) {
                return;
            }
            String left = getParamAsKey( node.operands.get( 0 ) );
            if ( node.isA( Kind.DYNAMIC_PARAM ) ) {
                throw new GenericRuntimeException( "translation of " + node + " is not possible with MongoFilter" );
            }
            String value = getLiteralAs( node, 1, p -> p.asString().value );
            boolean isInsensitive = getLiteralAs( node, 2, p -> p.asBoolean().value );
            boolean isMultiline = getLiteralAs( node, 3, p -> p.asBoolean().value );
            boolean doesIgnoreWhitespace = getLiteralAs( node, 4, p -> p.asBoolean().value );
            boolean allowsDot = getLiteralAs( node, 5, p -> p.asBoolean().value );

            String options = (isInsensitive ? "i" : "")
                    + (isMultiline ? "m" : "")
                    + (doesIgnoreWhitespace ? "x" : "")
                    + (allowsDot ? "s" : "");

            attachCondition( null, left, new BsonRegularExpression( value, options ) );

        }


        private void translateGeoWithin( RexCall node ) {
            String left = getParamAsKey( node.operands.get( 0 ) );
            PolyGeometry filterGeometry = getLiteralAs( node, 1, PolyValue::asGeometry );
            double distance = getLiteralAs( node, 2, p -> p.asDouble().doubleValue() );

            // If we have an SRID we either have a GeoJSON object or a $centerSphere operand.
            if ( filterGeometry.getSRID() != 0 ) {

                // $centerSphere
                if ( distance > 0 ) {
                    BsonDocument centerSphere = new BsonDocument();
                    BsonArray array = new BsonArray();
                    PolyPoint point = filterGeometry.asPoint();
                    BsonArray pointArray = new BsonArray();
                    pointArray.add( new BsonDouble( point.getX() ) );
                    pointArray.add( new BsonDouble( point.getY() ) );
                    array.add( pointArray );
                    array.add( new BsonDouble( distance ) );

                    centerSphere.put( "$centerSphere", array );
                    BsonDocument geoWithin = new BsonDocument();
                    geoWithin.put( "$geoWithin", centerSphere );
                    attachCondition( null, left, geoWithin );
                    return;
                }
                // GeoJSON
                else {
                    BsonDocument geometry = new BsonDocument();
                    geometry.put( "$geometry", BsonDocument.parse( filterGeometry.toJson() ) );
                    BsonDocument geoWithin = new BsonDocument();
                    geoWithin.put( "$geoWithin", geometry );
                    attachCondition( null, left, geoWithin );
                    return;
                }

            } else {
                // $sphere
                if ( distance > 0 ) {
                    BsonDocument center = new BsonDocument();
                    BsonArray array = new BsonArray();
                    PolyPoint point = filterGeometry.asPoint();
                    BsonArray pointArray = new BsonArray();
                    pointArray.add( new BsonDouble( point.getX() ) );
                    pointArray.add( new BsonDouble( point.getY() ) );
                    array.add( pointArray );
                    array.add( new BsonDouble( distance ) );

                    center.put( "$center", array );
                    BsonDocument geoWithin = new BsonDocument();
                    geoWithin.put( "$geoWithin", center );
                    attachCondition( null, left, geoWithin );
                    return;
                }

                // $box, $polygon
                if ( filterGeometry.isPolygon() ) {
                    PolyLinearRing linearRing = filterGeometry.asPolygon().getExteriorRing();
                    Coordinate[] coordinates = linearRing.getJtsGeometry().getCoordinates();

                    BsonDocument polygon = new BsonDocument();
                    BsonArray coordinateArray = new BsonArray();
                    for ( Coordinate coordinate : coordinates ) {
                        BsonArray coordinatePair = new BsonArray();
                        coordinatePair.add( new BsonDouble( coordinate.getX() ) );
                        coordinatePair.add( new BsonDouble( coordinate.getY() ) );
                        coordinateArray.add( coordinatePair );
                    }
                    polygon.put( "$polygon", coordinateArray );

                    BsonDocument geoWithin = new BsonDocument();
                    geoWithin.put( "$geoWithin", polygon );
                    attachCondition( null, left, geoWithin );
                    return;
                }
            }

            // Something went wrong. Either we did not handle all cases, or the input is not as expected,
            // and should never have been parsed correctly in the first place.
            throw new GenericRuntimeException( "Cannot translate $geoWithin to MongoDB query." );
        }


        private void translateNearAsGeoNear( RexNode condition, Implementor implementor ) {
            BsonDocument value = translateFinalOr( condition );
            if ( !value.isEmpty() ) {
                if ( !preProjections.isEmpty() ) {
                    implementor.add( null, MongoAlg.Implementor.toJson( new BsonDocument( "$addFields", preProjections ) ) );
                }

                BsonValue near = value.getDocument( value.getFirstKey() ).get( "$near" );
                String fieldName = value.getFirstKey();
                if ( near.isDocument() ) {
                    // Point is specified as GeoJSON -> Create a 2dsphere index
                    implementor.indexAndIndexType.add( "%s\n2dsphere".formatted( fieldName ) );
                } else if ( near.isArray() ) {
                    // Point is specified as legacy coordiantes -> Create a 2d index
                    implementor.indexAndIndexType.add( "%s\n2d".formatted( fieldName ) );
                } else {
                    throw new NotImplementedException( "Unexpected value for $near." );
                }

                final String distanceField = "__temp_%s".formatted( UUID.randomUUID().toString() );
                BsonDocument geoNearOptions = new BsonDocument();
                geoNearOptions.put( "distanceField", new BsonString( distanceField ) );
                geoNearOptions.put( "key", new BsonString( fieldName ) );
                geoNearOptions.put( "near", near );
                implementor.add( null, MongoAlg.Implementor.toJson( new BsonDocument( "$geoNear", geoNearOptions ) ) );
                implementor.add( null, MongoAlg.Implementor.toJson( new BsonDocument( "$unset", new BsonString( distanceField ) ) ) );
            }

        }


        private void translateGeoNear( RexNode condition, Implementor implementor ) {
            if ( !(condition instanceof RexCall node) ) {
                throw new GenericRuntimeException( "Was expecting MQL_GEO_NEAR to be of type RexCall" );
            }

            assert node.operands.size() == 8;
            PolyGeometry nearGeometry = getLiteralAs( node, 0, PolyValue::asGeometry );
            RexNameRef distanceField = (RexNameRef) node.operands.get( 1 );
            PolyDouble distanceMultiplier = getLiteralAs( node, 2, PolyValue::asDouble );
            RexNameRef includeLocs = (RexNameRef) node.operands.get( 3 );
            PolyString key = getLiteralAs( node, 4, PolyValue::asString );
            PolyDouble maxDistance = getLiteralAs( node, 5, PolyValue::asDouble );
            PolyDouble minDistance = getLiteralAs( node, 6, PolyValue::asDouble );
            RexNode query = node.operands.get( 7 );

            BsonDocument geoNearOptions = new BsonDocument();
            // Required
            geoNearOptions.put( "distanceField", new BsonString( distanceField.name ) );
            if ( nearGeometry.getSRID() == 0 ) {
                // We have no SRID -> Use legacy coordinates like this:
                // $near: [ 0, 0 ]
                BsonDocument leftBody = new BsonDocument();
                BsonArray legacyCoordinates = new BsonArray();
                legacyCoordinates.add( new BsonDouble( nearGeometry.asPoint().getX() ) );
                legacyCoordinates.add( new BsonDouble( nearGeometry.asPoint().getY() ) );
                geoNearOptions.put( "near", legacyCoordinates );
            } else {
                // We have an SRID. This could be because of two cases:
                // We use $nearSphere with legacy coordinates OR We use $near or $nearSphere with a GeoJSON object
                // In both cases can we convert the object to a GeoJSON object
                geoNearOptions.put( "near", BsonDocument.parse( nearGeometry.toJson() ) );
            }

            // Optional
            if ( distanceMultiplier.getValue() > 1.0 ) {
                geoNearOptions.put( "distanceMultiplier", new BsonDouble( distanceMultiplier.getValue() ) );
            }
            if ( !includeLocs.name.isEmpty() ) {
                geoNearOptions.put( "includeLocs", new BsonString( includeLocs.name ) );
            }
            if ( !key.getValue().isEmpty() ) {
                geoNearOptions.put( "key", new BsonString( key.getValue() ) );
                // If the user specified which field should be used for the query, then we can create the index
                // if it does not exist. If there is no index, and key is not set, the operation will fail.
                // Normally this field is used if there are multiple indexes, so that we can decide which to use.
                implementor.indexAndIndexType.add(
                        "%s\n%s".formatted( key.getValue(), nearGeometry.getSRID() == 0 ? "2d" : "2dsphere" )
                );
            }
            if ( maxDistance.getValue() != -1.0 ) {
                geoNearOptions.put( "maxDistance", new BsonDouble( maxDistance.getValue() ) );
            }
            if ( minDistance.getValue() != -1.0 ) {
                geoNearOptions.put( "minDistance", new BsonDouble( minDistance.getValue() ) );
            }

            if ( query instanceof RexCall ) {
                // TODO RB: Query is wrongly converted to JSON. Double gets converted to String.
                //   MQL_GTE(RexNameRef(names=[num], index=Optional.empty), 2) => {"num": {"$gte": "2"}}
                BsonDocument queryDocument = translateFinalOr( query );
                geoNearOptions.put( "query", queryDocument );
            }

            implementor.add( null, MongoAlg.Implementor.toJson( new BsonDocument( "$geoNear", geoNearOptions ) ) );
        }


        private void translateNear( RexCall node ) {
            assert node.operands.size() == 4;
            String left = getParamAsKey( node.operands.get( 0 ) );
            PolyGeometry filterGeometry = getLiteralAs( node, 1, PolyValue::asGeometry );
            PolyNumber minDistance = getLiteralAs( node, 2, p -> (PolyNumber) p );
            PolyNumber maxDistance = getLiteralAs( node, 3, p -> (PolyNumber) p );

            if ( filterGeometry.getSRID() == 0 ) {
                // We have no SRID -> Use legacy coordinates like this:
                // $near: [ 0, 0 ]
                BsonDocument leftBody = new BsonDocument();
                BsonArray legacyCoordinates = new BsonArray();
                legacyCoordinates.add( new BsonDouble( filterGeometry.asPoint().getX() ) );
                legacyCoordinates.add( new BsonDouble( filterGeometry.asPoint().getY() ) );
                leftBody.put( "$near", legacyCoordinates );

                // Only $minDistance is allowed when $near is used with legacy coordinates.
                if ( !maxDistance.isInteger() || maxDistance.intValue() != -1 ) {
                    leftBody.put( "$maxDistance", BsonUtil.getAsBson( maxDistance, maxDistance.type, bucket ) );
                }

                // Executing this query requires the 2d index to be created on the 'left' field.
                attachCondition( null, left, leftBody );
                return;
            } else {
                // We have an SRID. This could be because of two cases:
                // We use $nearSphere with legacy coordinates OR We use $near or $nearSphere with a GeoJSON object
                // In both cases can we convert the object to a GeoJSON object
                BsonDocument leftBody = new BsonDocument();
                BsonDocument near = new BsonDocument();
                leftBody.put( "$near", near );
                near.put( "$geometry", BsonDocument.parse( filterGeometry.toJson() ) );

                if ( !minDistance.isInteger() || minDistance.intValue() != -1 ) {
                    near.put( "$minDistance", BsonUtil.getAsBson( minDistance, minDistance.type, bucket ) );
                }
                if ( !maxDistance.isInteger() || maxDistance.intValue() != -1 ) {
                    near.put( "$maxDistance", BsonUtil.getAsBson( maxDistance, maxDistance.type, bucket ) );
                }

                // Executing this query requires the 2dsphere index to be created on the 'left' field.
                attachCondition( null, left, leftBody );
                return;
            }
        }


        private void translateGeoIntersects( RexCall node ) {
            String left = getParamAsKey( node.operands.get( 0 ) );
            PolyGeometry filterGeometry = getLiteralAs( node, 1, PolyValue::asGeometry );
            BsonDocument geometry = new BsonDocument();
            geometry.put( "$geometry", BsonDocument.parse( filterGeometry.toJson() ) );
            BsonDocument geoWithin = new BsonDocument();
            geoWithin.put( "$geoIntersects", geometry );
            attachCondition( null, left, geoWithin );
        }


        private <E> E getLiteralAs( RexCall node, int pos, Function<PolyValue, E> transformer ) {
            return transformer.apply( node.operands.get( pos ).unwrapOrThrow( RexLiteral.class ).value );
        }


        private void translateSize( RexCall node ) {
            if ( node.operands.size() != 2 ) {
                return;
            }
            String left = getParamAsKey( node.operands.get( 0 ) );
            BsonValue value = getParamAsValue( node.operands.get( 1 ) );
            attachCondition( null, left, new BsonDocument( "$size", value ) );

        }


        private String getParamAsKey( RexNode node ) {
            if ( node.isA( Kind.INPUT_REF ) ) {
                return rowType.getFieldNames().get( ((RexIndexRef) node).getIndex() );
            } else {
                return MongoRules.translateDocValueAsKey( rowType, (RexNameRef) node );
            }
        }


        @Nullable
        private BsonValue getParamAsValue( RexNode node ) {
            if ( node.isA( Kind.INPUT_REF ) ) {
                return new BsonString( "$" + rowType.getFieldNames().get( ((RexIndexRef) node).getIndex() ) );
            } else if ( node.isA( Kind.DYNAMIC_PARAM ) ) {
                return new BsonDynamic( (RexDynamicParam) node );
            } else if ( node.isA( Kind.LITERAL ) ) {
                return BsonUtil.getAsBson( (RexLiteral) node, bucket );
            }
            return null;
        }


        /**
         * Translates a {@link Kind#LIKE } to its {"$regex": /$val/} form
         *
         * @param call the untranslated node
         */
        private void translateLike( RexCall call ) {
            final RexNode left = call.operands.get( 0 );
            final RexNode right = call.operands.get( 1 );

            switch ( right.getKind() ) {
                case DYNAMIC_PARAM:
                    attachCondition( null, getPhysicalName( (RexIndexRef) left ),
                            new BsonDynamic( (RexDynamicParam) right ).setIsRegex( true ) );
                    break;

                case LITERAL:
                    attachCondition( null, getPhysicalName( (RexIndexRef) left ),
                            BsonUtil.replaceLikeWithRegex( ((RexLiteral) right).getValue().asString().value ) );
                    break;

                case INPUT_REF:
                    attachCondition( null, "$expr", new BsonDocument(
                            "$eq",
                            new BsonArray(
                                    Arrays.asList(
                                            new BsonString( "$" + getPhysicalName( (RexIndexRef) left ) ),
                                            new BsonString( "$" + getPhysicalName( (RexIndexRef) right ) ) ) ) ) );

                    break;
                default:
                    throw new IllegalStateException( "Unexpected value: " + right.getKind() );
            }
        }


        private void translateIsNull( RexCall node, boolean isInverted ) {
            final RexNode single = node.operands.get( 0 );
            if ( single.getKind() == Kind.INPUT_REF ) {
                String name = getParamAsKey( single );
                String op = isInverted ? "$ne" : "$eq";
                attachCondition( op, name, new BsonNull() );
                return;
            }

            throw new RuntimeException( "translation of " + node + " is not possible with MongoFilter" );
        }


        private void translateIsTrue( RexCall node, boolean isInverted ) {
            final RexNode single = node.operands.get( 0 );
            if ( single instanceof RexCall ) {
                if ( single.isA( Kind.INPUT_REF ) ) {
                    attachCondition( "$eq", getParamAsKey( single ), new BsonBoolean( !isInverted ) );
                } else {
                    if ( isInverted ) {
                        translateNot( (RexCall) single );
                    } else {
                        translateMatch2( single );
                    }
                }
                return;
            }

            BsonValue field;
            BsonBoolean trueBool = new BsonBoolean( true );
            String randomName = getRandomName();
            if ( single.isA( Kind.LITERAL ) && single.getType().getPolyType() == PolyType.BOOLEAN ) {
                field = new BsonBoolean( ((RexLiteral) single).value.asBoolean().value );
                this.preProjections.put( randomName, field );

                attachCondition( isInverted ? "$ne" : "$eq", randomName, trueBool );
                return;
            } else if ( single.isA( Kind.DYNAMIC_PARAM ) ) {
                field = new BsonDynamic( (RexDynamicParam) single );
                this.preProjections.put( randomName, field );

                attachCondition( isInverted ? "$ne" : "$eq", randomName, trueBool );
                return;
            }

            throw new RuntimeException( "translation of " + node + " is not possible with MongoFilter" );
        }


        /**
         * Translates a call to a binary operator, reversing arguments if necessary.
         */
        private void translateBinary( String op, String rop, RexCall call ) {
            OperatorName operator = call.getOperator().getOperatorName();
            if ( operator != null && OperatorName.MQL_EXPR_COMPARISONS.contains( operator ) ) {
                translateExprComparison( call );
                return;
            }
            final RexNode left = call.operands.get( 0 );
            final RexNode right = call.operands.get( 1 );
            if ( relational && (call.getKind() == Kind.EQUALS || call.getKind() == Kind.NOT_EQUALS)
                    && (PolyType.TEXT_TYPES.contains( left.getType().getPolyType() ) || PolyType.TEXT_TYPES.contains( right.getType().getPolyType() ))
                    && (translateSqlTextComparison( call.getKind(), left, right ) || translateSqlTextComparison( call.getKind(), right, left )) ) {
                return;
            }
            boolean b = translateBinary2( op, left, right );
            if ( b ) {
                return;
            }
            b = translateBinary2( rop, right, left );
            if ( b ) {
                return;
            }

            b = translateArray( op, left, right );
            if ( b ) {
                return;
            }

            b = translateArray( op, right, left );
            if ( b ) {
                return;
            }

            b = translateExpr( op, left, right );
            if ( b ) {
                return;
            }

            if ( left.isA( Kind.NAME_INDEX_REF ) ) {
                b = translateDocValue( op, left.unwrapOrThrow( RexNameRef.class ), right );
                if ( b ) {
                    return;
                }
            }

            throw new AssertionError( "cannot translate op " + op + " call " + call );
        }


        private boolean translateSqlTextComparison( Kind kind, RexNode left, RexNode right ) {
            if ( !(left instanceof RexIndexRef field) ) {
                return false;
            }
            String name = getPhysicalName( field );
            boolean equal = (kind == Kind.EQUALS) == (modifier == null);
            String op = equal ? "$eq" : "$ne";
            List<BsonValue> predicates = new ArrayList<>();
            if ( right instanceof RexIndexRef other ) {
                String otherName = getPhysicalName( other );
                predicates.add( new BsonDocument( otherName, new BsonDocument( "$ne", BsonNull.VALUE ) ) );
                predicates.add( new BsonDocument( "$expr", new BsonDocument( op, new BsonArray(
                        List.of( new BsonString( "$" + name ), new BsonString( "$" + otherName ) ) ) ) ) );
            } else if ( right instanceof RexDynamicParam || right instanceof RexLiteral ) {
                BsonValue value = right instanceof RexLiteral literal && (literal.value == null || literal.value.isNull())
                        ? BsonNull.VALUE : getItem( right );
                // Leave the indexed field comparison in the selector. A bound NULL cannot satisfy
                // either SQL comparison; MongoDB's native equality also matches a missing field.
                predicates.add( new BsonDocument( name, new BsonDocument( op, value ) ) );
                if ( !equal ) {
                    predicates.add( new BsonDocument( "$expr", new BsonDocument( "$ne", new BsonArray(
                            List.of( new BsonDocument( "$literal", value ), BsonNull.VALUE ) ) ) ) );
                }
            } else {
                return false;
            }
            predicates.add( new BsonDocument( name, new BsonDocument( "$ne", BsonNull.VALUE ) ) );
            map.computeIfAbsent( "$and", ignored -> new ArrayList<>() ).addAll( predicates );
            return true;
        }


        private void translateExprComparison( RexCall call ) {
            BsonDocument expression = exprComparison( call );
            // Here NOT is an aggregation expression inside $expr.
            BsonDocument condition = modifier == null ? expression : new BsonDocument( "$not", new BsonArray( List.of( expression ) ) );
            map.computeIfAbsent( "$expr", key -> new ArrayList<>() ).add( condition );
        }


        private BsonDocument exprComparison( RexCall call ) {
            String op = RexToMongoTranslator.expressionComparisonOperator( call.getKind() );
            return new BsonDocument( op, new BsonArray( call.operands.stream().map( this::translateExprOperand ).toList() ) );
        }


        private BsonValue translateExprOperand( RexNode operand ) {
            if ( operand instanceof RexCall call ) {
                OperatorName operator = call.getOperator().getOperatorName();
                if ( operator == OperatorName.MQL_EXPR_QUERY_VALUE ) {
                    return MongoRules.translateExprFieldReference( rowType, (RexNameRef) call.operands.get( 0 ) );
                }
                if ( operator == OperatorName.MQL_EXPR_ARRAY ) {
                    return new BsonArray( call.operands.stream().map( this::translateExprOperand ).toList() );
                }
                if ( operator == OperatorName.MQL_EXPR_DOCUMENT ) {
                    PolyList<PolyValue> names = ((RexLiteral) call.operands.get( 0 )).value.asList();
                    BsonDocument document = new BsonDocument();
                    for ( int i = 0; i < names.size(); i++ ) {
                        document.put( names.get( i ).asString().value, translateExprOperand( call.operands.get( i + 1 ) ) );
                    }
                    return document;
                }
                if ( operator != null && OperatorName.MQL_EXPR_COMPARISONS.contains( operator ) ) {
                    return exprComparison( call );
                }
            }
            return switch ( operand.getKind() ) {
                case INPUT_REF -> new BsonString( "$" + getPhysicalName( (RexIndexRef) operand ) );
                case NAME_INDEX_REF -> new BsonString( "$" + MongoRules.translateDocValueAsKey( rowType, (RexNameRef) operand ) );
                case LITERAL -> new BsonDocument( "$literal", MongoDocumentSerializer.serializeValue( ((RexLiteral) operand).value ) );
                case DYNAMIC_PARAM -> new BsonDocument( "$literal", new BsonDynamic( (RexDynamicParam) operand ) );
                default -> BsonDocument.parse( operand.accept( new RexToMongoTranslator( fieldNames, implementor, DataModel.DOCUMENT ) ) );
            };
        }


        private boolean translateExpr( String op, RexNode left, RexNode right ) {
            BsonValue l;
            BsonValue r;
            if ( left.isA( Kind.INPUT_REF ) ) {
                l = new BsonString( "$" + getPhysicalName( (RexIndexRef) left ) );
            } else if ( left.isA( Kind.NAME_INDEX_REF ) ) {
                l = new BsonString( "$" + MongoRules.translateDocValueAsKey( rowType, (RexNameRef) left ) );
            } else {
                return false;
            }

            if ( right.isA( Kind.INPUT_REF ) ) {
                r = new BsonString( "$" + getPhysicalName( (RexIndexRef) right ) );
            } else if ( right.isA( Kind.NAME_INDEX_REF ) ) {
                r = new BsonString( "$" + MongoRules.translateDocValueAsKey( rowType, (RexNameRef) right ) );
            } else {
                return false;
            }

            attachCondition( null, "$expr", new BsonDocument( Objects.requireNonNullElse( op, "$eq" ), new BsonArray( Arrays.asList( l, r ) ) ) );
            return true;

        }


        /**
         * Translate the given parameters as parts of arrays
         *
         * @param op the operation, which matches left to right
         * @param right the matching fields
         * @param left the condition
         * @return if the translation was successful
         */
        private boolean translateArray( String op, RexNode right, RexNode left ) {
            if ( right instanceof RexCall && left instanceof RexIndexRef ) {
                // $9 ( index ) -> [el1, el2]
                String name = getPhysicalName( (RexIndexRef) left );
                attachCondition( op, "$expr", translateCall( name, (RexCall) right ) );
                return true;
            } else if ( right instanceof RexCall && left instanceof RexLiteral ) {
                if ( right.isA( Kind.DISTANCE ) ) {
                    translateFunction( op, (RexCall) right, left );

                } else if ( right.isA( Kind.MOD ) ) {
                    return translateMod( (RexCall) right, left );

                } else {
                    // $9[1] -> el1
                    String name = getPhysicalName( (RexIndexRef) ((RexCall) right).operands.get( 0 ) );
                    // we have to adjust as mongodb arrays start at 0 and sql at 1
                    int pos = ((RexLiteral) ((RexCall) right).operands.get( 1 )).value.asInteger().value - 1;
                    translateOp2( null, name + "." + pos, (RexLiteral) left );
                }

                return true;
            }
            return false;
        }


        private boolean translateMod( RexCall node, RexNode comp ) {
            RexNode l = node.operands.get( 0 );
            RexNode r = node.operands.get( 1 );
            if ( l.isA( Kind.CAST ) ) {
                l = ((RexCall) l).operands.get( 0 );
            }
            if ( r.isA( Kind.CAST ) ) {
                r = ((RexCall) r).operands.get( 0 );
            }
            String name = getParamAsKey( l );
            BsonValue rNode = getParamAsValue( r );

            BsonValue compNode = getParamAsValue( comp );

            attachCondition( null, name,
                    new BsonDocument().append( "$mod", new BsonArray( Arrays.asList( rNode, compNode ) ) ) );

            return true;
        }


        /**
         * Translates the RexCall into its appropriate form
         * <p>
         * left:[right]
         *
         * @param left the corresponding field
         * @param right the matching clause
         * @return the condition in the form  e.g. left -> [{"$eq": 3}, {"$lt": 15}]
         */
        private BsonArray translateCall( String left, RexCall right ) {
            BsonArray array = new BsonArray();
            array.add( 0, new BsonString( "$" + left ) );
            array.add( getArray( right ) );
            return array;
        }


        /**
         * Translates the right side of an assignment
         *
         * @param right the matching side of a single the assignment
         * @return a single document, which represents the condition
         */
        private BsonDocument getArray( RexCall right ) {
            BsonArray array = new BsonArray( right.operands.stream().map( el -> {
                if ( el.isA( Kind.INPUT_REF ) ) {
                    return new BsonString( getPhysicalName( (RexIndexRef) el ) );
                } else if ( el.isA( Kind.DYNAMIC_PARAM ) ) {
                    return new BsonDynamic( (RexDynamicParam) el );
                } else if ( el.isA( Kind.LITERAL ) ) {
                    return BsonUtil.getAsBson( (RexLiteral) el, bucket );
                } else if ( el instanceof RexCall ) {
                    return getOperation( ((RexCall) el).op, ((RexCall) el).operands );
                } else {
                    throw new GenericRuntimeException( "Input in array is not translatable." );
                }
            } ).toList() );
            if ( right.op.getKind() == Kind.CAST ) {
                if ( array.size() == 1 ) {
                    return (BsonDocument) array.get( 0 );
                } else {
                    return new BsonDocument( "$and", array );
                }
            }
            return new BsonDocument( getOp( right.op ), array );
        }


        /**
         * Translates the multiple conditions, which belong to the given operation
         *
         * @param op the operation e.g. Kind.EQUALS, which translates to "$eq"
         * @param operands the fields, which have to match the given operation
         * @return the operations as a single value
         */
        private BsonValue getOperation( Operator op, ImmutableList<RexNode> operands ) {
            String operator = getOp( op );

            return new BsonDocument( operator, new BsonArray( operands.stream().map( this::getSingle ).toList() ) );

        }


        /**
         * Translates a single assign value.
         *
         * @param node the node to translate
         * @return the node in its BSON form
         */
        private BsonValue getSingle( RexNode node ) {
            if ( node.isA( Kind.LITERAL ) ) {
                return BsonUtil.getAsBson( (RexLiteral) node, bucket );
            } else if ( node.isA( Kind.DYNAMIC_PARAM ) ) {
                return new BsonDynamic( (RexDynamicParam) node );
            } else if ( node instanceof RexCall && ((RexCall) node).op.getKind() == Kind.CAST ) {
                return getSingle( ((RexCall) node).operands.get( 0 ) );
            } else {
                throw new RuntimeException( "operations need to consist of literals" );
            }
        }


        /**
         * Translate the operation to its BSON from
         *
         * @param op the operation to transform e.g. Kind.PLUS
         * @return The operation translated
         */
        private String getOp( Operator op ) {
            return switch ( op.getKind() ) {
                case PLUS -> "$add";
                case MINUS -> "$substr";
                case TIMES -> "$multiply";
                case DIVIDE -> "$divide";
                case ARRAY_VALUE_CONSTRUCTOR -> "$eq";
                default -> throw new GenericRuntimeException( "Sql operation is not supported" );
            };
        }


        /**
         * Tries to translate the given left, right combination to a BSON  function form
         *
         * @param op the operation, which specifies how left matches right
         * @param right the matching conditions
         * @param left the matching filed
         * @return if the translation was possible, with the given parameters
         */
        private boolean translateFunction( String op, RexCall right, RexNode left ) {
            String randomName = getRandomName();
            this.preProjections.put( randomName, BsonFunctionHelper.getFunction( right, rowType, implementor ) );

            return switch ( left.getKind() ) {
                case LITERAL -> {
                    attachCondition( op, randomName, BsonUtil.getAsBson( (RexLiteral) left, bucket ) );
                    yield true;
                }
                case DYNAMIC_PARAM -> {
                    attachCondition( op, randomName, new BsonDynamic( (RexDynamicParam) left ) );
                    yield true;
                }
                default -> false;
            };

        }


        /**
         * Returns a random name, which grows with increasing pre-projections.
         *
         * @return the name
         */
        private String getRandomName() {
            return "__temp" + preProjections.size();
        }


        /**
         * Translates a call to a binary operator. Returns whether successful.
         */
        private boolean translateBinary2( String op, RexNode left, RexNode right ) {
            return switch ( right.getKind() ) {
                case LITERAL -> translateLiteral( op, left, (RexLiteral) right );
                case DYNAMIC_PARAM -> translateDynamic( op, left, (RexDynamicParam) right );
                default -> false;
            };
        }


        /**
         * Translate a condition, which includes a RexLiteral
         *
         * @param op the operation, which defines how the condition has to match the field
         * @param left a general field, which is not yet identified
         * @param right a field, which is a RexLiteral
         * @return if the translation was possible
         */
        private boolean translateLiteral( String op, RexNode left, RexLiteral right ) {
            switch ( left.getKind() ) {
                case INPUT_REF:
                    translateOp2( op, getPhysicalName( (RexIndexRef) left ), right );
                    return true;

                case CAST:
                    return translateBinary2( op, ((RexCall) left).operands.get( 0 ), right );

                case OTHER_FUNCTION:
                    String itemName = MongoRules.isItem( (RexCall) left );
                    if ( itemName != null ) {
                        translateOp2( op, itemName, right );
                        return true;
                    }

                case MQL_QUERY_VALUE:
                    return translateDocValue( op, (RexNameRef) left, right );

                case ELEMENT_REF:
                    if ( this.tempElem != null ) {
                        translateOp2( op, getPhysicalName( (RexIndexRef) left ), right );
                        return false;
                    }

                    translateElemMatch( (RexCall) left );
                    return true;

                // fall through

                default:
                    return false;
            }
        }


        /**
         * Translates a field, which contains a RexDynamicParam
         *
         * @param op the operation, which describes how the left field has to match the RexDynamicParam
         * @param left a not yet identified condition
         * @param right the RexDynamicParam
         * @return if the translation was possible
         */
        private boolean translateDynamic( String op, RexNode left, RexDynamicParam right ) {
            return switch ( left.getKind() ) {
                case INPUT_REF -> {
                    attachCondition( op, getPhysicalName( (RexIndexRef) left ), new BsonDynamic( right ) );
                    yield true;
                }
                case ELEMENT_REF -> {
                    if ( this.tempElem == null ) {
                        yield false;
                    }
                    attachCondition( op, this.tempElem.unwrapOrThrow( RexNameRef.class ).getName(), new BsonDynamic( right ) );
                    yield true;
                }
                case DISTANCE -> translateFunction( op, (RexCall) left, right );
                case OTHER_FUNCTION -> translateItem( op, (RexCall) left, right );
                case MOD -> translateMod( (RexCall) left, right );
                case NAME_INDEX_REF -> translateDocValue( op, (RexNameRef) left, right );
                case CAST -> translateDynamic( op, ((RexCall) left).operands.get( 0 ), right );
                default -> false;
            };

        }


        /**
         * Translates a DOC_QUERY_VALUE ( document model )
         * to the correct BSON form
         *
         * @param op the operation, which specifies how the left has to match right
         * @param left
         * @param right the condition, which has to match the DOC_QUERY_VALUE
         * @return if the translation was successful
         */
        private boolean translateDocValue( String op, RexNameRef left, RexNode right ) {
            BsonValue item = right instanceof RexLiteral literal
                    && (literal.value == null || literal.value.isNull()
                    || literal.value instanceof PolyDocument || literal.value instanceof PolyList<?>)
                    ? MongoDocumentSerializer.serializeValue( literal.value )
                    : getItem( right );
            if ( item == null ) {
                return false;
            }

            // Keep literal document fields from being interpreted as selector operators after binding.
            attachCondition( Objects.requireNonNullElse( op, "$eq" ), MongoRules.translateDocValueAsKey( rowType, left ), item );
            return true;
        }


        /**
         * Tries to translate the given condition as a Kind.ITEM
         *
         * @param op the operation, which specifies how the left has to match right
         * @param left the unparsed ITEM
         * @param right the field to which the ITEM belongs
         * @return if the translation was successful
         */
        private boolean translateItem( String op, RexCall left, RexDynamicParam right ) {
            if ( left.op instanceof SqlItemOperator ) {
                RexNode l = left.operands.get( 0 );
                RexNode r = left.operands.get( 1 );

                if ( l.isA( Kind.INPUT_REF ) ) {
                    BsonValue item = getItem( r );
                    if ( item == null ) {
                        return false;
                    }
                    String name = getRandomName();
                    BsonArray array = new BsonArray(
                            Arrays.asList(
                                    new BsonString( "$" + getPhysicalName( (RexIndexRef) l ) ),
                                    new BsonDocument( "$add", new BsonArray( Arrays.asList( item, new BsonInt32( -1 ) ) ) ) ) );
                    this.preProjections.put( name, new BsonDocument( "$arrayElemAt", array ) );

                    attachCondition( null, name, new BsonDynamic( right ) );

                    return true;
                }
            }
            return false;
        }


        @Nullable
        private BsonValue getItem( RexNode r ) {
            BsonValue item;
            if ( r.isA( Kind.LITERAL ) ) {
                item = BsonUtil.getAsBson( (RexLiteral) r, bucket );
            } else if ( r.isA( Kind.DYNAMIC_PARAM ) ) {
                item = new BsonDynamic( (RexDynamicParam) r );
            } else if ( r.isA( Kind.NAME_INDEX_REF ) ) {
                item = MongoRules.translateDocValue( rowType, (RexNameRef) r );
            } else if ( r instanceof RexCall ) {
                item = getArray( (RexCall) r );
            } else {
                return null;
            }
            return item;
        }


        private String getPhysicalName( RexIndexRef input ) {
            String name = fieldNames.get( input.getIndex() );
            // DML (and also DDL) have to use the physical name, as they do not allow
            // to use projections beforehand
            if ( implementor.isDML() ) {
                if ( rowType != null && rowType.getFields().get( input.getIndex() ) != null ) {
                    name = rowType.getFields().get( input.getIndex() ).getPhysicalName();
                }
                return name;
            }
            implementor.physicalMapper.add( name );
            return name;
        }


        private void translateOp2( String op, String name, RexLiteral right ) {
            attachCondition( op, name, BsonUtil.getAsBson( right, bucket ) );
        }


        /**
         * Attaches the provided condition to the map of conditions
         *
         * @param op the used operation
         * @param name the key, which specifies the field
         * @param right specifies the condition, which matches name
         */
        private void attachCondition( String op, String name, BsonValue right ) {
            // right is a "single" statement, which needs an "$eq" for complex statements
            /*if ( op == null && ((!right.isDocument() && !right.isArray()) || right instanceof BsonDynamic) && !(right instanceof BsonRegularExpression) ) {
                op = "$eq";
            }*/
            // E.g.: {deptno: 100}
            BsonValue adjustedRight = right;

            if ( op != null ) {
                // E.g. {deptno: {$lt: 100}} which may later be combined with other conditions: E.g. {deptno: [$lt: 100, $gt: 50]}
                adjustedRight = new BsonDocument( op, adjustedRight );
            }

            if ( modifier != null ) {
                if ( adjustedRight instanceof BsonKeyValue ) {
                    // $op : {keyValue}
                    adjustedRight = ((BsonKeyValue) adjustedRight).wrapValue( v -> new BsonDocument( modifier, v ) );
                } else {
                    if ( !adjustedRight.isDocument() || (adjustedRight instanceof BsonDynamic dynamic && !dynamic.isRegex()) ) {
                        // $op : [value]
                        modifier = "$ne";
                    }
                    adjustedRight = new BsonDocument( modifier, adjustedRight );

                }
            }

            //E.g. {deptno: [$lt: 100, $gt: 50]}
            if ( map.containsKey( name ) ) {
                map.get( name ).add( adjustedRight );
            } else {
                map.put( name, new ArrayList<>( Collections.singletonList( adjustedRight ) ) );
            }

        }

    }

}


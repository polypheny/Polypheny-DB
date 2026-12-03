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

package org.polypheny.db.languages.mql2alg;

import static org.polypheny.db.type.entity.spatial.PolyGeometry.WGS_84;

import io.activej.common.tuple.Tuple2;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonNumber;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.PrecisionModel;
import org.polypheny.db.algebra.AlgCollation;
import org.polypheny.db.algebra.AlgCollations;
import org.polypheny.db.algebra.AlgFieldCollation;
import org.polypheny.db.algebra.AlgFieldCollation.Direction;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.constant.ResultKind;
import org.polypheny.db.algebra.core.CorrelationId;
import org.polypheny.db.algebra.core.LaxAggregateCall;
import org.polypheny.db.algebra.core.document.DocumentAggregate.OutputMode;
import org.polypheny.db.algebra.core.Values;
import org.polypheny.db.algebra.core.common.ConditionalExecute.Condition;
import org.polypheny.db.algebra.core.common.Modify;
import org.polypheny.db.algebra.core.common.Modify.Operation;
import org.polypheny.db.algebra.core.document.DocumentProject;
import org.polypheny.db.algebra.fun.AggFunction;
import org.polypheny.db.algebra.logical.common.LogicalConditionalExecute;
import org.polypheny.db.algebra.logical.common.LogicalStreamer;
import org.polypheny.db.algebra.logical.document.LogicalDocumentAggregate;
import org.polypheny.db.algebra.logical.document.LogicalDocumentFilter;
import org.polypheny.db.algebra.logical.document.LogicalDocumentModify;
import org.polypheny.db.algebra.logical.document.LogicalDocumentProject;
import org.polypheny.db.algebra.logical.document.LogicalDocumentScan;
import org.polypheny.db.algebra.logical.document.LogicalDocumentSort;
import org.polypheny.db.algebra.logical.document.LogicalDocumentUnwind;
import org.polypheny.db.algebra.logical.document.LogicalDocumentValues;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.catalog.entity.Entity;
import org.polypheny.db.catalog.entity.logical.LogicalCollection;
import org.polypheny.db.catalog.entity.logical.LogicalGraph;
import org.polypheny.db.catalog.entity.logical.LogicalGraph.SubstitutionGraph;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.functions.MqlFunctions;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.languages.mql.Mql.Type;
import org.polypheny.db.languages.mql.MqlAggregate;
import org.polypheny.db.languages.mql.MqlCollectionStatement;
import org.polypheny.db.languages.mql.MqlCount;
import org.polypheny.db.languages.mql.MqlDelete;
import org.polypheny.db.languages.mql.MqlFind;
import org.polypheny.db.languages.mql.MqlFindOneAndDelete;
import org.polypheny.db.languages.mql.MqlInsert;
import org.polypheny.db.languages.mql.MqlQueryStatement;
import org.polypheny.db.languages.mql.MqlUpdate;
import org.polypheny.db.nodes.Operator;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.processing.QueryContext.ParsedQueryContext;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexElementRef;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNameRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.schema.document.DocumentUtil;
import org.polypheny.db.schema.document.DocumentUtil.UpdateOperation;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.VectorType;
import org.polypheny.db.type.VectorType.ElementType;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyFloat;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.spatial.InvalidGeometryException;
import org.polypheny.db.type.entity.spatial.PolyGeometry;
import org.polypheny.db.util.BsonUtil;
import org.polypheny.db.util.Pair;


/**
 * Converter class, which transforms a MongoQL command in its MqlNode form to an equal AlgNode
 */
public class MqlToAlgConverter {

    private static final AtomicLong LAST_CURRENT_TIMESTAMP = new AtomicLong();

    public static final String MONGO = "mongo";
    private final static Map<String, Operator> mappings = new HashMap<>() {{
        put( "$lt", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_LT ) );
        put( "$gt", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_GT ) );
        put( "$lte", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_LTE ) );
        put( "$gte", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_GTE ) );
        put( "$eq", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_EQUALS ) );
        put( "$ne", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_NOT_EQUALS ) );
        put( "$in", OperatorRegistry.get( OperatorName.IN ) );
        put( "$nin", OperatorRegistry.get( OperatorName.NOT_IN ) );
        put( "$exists", OperatorRegistry.get( OperatorName.EXISTS ) );
    }};
    private final static List<String> operators = new ArrayList<>();
    private final static Map<String, List<Operator>> gates = new HashMap<>() {{
        put( "$and", Collections.singletonList( OperatorRegistry.get( OperatorName.AND ) ) );
        put( "$or", Collections.singletonList( OperatorRegistry.get( OperatorName.OR ) ) );
        put( "$nor", Arrays.asList( OperatorRegistry.get( OperatorName.AND ), OperatorRegistry.get( OperatorName.NOT ) ) );
        put( "$not", Collections.singletonList( OperatorRegistry.get( OperatorName.NOT ) ) );
    }};
    private final static Map<String, Operator> mathOperators = new HashMap<>() {{
        put( "$subtract", OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MINUS ) );
        put( "$add", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_ADD ) );
        put( "$multiply", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MULTIPLY ) );
        put( "$divide", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_DIVIDE ) );
        put( "$mod", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_MOD ) );
        put( "$pow", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_POWER ) );
        put( "$sum", OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_EXPR_SUM ) );
        put( "$literal", null );
    }};
    private static final Map<String, AggFunction> accumulators = new HashMap<>() {{
        //$addToSet
        put( "$avg", OperatorRegistry.getAgg( OperatorName.AVG ) );
        put( "$count", OperatorRegistry.getAgg( OperatorName.COUNT ) );
        put( "$first", OperatorRegistry.getAgg( OperatorName.FIRST_VALUE ) );
        put( "$last", OperatorRegistry.getAgg( OperatorName.LAST_VALUE ) );
        put( "$max", OperatorRegistry.getAgg( OperatorName.MAX ) );
        //$mergeObjects
        put( "$min", OperatorRegistry.getAgg( OperatorName.MIN ) );
        //$push
        put( "$stdDevPop", OperatorRegistry.getAgg( OperatorName.STDDEV_POP ) );
        put( "$stdDevSamp", OperatorRegistry.getAgg( OperatorName.STDDEV_SAMP ) );
        put( "$sum", OperatorRegistry.getAgg( OperatorName.SUM0 ) );
    }};
    private static final Map<String, Operator> singleMathOperators = new HashMap<>() {{
        put( "$abs", OperatorRegistry.get( OperatorName.ABS ) );
        put( "$acos", OperatorRegistry.get( OperatorName.ACOS ) );
        //singleMathOperators.put( "$acosh", StdOperatorRegistry.get( OperatorName.ACOSH ) );
        put( "$asin", OperatorRegistry.get( OperatorName.ASIN ) );
        put( "$atan", OperatorRegistry.get( OperatorName.ATAN ) );
        put( "$atan2", OperatorRegistry.get( OperatorName.ATAN2 ) );
        //singleMathOperators.put( "$atanh", StdOperatorRegistry.get( OperatorName.ATANH ) );
        put( "$ceil", OperatorRegistry.get( OperatorName.CEIL ) );
        put( "$cos", OperatorRegistry.get( OperatorName.COS ) );
        //singleMathOperators.put( "$cosh", StdOperatorRegistry.get( OperatorName.COSH ) );
        put( "$degreesToRadians", OperatorRegistry.get( OperatorName.DEGREES ) );
        put( "$floor", OperatorRegistry.get( OperatorName.FLOOR ) );
        put( "$ln", OperatorRegistry.get( OperatorName.LN ) );
        put( "$log", OperatorRegistry.get( OperatorName.LN ) );
        put( "$log10", OperatorRegistry.get( OperatorName.LOG10 ) );
        put( "$sin", OperatorRegistry.get( OperatorName.SIN ) );
        //singleMathOperators.put( "$sinh", StdOperatorRegistry.get( OperatorName.SINH ) );
        put( "$sqrt", OperatorRegistry.get( OperatorName.SQRT ) );
        put( "$tan", OperatorRegistry.get( OperatorName.TAN ) );
        //singleMathOperators.put( "$tanh", StdOperatorRegistry.get( OperatorName.TANH ) );
    }};


    static {
        operators.addAll( mappings.keySet() );
        operators.addAll( gates.keySet() );
        operators.addAll( mathOperators.keySet() );
        operators.addAll( singleMathOperators.keySet() );

        // special cases
        operators.add( "$type" );
        operators.add( "$expr" );
        operators.add( "$jsonSchema" );
        operators.add( "$all" );
        operators.add( "$elemMatch" );
        operators.add( "$size" );
    }


    private final Snapshot snapshot;
    private final AlgCluster cluster;
    private final AlgDataType any;
    private final AlgDataType nullableAny;
    private RexBuilder builder;
    private Optional<RexNode> subElement = Optional.empty();
    private long namespaceId;
    private boolean notActive = false;
    private boolean usesDocumentModel;
    private Entity entity;


    public MqlToAlgConverter( Snapshot snapshot, AlgCluster cluster ) {
        this.snapshot = snapshot;
        this.cluster = Objects.requireNonNull( cluster );
        this.any = this.cluster.getTypeFactory().createPolyType( PolyType.ANY );
        this.nullableAny = this.cluster.getTypeFactory().createTypeWithNullability( any, true );


        resetDefaults();
    }


    /**
     * <p>The returned {@link Tuple2} consists of an OperatorName and a boolean flag.</p>
     * <p>The flag {@code parameterizedDistance} indicates if the standard {@code DISTANCE(<target array>, <array to compare with>, <metric> [, <weights>])} operator is used or a special unparameterized version.</p>
     * <p>e.g. {@code L1_DISTANCE(<target array>, <array to compare with>)} is the unparameterized version for the standard {@code DISTANCE} with metric='L1'.</p>
     */
    private static @NotNull Tuple2<OperatorName, Boolean> getOperatorName( String metric ) {
        OperatorName distanceOpName;
        boolean parameterizedDistance = false;
        switch ( metric ) {
            case "L1" -> distanceOpName = OperatorName.L1_DISTANCE;
            case "L2" -> distanceOpName = OperatorName.L2_DISTANCE;
            case "INNER_PRODUCT" -> distanceOpName = OperatorName.INNER_PRODUCT_DISTANCE;
            case "COSINE" -> distanceOpName = OperatorName.COSINE_DISTANCE;
            case "HAMMING" -> distanceOpName = OperatorName.HAMMING_DISTANCE;
            case "JACCARD" -> distanceOpName = OperatorName.JACCARD_DISTANCE;
            case "L2SQUARED", "CHISQUARED" -> {
                distanceOpName = OperatorName.DISTANCE;
                parameterizedDistance = true;
            }
            default -> throw new GenericRuntimeException( String.format(
                    "Unsupported metric '%s' in $vectorSearch. Supported metrics are: L1, L2, INNER_PRODUCT, L2SQUARED, CHISQUARED, COSINE, HAMMING, JACCARD.",
                    metric ) );
        }
        return new Tuple2<>( distanceOpName, parameterizedDistance );
    }


    private static Coordinate convertArrayToCoordinate( BsonArray array ) {
        if ( array.size() != 2 ) {
            throw new GenericRuntimeException( "Coordinates need to be of the form [x,y]" );
        }
        double x = convertBsonValueToDouble( array.get( 0 ) );
        double y = convertBsonValueToDouble( array.get( 1 ) );
        return new Coordinate( x, y );
    }


    private static double convertBsonValueToDouble( BsonValue bsonValue ) {
        Double result = null;
        if ( bsonValue.isDouble() ) {
            result = bsonValue.asDouble().getValue();
        }
        if ( bsonValue.isInt32() ) {
            int intValue = bsonValue.asInt32().getValue();
            result = (double) intValue;
        }
        if ( bsonValue.isInt64() ) {
            long intValue = bsonValue.asInt64().getValue();
            result = (double) intValue;
        }
        if ( result == null ) {
            throw new GenericRuntimeException( "Legacy Coordinates needs to be of type INTEGER or DOUBLE." );
        }
        return result;
    }


    /**
     * This class is reused and has to reset these values each time this happens
     */
    private void resetDefaults() {
        notActive = false;
        subElement = Optional.empty();
        entity = null;
    }


    public AlgRoot convert( ParsedQueryContext context ) {
        resetDefaults();
        this.namespaceId = context.getNamespaceId();
        if ( context.getQueryNode().orElseThrow() instanceof MqlCollectionStatement ) {
            return convert( (MqlCollectionStatement) context.getQueryNode().orElseThrow() );
        }
        throw new GenericRuntimeException( "DML or DQL need a collection" );
    }


    /**
     * Converts the initial MongoQl by stepping through it iteratively
     *
     * @param query the query in MqlNode format
     * @return the {@link AlgNode} format of the initial query
     */
    public AlgRoot convert( MqlCollectionStatement query ) {
        Type kind = query.getMqlKind();
        this.entity = getEntity( query, namespaceId );

        AlgNode node = LogicalDocumentScan.create( cluster, entity );
        this.usesDocumentModel = true;

        AlgDataType rowType = entity.getTupleType();

        this.builder = new RexBuilder( cluster.getTypeFactory() );

        return switch ( kind ) {
            case FIND -> {
                AlgNode find = convertFind( (MqlFind) query, rowType, node );
                yield AlgRoot.of( find, find.getTupleType(), Kind.SELECT ).withResultKind( ResultKind.DOCUMENTS );
            }
            case COUNT -> {
                AlgNode count = convertCount( (MqlCount) query, rowType, node );
                yield AlgRoot.of( count, count.getTupleType(), Kind.SELECT ).withResultKind( ResultKind.DOCUMENTS );
            }
            case AGGREGATE -> {
                AlgNode aggregate = convertAggregate( (MqlAggregate) query, rowType, node );
                yield AlgRoot.of( aggregate, Kind.SELECT ).withResultKind( ResultKind.DOCUMENTS );
            }
            /// dmls
            case INSERT -> AlgRoot.of( convertInsert( (MqlInsert) query, entity, node ), Kind.INSERT );
            case DELETE -> AlgRoot.of( convertDelete( (MqlDelete) query, entity, node ), Kind.DELETE );
            case FIND_DELETE -> {
                AlgNode delete = convertFindOneAndDelete( (MqlFindOneAndDelete) query, entity, node );
                yield AlgRoot.of( delete, delete.getTupleType(), Kind.DELETE ).withResultKind( ResultKind.DOCUMENTS );
            }
            case UPDATE -> AlgRoot.of( convertUpdate( (MqlUpdate) query, entity, node ), Kind.UPDATE );
            default -> throw new IllegalStateException( "Unexpected value: " + kind );
        };
    }


    private Entity getEntity( MqlCollectionStatement query, long namespaceId ) {
        LogicalNamespace namespace = snapshot.getNamespace( namespaceId ).orElseThrow();

        Optional<LogicalCollection> optionalDoc = snapshot.doc().getCollection( namespace.id, query.getCollection() );
        if ( optionalDoc.isPresent() ) {
            return optionalDoc.get();
        }

        Optional<LogicalTable> optionalRel = snapshot.rel().getTable( namespace.id, query.getCollection() );
        if ( optionalRel.isPresent() ) {
            return optionalRel.get();
        }

        Optional<LogicalGraph> optionalGraph = snapshot.graph().getGraph( namespace.id );
        if ( optionalGraph.isPresent() ) {
            LogicalGraph graph = optionalGraph.get();
            return new SubstitutionGraph( graph.id, query.getCollection(), false, graph.caseSensitive, List.of( PolyString.of( query.getCollection() ) ) );
        }

        throw new GenericRuntimeException( "The used entity does not exist." );
    }


    /**
     * Starts converting a db.collection.update();
     */
    private AlgNode convertUpdate( MqlUpdate query, Entity entity, AlgNode node ) {
        if ( query.getCollation() != null && !query.getCollation().equals( new BsonDocument( "locale", new BsonString( "simple" ) ) ) ) {
            throw new GenericRuntimeException( "Update does not support a custom collation." );
        }
        if ( !query.getQuery().isEmpty() ) {
            node = convertQuery( query, entity.getTupleType(), node );
        }
        if ( query.isOnlyOne() ) {
            node = wrapLimit( node, 1 );
        }
        if ( query.isUsesPipeline() ) {
            node = convertReducedPipeline( query, entity.getTupleType(), node, entity );
        } else {
            node = translateUpdate( query, entity.getTupleType(), node, entity );
        }

        return node;
    }


    /**
     * Translates an update document
     * <p>
     * this method is implemented like the reduced update pipeline,
     * but in fact could be combined and therefore optimized a lot more
     */
    private AlgNode translateUpdate( MqlUpdate query, AlgDataType rowType, AlgNode node, Entity entity ) {
        validateUpdatePaths( query.getUpdate() );
        Map<String, List<RexNode>> updates = new HashMap<>();
        Map<String, RexNode> removes = new HashMap<>();
        Map<String, String> renames = new HashMap<>();

        UpdateOperation updateOp;
        for ( Entry<String, BsonValue> entry : query.getUpdate().asDocument().entrySet() ) {
            String op = entry.getKey();
            if ( !entry.getValue().isDocument() ) {
                throw new GenericRuntimeException( "After a update statement a document is needed" );
            }
            Map<String, RexNode> temp = new HashMap<>();
            switch ( op ) {
                case ("$currentDate"):
                    temp = translateCurrentDate( entry.getValue().asDocument() );
                    updateOp = UpdateOperation.REPLACE;
                    break;
                case "$inc":
                    temp = translateNumericUpdate( entry.getValue().asDocument(), rowType, OperatorName.MQL_UPDATE_INC, op );
                    updateOp = UpdateOperation.REPLACE;
                    break;
                case "$min":
                    temp = translateMinMax( entry.getValue().asDocument(), rowType, OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_UPDATE_MIN ) );
                    updateOp = UpdateOperation.REPLACE;
                    break;
                case "$max":
                    temp = translateMinMax( entry.getValue().asDocument(), rowType, OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_UPDATE_MAX ) );
                    updateOp = UpdateOperation.REPLACE;
                    break;
                case "$mul":
                    temp = translateNumericUpdate( entry.getValue().asDocument(), rowType, OperatorName.MQL_UPDATE_MUL, op );
                    updateOp = UpdateOperation.REPLACE;
                    break;
                case "$rename":
                    renames.putAll( translateRename( entry.getValue().asDocument() ) );
                    updateOp = UpdateOperation.RENAME;
                    break;
                case "$set":
                    for ( var field : entry.getValue().asDocument().entrySet() ) {
                        temp.put( field.getKey(), convertLiteral( field.getValue() ) );
                    }
                    updateOp = UpdateOperation.REPLACE;
                    break;
                /*case ("$setOnInsert"):
                    updates.putAll( translateSet(  ) );*/
                case "$unset":
                    temp = translateUnset( entry.getValue().asDocument() );
                    updateOp = UpdateOperation.REMOVE;
                    break;
                case "$addToSet":
                    temp = translateAddToSet( entry.getValue().asDocument(), rowType );
                    updateOp = UpdateOperation.REPLACE;
                    break;
                /*case "$pop":
                case "$pull":
                case "$push":
                case "$pullAll":
                case "$each": UNSUPPORTED
                case "$position":
                case "$slice":
                case "$sort":*/
                default:
                    throw new GenericRuntimeException( "The update operation is not supported." );
            }
            if ( updateOp == UpdateOperation.REPLACE ) {
                for ( Entry<String, RexNode> update : temp.entrySet() ) {
                    if ( !updates.containsKey( update.getKey() ) ) {
                        updates.put( update.getKey(), new ArrayList<>() );
                    }
                    updates.get( update.getKey() ).add( update.getValue() );
                }

            } else if ( updateOp == UpdateOperation.REMOVE ) {
                // value can only be removed once
                removes.putAll( temp );
            }
            // rename was already added

        }

        Map<String, RexNode> groupedUpdates = updates.entrySet().stream().collect( Collectors.toMap( Entry::getKey, e -> e.getValue().size() == 1 ? e.getValue().get( 0 ) : and( e.getValue() ) ) );

        return LogicalDocumentModify.create(
                entity,
                node,
                Operation.UPDATE,
                groupedUpdates,
                List.copyOf( removes.keySet() ),
                renames );//finalizeUpdates( "d", mergedUpdates, rowType, node, entity );


    }


    private RexNode and( List<RexNode> nodes ) {
        return cluster.getRexBuilder().makeCall( OperatorRegistry.get( OperatorName.AND ), nodes );
    }


    /**
     * Starts translating db.collection.update({"$addToSet": 3})
     * this operation adds a key to an array/list
     */
    private Map<String, RexNode> translateAddToSet( BsonDocument doc, AlgDataType rowType ) {
        Map<String, RexNode> updates = new HashMap<>();
        AlgDataType arrayType = cluster.getTypeFactory().createArrayType( nullableAny, -1 );
        for ( Entry<String, BsonValue> entry : doc.entrySet() ) {
            RexNode id = getIdentifier( entry.getKey(), rowType );
            BsonValue input = entry.getValue();
            BsonArray items;
            if ( input instanceof BsonDocument options && options.containsKey( "$each" ) ) {
                if ( options.size() != 1 || !options.get( "$each" ).isArray() ) {
                    throw new GenericRuntimeException( "$addToSet requires an array for $each." );
                }
                items = options.getArray( "$each" );
            } else {
                items = new BsonArray( List.of( input ) );
            }
            RexNode value = convertLiteral( items );
            RexCall addToSet = new RexCall( arrayType, OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_UPDATE_ADD_TO_SET ), Arrays.asList( id, value ) );

            updates.put( entry.getKey(), addToSet );
        }
        return updates;
    }


    /**
     * Start translation of db.collection.update({$unset: "key"})
     * this excludes the defined key from the document
     */
    private Map<String, RexNode> translateUnset( BsonDocument doc ) {
        Map<String, RexNode> updates = new HashMap<>();
        for ( Entry<String, BsonValue> entry : doc.entrySet() ) {
            updates.put( entry.getKey(), null );
        }
        return updates;
    }


    private static void validateUpdatePaths( BsonDocument update ) {
        Set<String> paths = new HashSet<>();
        for ( var modifier : update.entrySet() ) {
            if ( !modifier.getValue().isDocument() ) {
                throw new GenericRuntimeException( "An update modifier requires a document." );
            }
            for ( var field : modifier.getValue().asDocument().entrySet() ) {
                List<String> components = List.of( field.getKey().split( "\\.", -1 ) );
                if ( components.contains( "$[]" ) && (!modifier.getKey().equals( "$set" ) || components.get( 0 ).equals( "$[]" )) ) {
                    throw new GenericRuntimeException( "$[] is supported only in a $set array path." );
                }
                addUpdatePath( paths, field.getKey() );
                if ( modifier.getKey().equals( "$rename" ) ) {
                    String target = field.getValue().asString().getValue();
                    if ( List.of( target.split( "\\.", -1 ) ).contains( "$[]" ) ) {
                        throw new GenericRuntimeException( "$[] is supported only in a $set array path." );
                    }
                    addUpdatePath( paths, target );
                }
            }
        }
        for ( String path : paths ) {
            for ( int dot = path.indexOf( '.' ); dot >= 0; dot = path.indexOf( '.', dot + 1 ) ) {
                if ( paths.contains( path.substring( 0, dot ) ) ) {
                    throw new GenericRuntimeException( "Conflicting update paths: " + path );
                }
            }
        }
    }


    private static void addUpdatePath( Set<String> paths, String path ) {
        if ( path.equals( DocumentType.DOCUMENT_ID ) || path.startsWith( DocumentType.DOCUMENT_ID + "." ) ) {
            throw new GenericRuntimeException( "The _id field is immutable." );
        }
        if ( path.isEmpty() || path.startsWith( "." ) || path.endsWith( "." ) || path.contains( ".." ) ) {
            throw new GenericRuntimeException( "Invalid update path: " + path );
        }
        if ( Arrays.stream( path.split( "\\." ) ).anyMatch( part -> part.startsWith( "$" ) && !part.equals( "$[]" ) ) ) {
            throw new GenericRuntimeException( "Unsupported positional update path: " + path );
        }
        if ( !paths.add( path ) ) {
            throw new GenericRuntimeException( "Conflicting update paths: " + path );
        }
    }


    /**
     * Start translation of db.collection.update({$rename: {"key": "newKey"}})
     * renames the specified key, named "key" to "newKey"
     */
    private Map<String, String> translateRename( BsonDocument doc ) {
        Map<String, String> updates = new HashMap<>();
        for ( Entry<String, BsonValue> entry : doc.entrySet() ) {
            updates.put( entry.getKey(), entry.getValue().asString().getValue() );
        }
        return updates;
    }


    /**
     * Start translation of db.collection.update({$min: {"key": 3}}) or db.collection.update({$max: {"key": 3}})
     * this compares the key with the value and replaces it if it matches
     */
    private Map<String, RexNode> translateMinMax( BsonDocument doc, AlgDataType rowType, Operator operator ) {
        Map<String, RexNode> updates = new HashMap<>();
        for ( Entry<String, BsonValue> entry : doc.entrySet() ) {
            RexNode id = getIdentifier( entry.getKey(), rowType, true );
            RexNode literal = convertLiteral( entry.getValue() );
            updates.put( entry.getKey(), new RexCall( any, operator, Arrays.asList( id, literal ) ) );
        }
        return updates;
    }


    /**
     * Translates a numeric update modifier.
     */
    private Map<String, RexNode> translateNumericUpdate( BsonDocument doc, AlgDataType rowType, OperatorName operatorName, String modifier ) {
        Map<String, RexNode> updates = new HashMap<>();
        Operator operator = OperatorRegistry.get( QueryLanguage.from( MONGO ), operatorName );
        for ( Entry<String, BsonValue> entry : doc.entrySet() ) {
            RexNode id = getIdentifier( entry.getKey(), rowType, true );
            if ( !entry.getValue().isNumber() ) {
                throw new GenericRuntimeException( modifier + " requires a numeric operand." );
            }
            RexNode literal = convertLiteral( entry.getValue() );
            updates.put( entry.getKey(), builder.makeCall( DocumentType.ofDoc(), operator, id, literal ) );
        }
        return updates;
    }


    /**
     * Start translation of db.collection.update({$currentDate: {"key": {"$type": "timestamp"}}})
     * this replaces the value of the given key, with the current date in timestamp or date format
     */
    private Map<String, RexNode> translateCurrentDate( BsonDocument value ) {
        Map<String, RexNode> updates = new HashMap<>();
        long millis = System.currentTimeMillis();
        BsonDateTime date = new BsonDateTime( millis );
        BsonTimestamp timestamp = null;
        for ( Entry<String, BsonValue> entry : value.entrySet() ) {
            BsonValue spec = entry.getValue();
            if ( BsonBoolean.TRUE.equals( spec ) ) {
                updates.put( entry.getKey(), convertLiteral( date ) );
                continue;
            }
            if ( !(spec instanceof BsonDocument options) || options.size() != 1 || !(options.get( "$type" ) instanceof BsonString type) ) {
                throw new GenericRuntimeException( "$currentDate requires true or a $type of date or timestamp." );
            }
            switch ( type.getValue() ) {
                case "date" -> updates.put( entry.getKey(), convertLiteral( date ) );
                case "timestamp" -> {
                    if ( timestamp == null ) {
                        long seconds = (millis / 1000) << 32;
                        long valueWithIncrement = LAST_CURRENT_TIMESTAMP.updateAndGet( previous ->
                                (Long.compareUnsigned( previous, seconds ) < 0 ? seconds : previous) + 1 );
                        timestamp = new BsonTimestamp( valueWithIncrement );
                    }
                    updates.put( entry.getKey(), convertLiteral( timestamp ) );
                }
                default -> throw new GenericRuntimeException( "$currentDate requires a $type of date or timestamp." );
            }
        }
        return updates;
    }


    /**
     * Starts translating an update pipeline
     */
    private AlgNode convertReducedPipeline( MqlUpdate query, AlgDataType rowType, AlgNode node, Entity entity ) {
        for ( BsonValue value : query.getPipeline() ) {
            if ( !(value instanceof BsonDocument stage) || stage.size() != 1 ) {
                throw new GenericRuntimeException( "Each update pipeline stage must be a document with exactly one operator." );
            }
            String name = stage.getFirstKey();
            BsonValue specification = stage.get( name );
            switch ( name ) {
                case "$addFields", "$set" -> node = combineAddFields( specification, node, rowType, true );
                case "$unset" -> {
                    Set<String> paths = new HashSet<>();
                    List<BsonValue> fields = specification.isArray() ? specification.asArray().getValues() : List.of( specification );
                    fields.forEach( field -> addUpdatePath( paths, field.asString().getValue() ) );
                    node = combineUnset( specification, node );
                }
                default -> throw new GenericRuntimeException( "Unsupported update pipeline stage: " + name );
            }
        }

        AlgNode scan = LogicalDocumentScan.create( cluster, entity );
        AlgNode selectedById = selectDocumentId( scan, rowType );
        AlgNode replace = LogicalDocumentModify.create( entity, selectedById, Operation.UPDATE,
                Map.of( DocumentUtil.REPLACE_WHOLE_DOCUMENT, builder.makeDynamicParam( DocumentType.ofDoc(), 1 ) ), null, null );
        return new LogicalStreamer( cluster, node.getTraitSet(), node, replace, 2, false );
    }


    /**
     * Translates a delete operation from its MqlNode format to the {@link AlgNode} form
     */
    private AlgNode convertDelete( MqlDelete query, Entity table, AlgNode node ) {
        if ( !query.getQuery().isEmpty() ) {
            node = convertQuery( query, table.getTupleType(), node );
        }
        if ( query.isOnlyOne() ) {
            node = wrapLimit( node, 1 );
        }

        return LogicalDocumentModify.create(
                table,
                node,
                Modify.Operation.DELETE,
                null,
                null,
                null );
    }


    private AlgNode convertFindOneAndDelete( MqlFindOneAndDelete query, Entity entity, AlgNode scan ) {
        if ( query.getCollation() != null ) {
            throw new GenericRuntimeException( "findOneAndDelete does not support a custom collation." );
        }
        AlgDataType rowType = entity.getTupleType();
        AlgNode selection = query.getQuery().isEmpty() ? scan : convertQuery( query, rowType, scan );
        if ( query.getSort() != null && !query.getSort().isEmpty() ) {
            selection = combineSort( query.getSort(), selection, rowType );
        }
        selection = wrapLimit( selection, 1 );

        AlgNode selectedById = selectDocumentId( scan, rowType );
        AlgNode collector = LogicalDocumentModify.create( entity, selectedById, Operation.DELETE, null, null, null );
        AlgNode returning = new LogicalStreamer( cluster, selection.getTraitSet(), selection, collector, 1, false );
        BsonDocument options = query.getOptions();
        if ( options != null && options.containsKey( "projection" ) ) {
            returning = combineProjection( options.getDocument( "projection" ), returning, rowType, true );
        }
        return returning;
    }


    private AlgNode selectDocumentId( AlgNode scan, AlgDataType rowType ) {
        RexNode id = getIdentifier( DocumentType.DOCUMENT_ID, rowType );
        RexNode target = builder.makeDynamicParam( DocumentType.ofDoc(), 0 );
        RexNode condition = builder.makeCall( OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_EQUALS ), id, target );
        return wrapLimit( LogicalDocumentFilter.create( scan, condition ), 1 );
    }


    /**
     * Method transforms an insert into the appropriate {@link LogicalDocumentValues}
     *
     * @param query the insert statement as Mql object
     * @param entity the table/collection into which the values are inserted
     * @return the modified AlgNode
     */
    private AlgNode convertInsert( MqlInsert query, Entity entity, AlgNode scan ) {
        if ( !query.isOrdered() ) {
            throw new GenericRuntimeException( "Unordered inserts are not supported for atomic MQL batches." );
        }
        List<BsonValue> explicitIds = new ArrayList<>();
        Set<PolyValue> distinctIds = new TreeSet<>( MqlFunctions::compareBsonValues );
        for ( BsonValue value : query.getValues() ) {
            BsonValue id = value.asDocument().get( DocumentType.DOCUMENT_ID );
            if ( id != null ) {
                if ( id.isArray() || id.isRegularExpression() || id.getBsonType() == BsonType.UNDEFINED ) {
                    throw new GenericRuntimeException( "Invalid BSON type for _id: " + id.getBsonType() );
                }
                if ( !distinctIds.add( BsonUtil.toPolyValue( id ) ) ) {
                    throw new GenericRuntimeException( "Duplicate _id in insert." );
                }
                explicitIds.add( id );
            }
        }
        AlgNode insert = LogicalDocumentModify.create(
                entity,
                convertMultipleValues( query.getValues() ),
                Modify.Operation.INSERT,
                null,
                null,
                null );
        if ( explicitIds.isEmpty() ) {
            return insert;
        }
        BsonDocument filter = new BsonDocument( DocumentType.DOCUMENT_ID,
                new BsonDocument( "$in", new BsonArray( List.copyOf( explicitIds ) ) ) );
        AlgNode duplicates = wrapLimit( combineFilter( filter, scan, scan.getTupleType() ), 1 );
        return LogicalConditionalExecute.create( duplicates, insert, Condition.EQUAL_TO_ZERO,
                GenericRuntimeException.class, "Duplicate _id in insert." );
    }


    private AlgNode convertCount( MqlCount query, AlgDataType rowType, AlgNode node ) {
        node = convertQuery( query, rowType, node );
        BsonDocument options = query.getOptions();
        if ( options != null ) {
            if ( options.containsKey( "skip" ) ) {
                node = combineSkip( options.get( "skip" ), node );
            }
            if ( options.containsKey( "limit" ) ) {
                node = combineLimit( options.get( "limit" ), node );
            }
        }

        return LogicalDocumentAggregate.create(
                node,
                null,
                Collections.singletonList(
                        LaxAggregateCall.create( query.isEstimate() ? "estimatedCount" : "count", OperatorRegistry.getAgg( OperatorName.COUNT ), null ) ) );
    }


    /**
     * To correctly represent the values according to the used model they have to be inserted into their {@link Values}
     * representation
     *
     * @param array the values, which are inserted
     * @return the {@link Values} representation of the values
     */
    private AlgNode convertMultipleValues( BsonArray array ) {
        LogicalDocumentValues docs = (LogicalDocumentValues) LogicalDocumentValues.create( cluster, array.asArray().stream().map( a -> BsonUtil.toPolyValue( a ).asDocument() ).toList() );
        if ( usesDocumentModel ) {
            return docs;
        } else {
            return docs.getRelationalEquivalent();
        }

    }


    /**
     * Starts converting of aggregation pipeline
     * <p>
     * Example:
     * <pre>
     * db.collection.aggregate([
     *      {"$project": {"key":1}}, // {@code ->} {@link #combineProjection(BsonDocument, AlgNode, AlgDataType, boolean)}
     *      {"$match": {"key.subkey": "test"}} // {@code ->} {@link #combineFilter(BsonDocument, AlgNode, AlgDataType)}
     * ])
     * </pre>
     */
    private AlgNode convertAggregate( MqlAggregate query, AlgDataType rowType, AlgNode node ) {

        for ( BsonValue value : query.getPipeline() ) {
            if ( !(value instanceof BsonDocument stage) || stage.size() != 1 ) {
                throw new GenericRuntimeException( "Each aggregation stage must be a document with exactly one operator." );
            }
            switch ( stage.getFirstKey() ) {
                case "$match":
                    node = combineFilter( value.asDocument().getDocument( "$match" ), node, rowType );
                    node.getTupleType();
                    break;
                case "$unset":
                    node = combineUnset( stage.get( "$unset" ), node );
                    break;
                case "$project":
                    node = combineProjection( stage.getDocument( "$project" ), node, rowType, false );
                    break;
                case "$set":
                case "$addFields":
                    node = combineAddFields( stage.getDocument( stage.getFirstKey() ), node, rowType, false );
                    break;
                case "$count":
                    node = combineCount( value.asDocument().get( "$count" ), node );
                    break;
                case "$group":
                    node = combineGroup( value.asDocument().get( "$group" ), node, rowType );
                    node.getTupleType();
                    break;
                case "$sort":
                    node = combineSort( value.asDocument().get( "$sort" ), node, rowType );
                    break;
                case "$limit":
                    node = combineLimit( value.asDocument().get( "$limit" ), node );
                    break;
                case "$skip":
                    node = combineSkip( value.asDocument().get( "$skip" ), node );
                    break;
                case "$unwind":
                    node = combineUnwind( value.asDocument().get( "$unwind" ), node );
                    break;
                case "$replaceRoot":
                    node = combineReplaceRoot( value.asDocument().get( "$replaceRoot" ), node, false );
                    break;
                case "$replaceWith":
                    node = combineReplaceRoot( value.asDocument().get( "$replaceWith" ), node, true );
                    break;
                case "$vectorSearch":
                    node = convertVectorSearch( value.asDocument().get( "$vectorSearch" ), rowType, node );
                    break;
                case "$geoNear":
                    node = convertGeoNear( value.asDocument().getDocument( "$geoNear" ), node, rowType );
                    break;
                // todo dl add more pipeline statements
                default:
                    throw new IllegalStateException( "Unexpected value: " + ((BsonDocument) value).getFirstKey() );
            }
            if ( rowType != null ) {
                rowType = node.getTupleType();
            }
        }

        return node;
    }


    private AlgNode convertVectorSearch( BsonValue vectorSearchVal, AlgDataType rowType, AlgNode node ) {
        BsonDocument vectorSearch = vectorSearchVal.asDocument();
        if ( !vectorSearch.containsKey( "path" ) ) {
            throw new GenericRuntimeException( "$vectorSearch requires a 'path' field specifying the vector column." );
        }
        if ( !vectorSearch.containsKey( "queryVector" ) || !vectorSearch.get( "queryVector" ).isArray() ) {
            throw new GenericRuntimeException( "$vectorSearch requires a 'queryVector' field of type Array." );
        }
        if ( !vectorSearch.containsKey( "limit" ) || !vectorSearch.get( "limit" ).isNumber() ) {
            throw new GenericRuntimeException( "$vectorSearch requires a 'limit' field of type number." );
        }
        if ( !vectorSearch.containsKey( "metric" ) ) {
            throw new GenericRuntimeException( "$vectorSearch requires a 'metric' field." );
        }

        String path = vectorSearch.getString( "path" ).getValue();
        BsonArray queryVector = vectorSearch.getArray( "queryVector" );
        int limit = vectorSearch.getNumber( "limit" ).intValue();
        String metric = vectorSearch.getString( "metric" ).getValue();

        Tuple2<OperatorName, Boolean> distanceOpName = getOperatorName( metric );
        Operator distanceOperator = OperatorRegistry.get( distanceOpName.value1() );

        if ( vectorSearch.containsKey( "filter" ) ) {
            RexNode filterNode = translateDocument( vectorSearch.getDocument( "filter" ), rowType, null );
            node = LogicalDocumentFilter.create( node, filterNode );
        }

        RexNode pathRef;
        AlgDataType pathType = null;
        for ( AlgDataTypeField field : rowType.getFields() ) {
            if ( field.getName().equals( path ) ) {
                pathType = field.getType();
                break;
            }
        }

        if ( pathType != null ) {
            pathRef = RexNameRef.create( Collections.singletonList( path ), null, pathType );
        } else {
            pathRef = getIdentifier( path, rowType );
            pathType = pathRef.getType();
        }

        AlgDataType queryLiteralType;
        RexNode queryVectorRef;
        if ( pathType instanceof VectorType vectorType ) {
            queryLiteralType = cluster.getTypeFactory().createVectorType( vectorType.getComponentType(), vectorType.getVectorDimension() );
            if ( queryVector.size() != vectorType.getVectorDimension() ) {
                throw new GenericRuntimeException( String.format(
                        "$vectorSearch 'queryVector' has %d elements but column '%s' has dimension %d.",
                        queryVector.size(), path, vectorType.getVectorDimension() ) );
            }
            List<PolyValue> polyValues = new ArrayList<>();
            ElementType elementType = vectorType.getVectorElementType();

            boolean isBinaryMetric = metric.equals( "HAMMING" ) || metric.equals( "JACCARD" );
            boolean isBinaryVector = elementType == ElementType.BIT;
            if ( isBinaryMetric && !isBinaryVector ) {
                throw new GenericRuntimeException( String.format(
                        "Metric '%s' requires a BIT vector column, but column '%s' has element type %s.",
                        metric, path, elementType ) );
            }
            if ( !isBinaryMetric && isBinaryVector ) {
                throw new GenericRuntimeException( String.format(
                        "Metric '%s' requires a numeric vector column, but column '%s' has element type BIT.",
                        metric, path ) );
            }

            for ( BsonValue value : queryVector ) {
                switch ( elementType ) {
                    case BIT -> {
                        if ( !value.isBoolean() && !value.isNumber() ) {
                            throw new GenericRuntimeException( String.format(
                                    "$vectorSearch 'queryVector' element '%s' cannot be interpreted as a bit (expected boolean or 0/1 integer) for column '%s'.",
                                    value, path ) );
                        }
                        boolean b = value.isBoolean() ? value.asBoolean().getValue() : (value.isNumber() && value.asNumber().intValue() != 0);
                        polyValues.add( new PolyBoolean( b ) );
                    }
                    case INTEGER -> {
                        if ( !value.isNumber() ) {
                            throw new GenericRuntimeException( String.format(
                                    "$vectorSearch 'queryVector' element '%s' is not numeric, but column '%s' has element type INTEGER.",
                                    value, path ) );
                        }
                        int i = value.isNumber() ? value.asNumber().intValue() : 0;
                        polyValues.add( PolyInteger.of( i ) );
                    }
                    case FLOAT -> {
                        if ( !value.isNumber() ) {
                            throw new GenericRuntimeException( String.format(
                                    "$vectorSearch 'queryVector' element '%s' is not numeric, but column '%s' has element type FLOAT.",
                                    value, path ) );
                        }
                        float f = value.isNumber() ? (float) value.asNumber().doubleValue() : 0.0f;
                        polyValues.add( PolyFloat.of( f ) );
                    }
                }
            }
            queryVectorRef = builder.makeArray( queryLiteralType, polyValues );
            pathRef = builder.makeCast( queryLiteralType, pathRef );

        } else {
            AlgDataType nullableAny = cluster.getTypeFactory().createTypeWithNullability(
                    cluster.getTypeFactory().createPolyType( PolyType.ANY ),
                    true );
            List<RexNode> arr = convertArray( path, queryVector, true, rowType, "queryVector must be an array" );
            queryLiteralType = cluster.getTypeFactory().createArrayType( nullableAny, arr.size() );
            queryVectorRef = DocumentUtil.getArray( arr, queryLiteralType );

            AlgDataType dynamicArrayType = cluster.getTypeFactory().createArrayType( nullableAny, -1 );
            pathRef = builder.makeCast( dynamicArrayType, pathRef );
        }

        AlgDataType distanceType = cluster.getTypeFactory().createPolyType( PolyType.DOUBLE );
        RexNode distanceCall;
        if ( distanceOpName.value2() ) {
            // value2 of the tuple == true -> parameterized Distance Operator
            // e.g. (e.g. DISTANCE(path, queryVector, 'L2SQUARED'))
            RexNode metricLiteral = convertLiteral( new BsonString( metric ) );
            distanceCall = builder.makeCall( distanceType, distanceOperator, Arrays.asList( pathRef, queryVectorRef, metricLiteral ) );
        } else {
            // unparameterized version
            distanceCall = builder.makeCall( distanceType, distanceOperator, Arrays.asList( pathRef, queryVectorRef ) );
        }

        List<RexNode> projects = new ArrayList<>();
        List<String> projectNames = new ArrayList<>();
        for ( AlgDataTypeField field : node.getTupleType().getFields() ) {
            projects.add( builder.makeInputRef( node, field.getIndex() ) );
            projectNames.add( field.getName() );
        }
        projects.add( distanceCall );
        String scoreName = "$vectorSearchScore";
        projectNames.add( scoreName );

        node = LogicalDocumentProject.create( node, projects, projectNames );

        RexNode score = new RexNameRef( List.of( scoreName ), null, distanceType );
        RexNode fetchLimit = convertLiteral( new BsonInt32( limit ) );

        return LogicalDocumentSort.create(
                node,
                AlgCollations.of( new AlgFieldCollation( 0, Direction.ASCENDING ) ),
                List.of( score ),
                null,
                fetchLimit );
    }


    /**
     * Translates the $replaceRoot or $replaceWith stage of the aggregation pipeline
     *
     * @param value the untranslated operation as BSON format
     * @param node the node, to which the operation is applied
     * @param isWith if the operation is a $replaceWith
     * @return the document with the replaced root
     */
    private AlgNode combineReplaceRoot( BsonValue value, AlgNode node, boolean isWith ) {
        BsonValue newRoot = value;
        if ( !isWith ) {
            if ( !value.isDocument() ) {
                throw new GenericRuntimeException( "$replaceRoot requires a document." );
            }
            BsonDocument doc = value.asDocument();
            if ( !doc.containsKey( "newRoot" ) ) {
                throw new GenericRuntimeException( "$replaceRoot requires a document with the key 'newRoot'" );
            }
            newRoot = doc.get( "newRoot" );
        }

        if ( !newRoot.isDocument() && !newRoot.isString() ) {
            throw new GenericRuntimeException( "The used root for $replaceRoot needs to either be a string or a document" );
        }

        DocumentProject project;
        if ( newRoot.isDocument() ) {
            project = LogicalDocumentProject.create(
                    node,
                    Collections.singletonList( translateDocument( newRoot.asDocument(), node.getTupleType(), null ) ),
                    Collections.singletonList( DocumentType.DOCUMENT_DATA )
            );
        } else {
            if ( !newRoot.asString().getValue().startsWith( "$" ) ) {
                throw new GenericRuntimeException( "The used root needs to be a reference to a field" );
            }

            BsonValue finalNewRoot = newRoot;
            Map<String, RexNode> nodes = new HashMap<>() {{
                put( null, new RexCall( any, OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_REPLACE_ROOT ), List.of( getIdentifier( finalNewRoot.asString().getValue().substring( 1 ), node.getTupleType() ) ) ) );
            }};

            project = LogicalDocumentProject.create(
                    node,
                    nodes,
                    List.of(),
                    Map.of()
            );
        }
        return project;
    }


    /**
     * Transforms the $unwind stage in the aggregation pipeline
     * this operation unfolds a specified array into multiple records
     * <p>
     * {"test","key",[3,1,"te"]} {@literal ->} {"test","key",3},{"test","key",1},{"test","key","te"}
     *
     * @param value the unparsed $unwind operation
     */
    private AlgNode combineUnwind( BsonValue value, AlgNode node ) {
        if ( !value.isString() && !value.isDocument() ) {
            throw new GenericRuntimeException( "$unwind pipeline stage needs either a document or a string describing the path." );
        }

        String path;
        boolean preserveNullAndEmptyArrays = false;
        String includeArrayIndex = null;
        if ( value.isString() ) {
            path = value.asString().getValue();
        } else {
            BsonDocument options = value.asDocument();
            if ( !options.isString( "path" ) ) {
                throw new GenericRuntimeException( "The used document in the $unwind stage needs the key \"path\" with a string value." );
            }
            path = options.getString( "path" ).getValue();
            preserveNullAndEmptyArrays = options.getBoolean( "preserveNullAndEmptyArrays", BsonBoolean.FALSE ).getValue();
            if ( options.containsKey( "includeArrayIndex" ) ) {
                includeArrayIndex = options.getString( "includeArrayIndex" ).getValue();
                if ( includeArrayIndex.isEmpty() || includeArrayIndex.startsWith( "$" ) ) {
                    throw new GenericRuntimeException( "$unwind includeArrayIndex needs a nonempty field name" );
                }
            }
        }
        if ( !path.startsWith( "$" ) || path.length() == 1 ) {
            throw new GenericRuntimeException( "$unwind pipeline stage needs either a document or a string describing the path, which is prefixed with \"$\"." );
        }
        path = path.substring( 1 );

        return LogicalDocumentUnwind.create( path, preserveNullAndEmptyArrays, includeArrayIndex, node );
    }


    /**
     * Translates a $skip stage of the aggregation pipeline
     * {@code <pre>
     *     { $skip: <nonnegative 64-bit integer> }
     * </pre>}
     *
     * @param value the untransformed BSON value
     * @param node the node up to this point
     * @return the provided node with the applied skip stage
     */
    private AlgNode combineSkip( BsonValue value, AlgNode node ) {
        long offset = requireWholeNumber( value, "$skip requires a nonnegative 64-bit integer." );
        if ( offset < 0 ) {
            throw new GenericRuntimeException( "$skip requires a nonnegative 64-bit integer." );
        }

        return offset == 0 ? node : LogicalDocumentSort.create( node, AlgCollations.of(), List.of(), convertLiteral( new BsonInt64( offset ) ), null );
    }


    /**
     * Translates a $limit stage of the aggregation pipeline
     * {@code <pre>
     *     { $limit: <positive 64-bit integer> }
     * </pre>}
     *
     * @param value the untransformed BSON value
     * @param node the node up to this point
     * @return the provided node with the applied limit stage
     */
    private AlgNode combineLimit( BsonValue value, AlgNode node ) {
        long limit = requireWholeNumber( value, "$limit requires a positive 64-bit integer." );
        if ( limit <= 0 ) {
            throw new GenericRuntimeException( "$limit requires a positive 64-bit integer." );
        }

        return LogicalDocumentSort.create( node, AlgCollations.of(), List.of(), null, convertLiteral( new BsonInt64( limit ) ) );
    }


    private static long requireWholeNumber( BsonValue value, String error ) {
        if ( !value.isNumber() ) {
            throw new GenericRuntimeException( error );
        }
        try {
            return BsonUtil.toPolyValue( value ).asNumber().bigDecimalValue().longValueExact();
        } catch ( ArithmeticException | NumberFormatException ex ) {
            throw new GenericRuntimeException( error, ex );
        }
    }


    /**
     * Translates a $sort stage of the aggregation pipeline
     * <pre>
     *     { $sort: { <field1>: <sort order>, <field2>: <sort order> ... } }
     * </pre>
     *
     * @param value the untransformed BSON value
     * @param node the node up to this point
     * @param rowType the rowType of the relnode, which is sorted
     * @return the provided node with the applied sort stage
     */
    private AlgNode combineSort( BsonValue value, AlgNode node, AlgDataType rowType ) {
        if ( !value.isDocument() || value.asDocument().isEmpty() ) {
            throw new GenericRuntimeException( "$sort requires a nonempty document." );
        }

        List<String> names = new ArrayList<>();
        List<Direction> dirs = new ArrayList<>();

        for ( Entry<String, BsonValue> entry : value.asDocument().entrySet() ) {
            names.add( entry.getKey() );
            long direction = requireWholeNumber( entry.getValue(), "A sort direction must be 1 or -1." );
            if ( direction != 1 && direction != -1 ) {
                throw new GenericRuntimeException( "A sort direction must be 1 or -1." );
            }
            dirs.add( direction == 1 ? Direction.ASCENDING : Direction.DESCENDING );
        }

        return conditionalWrap(
                node,
                rowType,
                names,
                ( newNode, nodes ) -> LogicalDocumentSort.create( newNode, AlgCollations.of( generateCollation( dirs, names, names ) ), nodes, null, null ) );
    }


    /**
     * This function wraps document fields which are either hidden in the default data field _data or in another parent field
     */
    private AlgNode conditionalWrap( AlgNode node, AlgDataType rowType, List<String> names, BiFunction<AlgNode, List<RexNode>, AlgNode> nodeFunction ) {
        List<RexNode> projectionNodes = new ArrayList<>();
        for ( String name : names ) {
            RexNode identifier = getIdentifier( name, rowType );
            projectionNodes.add( identifier );
        }
        return nodeFunction.apply( node, projectionNodes );
    }


    private List<AlgFieldCollation> generateCollation( List<Direction> dirs, List<String> names, List<String> rowNames ) {
        List<AlgFieldCollation> collations = new ArrayList<>();
        int pos = 0;
        int index;
        for ( String name : names ) {
            index = rowNames.indexOf( name );
            collations.add( new AlgFieldCollation( index, dirs.get( pos ) ) );
            pos++;
        }
        return collations;
    }


    /**
     * Translates a $group stage of the aggregation pipeline
     * <pre>
     * {
     *   $group:
     *     {
     *       _id: <expression>, // Group By Expression
     *       <field1>: { <accumulator1> : <expression1> },
     *       ...
     *     }
     *  }
     * </pre>
     *
     * @param value the untransformed BSON value
     * @param node the node up to this point
     * @param rowType the rowType of the relnode, which is grouped
     * @return the provided node with the applied group stage
     */
    private AlgNode combineGroup( BsonValue value, AlgNode node, AlgDataType rowType ) {
        if ( !value.isDocument() || !value.asDocument().containsKey( "_id" ) ) {
            throw new GenericRuntimeException( "$group pipeline stage needs a document after, which defines a _id" );
        }

        BsonDocument stage = value.asDocument();
        BsonValue key = stage.get( "_id" );
        List<Entry<String, BsonValue>> outputs = stage.entrySet().stream().filter( entry -> !entry.getKey().equals( "_id" ) ).toList();
        boolean computed = !key.isNull() && !isAggregateFieldReference( key );
        for ( Entry<String, BsonValue> output : outputs ) {
            BsonValue accumulator = output.getValue();
            if ( !accumulator.isDocument() || accumulator.asDocument().size() != 1 ) {
                throw new GenericRuntimeException( "$group expects one accumulator and its expression per output field" );
            }
            String operator = accumulator.asDocument().getFirstKey();
            if ( !accumulators.containsKey( operator ) ) {
                throw new GenericRuntimeException( "Unsupported $group accumulator: " + operator );
            }
            computed |= !operator.equals( "$count" ) && !isAggregateFieldReference( accumulator.asDocument().get( operator ) );
        }

        Map<String, RexNode> expressions = new LinkedHashMap<>();
        RexNameRef group = key.isNull() ? null : aggregateOperand( key, "groupKey", computed, expressions, rowType );
        List<LaxAggregateCall> calls = new ArrayList<>();
        for ( Entry<String, BsonValue> output : outputs ) {
            BsonDocument accumulator = output.getValue().asDocument();
            String operator = accumulator.getFirstKey();
            RexNameRef input = operator.equals( "$count" )
                    ? null
                    : aggregateOperand( accumulator.get( operator ), "groupInput" + calls.size(), computed, expressions, rowType );
            calls.add( LaxAggregateCall.create( output.getKey(), accumulators.get( operator ), input ) );
        }
        if ( !expressions.isEmpty() ) {
            node = LogicalDocumentProject.create( node, expressions, List.of( "_id" ), Map.of() );
        }
        return LogicalDocumentAggregate.create( node, group, calls, OutputMode.GROUP );
    }


    private static boolean isAggregateFieldReference( BsonValue expression ) {
        if ( !expression.isString() ) {
            return false;
        }
        String reference = expression.asString().getValue();
        return reference.startsWith( "$" ) && !reference.startsWith( "$$" );
    }


    private RexNameRef aggregateOperand( BsonValue expression, String alias, boolean computed, Map<String, RexNode> expressions, AlgDataType rowType ) {
        if ( computed ) {
            expressions.put( alias, convertExpressionValue( expression, rowType ) );
            return new RexNameRef( alias, null, DocumentType.ofDoc() );
        }
        String reference = expression.asString().getValue();
        List<String> path = List.of( reference.substring( 1 ).split( "\\.", -1 ) );
        if ( path.contains( "" ) ) {
            throw new GenericRuntimeException( "Empty field name in MQL expression reference " + reference );
        }
        return new RexNameRef( path, null, DocumentType.ofDoc() );
    }


    /**
     * Translates a $count stage of the aggregation pipeline
     * <pre>
     *     { $count: <string> }
     * </pre>
     *
     * @param value the untransformed BSON value
     * @param node the node up to this point
     * @return the provided node with the applied $count stage
     */
    private AlgNode combineCount( BsonValue value, AlgNode node ) {
        if ( !value.isString() ) {
            throw new GenericRuntimeException( "$count pipeline stage needs only a string" );
        }
        String name = value.asString().getValue();
        if ( name.isEmpty() || name.startsWith( "$" ) || name.indexOf( '.' ) >= 0 || name.indexOf( '\0' ) >= 0 ) {
            throw new GenericRuntimeException( "$count requires a nonempty field name without dots, a leading $, or a null character" );
        }
        return LogicalDocumentAggregate.create(
                node,
                null,
                Collections.singletonList(
                        LaxAggregateCall.create( name, OperatorRegistry.getAgg( OperatorName.COUNT ), null ) ),
                OutputMode.COUNT_STAGE );
    }


    private AlgNode convertFind( MqlFind query, AlgDataType rowType, AlgNode node ) {
        node = convertQuery( query, rowType, node );
        if ( query.getSort() != null && !query.getSort().isEmpty() ) {
            node = combineSort( query.getSort(), node, rowType );
        }

        if ( query.getProjection() != null && !query.getProjection().isEmpty() ) {
            node = combineProjection( query.getProjection(), node, rowType, true );
        }

        if ( query.isOnlyOne() ) {
            node = wrapLimit( node, 1 );
        }

        if ( query.getLimit() != null && query.getLimit() != 0 ) {
            node = wrapLimit( node, Math.abs( (long) query.getLimit() ) );
        }

        return node;
    }


    private AlgNode convertQuery( MqlQueryStatement query, AlgDataType rowType, AlgNode node ) {
        if ( query.getQuery() != null && !query.getQuery().isEmpty() ) {
            node = combineFilter( query.getQuery(), node, rowType );
        }
        return node;
    }


    private AlgNode wrapLimit( AlgNode node, long limit ) {
        final AlgCollation collation = cluster.traitSet().canonize( AlgCollations.of( new ArrayList<>() ) );
        return LogicalDocumentSort.create(
                node,
                collation,
                List.of(),
                null,
                new RexLiteral(
                        PolyBigDecimal.of( new BigDecimal( limit ) ),
                        cluster.getTypeFactory()
                                .createPolyType( limit > Integer.MAX_VALUE ? PolyType.BIGINT : PolyType.INTEGER ), PolyType.DECIMAL )
        );
    }


    private AlgNode combineGeoNear( BsonDocument options, AlgNode node, AlgDataType rowType ) {
        // 1. (optional) query
        if ( options.containsKey( "query" ) ) {
            node = combineFilter( options.getDocument( "query" ), node, rowType );
        }

        // 2. Handle conversion from near to $near/$nearSphere, minDistance, maxDistance, spherical
        boolean isSpehrical = options.containsKey( "spherical" ) && options.get( "spherical" ).asBoolean().getValue();
        String nearKey = isSpehrical
                ? "$nearSphere"
                : "$near";
        BsonDocument nearDocument = new BsonDocument();
        BsonValue nearValue = options.get( "near" );

        if ( nearValue.isArray() ) {
            nearDocument.put( nearKey, nearValue );

            // m for GeoJSON, radians for legacy coordinates
            if ( options.containsKey( "minDistance" ) ) {
                nearDocument.put( "$minDistance", options.get( "minDistance" ) );
            }
            if ( options.containsKey( "maxDistance" ) ) {
                nearDocument.put( "$maxDistance", options.get( "maxDistance" ) );
            }
        } else if ( nearValue.isDocument() ) {
            nearDocument.put( nearKey, new BsonDocument( "$geometry", nearValue ) );
            if ( options.containsKey( "minDistance" ) ) {
                nearDocument.getDocument( nearKey ).put( "$minDistance", options.get( "minDistance" ) );
            }
            if ( options.containsKey( "maxDistance" ) ) {
                nearDocument.getDocument( nearKey ).put( "$maxDistance", options.get( "maxDistance" ) );
            }
        } else {
            throw new GenericRuntimeException( " Value of near can only be a GeoJSON object or a pair of legacy coordinates. " );
        }

        String inputDistanceField;
        if ( options.containsKey( "key" ) ) {
            inputDistanceField = options.getString( "key" ).getValue();
        } else {
            throw new GenericRuntimeException( "The key option must be set to the field that contains the location. This is necessary, as we currently do not support geospatial indexes." );
        }

        String distanceField = options.getString( "distanceField" ).getValue();
        BsonNumber distanceMultiplier = options.containsKey( "distanceMultiplier" ) ? options.getNumber( "distanceMultiplier" ) : null;

        // TODO: includeLocs
        // This option really only makes sense, if we have geospatial indexes, because then, we would not always know
        // which index exists on which field. All fields from the input are anyway included in the output, if we manually
        // add them here or not (unless they were projected away by the user).
        node = combineNear( nearDocument, nearKey, inputDistanceField, distanceField, distanceMultiplier, node, rowType );
        return node;
    }


    private AlgNode combineFilter( BsonDocument filter, AlgNode node, AlgDataType rowType ) {
        RexNode condition = translateDocument( filter, rowType, null );
        return LogicalDocumentFilter.create( node, condition );
    }


    /**
     * This function is used to create the $near or $nearSphere operator in a normal query, as well as the
     * $geoNear aggregation stage.
     *
     * @param options Document that contains the $near or $nearSphere key.
     * @param nearOrNearSphere Whether we use spherical ($nearSphere) or flat geometry ($near).
     * Attention: We use spherical geometry when the filter geometry is specified as GeoJSON,
     * even when using $near. This is because the default for GeoJSON is SRID=4326.
     * @param key Which field from the input is used to calculate the distance
     * @param distanceField (optional) Which field in the output should store the calculated distance
     * @param distanceMultiplier (optional) Factor to multiply the calculated distance. Can be used to convert
     * radians to kilometers in a spherical query, by multiplying by the radius of the
     * Earth.
     */
    private AlgNode combineNear( BsonDocument options, String nearOrNearSphere, String key, String distanceField, BsonNumber distanceMultiplier, AlgNode node, AlgDataType rowType ) {
        boolean isSpherical = Objects.equals( nearOrNearSphere, "$nearSphere" );
        boolean keepDistanceField = distanceField != null;
        if ( distanceField == null ) {
            distanceField = "__temp_%s".formatted( UUID.randomUUID().toString() );
        }

        if ( distanceMultiplier == null ) {
            distanceMultiplier = new BsonInt32( 1 );
        }

        //
        // Step 1:
        // Projection that adds dynamically computed distance field.
        Map<String, RexNode> adds = new HashMap<>();
        List<String> excludes = List.of();

        BsonValue innerNear = options.get( nearOrNearSphere );
        BsonDocument distanceProjection = new BsonDocument();
        BsonNumber minDistance = null;
        BsonNumber maxDistance = null;

        if ( innerNear.isArray() ) {
            BsonArray legacyCoordinates = innerNear.asArray();
            if ( options.containsKey( "$maxDistance" ) ) {
                maxDistance = options.getNumber( "$maxDistance" );
            }
            // Technically not allowed for a $near query, but we need this to support minDistance from the $geoNear stage.
            if ( options.containsKey( "$minDistance" ) ) {
                minDistance = options.getNumber( "$minDistance" );
            }
            distanceProjection.put( "$distance", new BsonArray( List.of(
                    new BsonString( "$" + key ),
                    legacyCoordinates,
                    distanceMultiplier
            ) ) );
        } else if ( innerNear.isDocument() ) {
            // If the user specifies the geometry using GeoJSON, we use the spherical
            // geometry by default, even if we use $near.
            isSpherical = true;

            BsonDocument near = innerNear.asDocument();
            BsonDocument geometry = near.getDocument( "$geometry" );
            distanceProjection.put( "$distance", new BsonArray( List.of(
                    new BsonString( "$" + key ),
                    geometry
            ) ) );
            if ( near.containsKey( "$minDistance" ) ) {
                minDistance = near.get( "$minDistance" ).asNumber();
            }
            if ( near.containsKey( "$maxDistance" ) ) {
                maxDistance = near.get( "$maxDistance" ).asNumber();
            }
        }

        adds.put( distanceField, convertDistance( distanceProjection.get( "$distance" ), isSpherical, rowType ) );
        node = LogicalDocumentProject.create( node, Map.of(), excludes, adds );
        node.getTupleType();

        //
        // Step 2:
        // (Optional) Filter out by using fields $minDistance and $maxDistance
        BsonDocument filterConditions = new BsonDocument();
        if ( minDistance != null ) {
            filterConditions.put( "$gte", minDistance );
        }
        if ( maxDistance != null ) {
            filterConditions.put( "$lte", maxDistance );
        }
        if ( !filterConditions.isEmpty() ) {
            BsonDocument filterDistance = new BsonDocument( distanceField, filterConditions );
            RexNode distanceCondition = translateDocument( filterDistance, rowType, null );
            node = LogicalDocumentFilter.create( node, distanceCondition );
            node.getTupleType();
        }

        //
        // Step 3:
        // Sort by distanceField ascending
        BsonDocument sortDocument = new BsonDocument( distanceField, new BsonInt32( 1 ) );
        node = combineSort( sortDocument, node, rowType );

        //
        // Step 4:
        // Projection to remove field distanceField
        if ( !keepDistanceField ) {
            node = LogicalDocumentProject.create( node, Map.of(), List.of( distanceField ), Map.of() );
        }

        return node;
    }


    private RexNode convertEntry( String key, String parentKey, BsonValue bsonValue, AlgDataType rowType ) {
        List<RexNode> operands = new ArrayList<>();
        if ( !key.startsWith( "$" ) ) {
            return convertField( parentKey == null || parentKey.isEmpty() ? key : parentKey + "." + key, bsonValue, rowType );
        } else {
            if ( operators.contains( key ) ) {
                if ( gates.containsKey( key ) ) {
                    return convertGate( key, parentKey, bsonValue, rowType );

                } else if ( singleMathOperators.containsKey( key ) ) {
                    return convertSingleMath( key, bsonValue, rowType );
                } else if ( key.equals( "$mod" ) ) {
                    RexNode id = getIdentifier( parentKey, rowType );
                    return convertMod( id, bsonValue, rowType );
                } else if ( mathOperators.containsKey( key ) ) {
                    // special cases have to id in the array, like $arrayElem
                    boolean losesContext = parentKey != null;
                    RexNode id = null;
                    if ( losesContext ) {
                        // we lose context to the parent and have to "drop it" as we move into $subtract or $eq
                        id = getIdentifier( parentKey, rowType );
                    }
                    RexNode node = convertMath( key, bsonValue, rowType );
                    if ( losesContext && id != null ) {
                        AlgDataType type = cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN );
                        return new RexCall( type, OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_EQUALS ), Arrays.asList( id, node ) );
                    } else {
                        return node;
                    }
                } else {
                    return switch ( key ) {
                        case "$exists" -> convertExists( bsonValue, parentKey, rowType );
                        case "$type" -> convertType( bsonValue, parentKey, rowType );
                        case "$expr" -> convertExpr( bsonValue, rowType );
                        case "$jsonSchema" ->
                            // jsonSchema is a general match
                                convertJsonSchema( bsonValue, rowType );
                        case "$all" -> convertAll( bsonValue, parentKey, rowType );
                        case "$elemMatch" -> convertElemMatch( bsonValue, parentKey, rowType );
                        case "$size" -> convertSize( bsonValue, parentKey, rowType );
                        default -> translateLogical( key, parentKey, bsonValue, rowType );
                    };
                }
            }  // handle others
        }
        return getFixedCall( operands, OperatorRegistry.get( OperatorName.AND ), PolyType.BOOLEAN );
    }


    private RexNode convertMod( RexNode id, BsonValue bsonValue, AlgDataType rowType ) {
        String msg = "$mod requires an array of two values or documents.";
        if ( !bsonValue.isArray() && bsonValue.asArray().size() != 2 ) {
            throw new GenericRuntimeException( msg );
        }

        BsonValue divider = bsonValue.asArray().get( 0 );
        RexNode rexDiv;
        if ( divider.isDocument() ) {
            rexDiv = translateDocument( divider.asDocument(), rowType, null );
        } else if ( divider.isNumber() ) {
            rexDiv = convertLiteral( divider );
        } else {
            throw new GenericRuntimeException( msg );
        }

        BsonValue remainder = bsonValue.asArray().get( 1 );
        RexNode rexRemainder;
        if ( remainder.isDocument() ) {
            rexRemainder = translateDocument( remainder.asDocument(), rowType, null );
        } else if ( remainder.isNumber() ) {
            rexRemainder = convertLiteral( remainder );
        } else {
            throw new GenericRuntimeException( msg );
        }

        RexNode node = new RexCall(
                this.cluster.getTypeFactory().createPolyType( PolyType.INTEGER ),
                OperatorRegistry.get( OperatorName.MOD ),
                Arrays.asList(
                        this.builder.makeCast( cluster.getTypeFactory().createPolyType( PolyType.INTEGER ), id ),
                        rexDiv ) );

        AlgDataType type = cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN );

        return new RexCall( type, OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_EQUALS ), Arrays.asList( node, rexRemainder ) );
    }


    private RexNode convertSliceExpression( BsonValue value, AlgDataType rowType ) {
        if ( !(value instanceof BsonArray operands) || (operands.size() != 2 && operands.size() != 3) ) {
            throw new GenericRuntimeException( "$slice requires an array expression, an optional position and a count" );
        }
        return new RexCall( DocumentType.ofDoc(), OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_SLICE ),
                operands.stream().map( operand -> convertExpressionValue( operand, rowType ) ).toList() );
    }


    /**
     * Converts a $arrayElemAt projection
     * <pre>
     *     { $arrayElemAt: [ <array>, <idx> ] }
     * </pre>
     *
     * @param value the BSON object, which holds the $arrayElemAt information
     * @param rowType the row information onto which the projection is applied
     * @return the applied node
     */
    private RexNode convertArrayAt( BsonValue value, AlgDataType rowType ) {
        if ( !(value instanceof BsonArray operands) || operands.size() != 2 ) {
            throw new GenericRuntimeException( "$arrayElemAt requires exactly two operands" );
        }
        List<RexNode> nodes = operands.stream().map( operand -> convertExpressionValue( operand, rowType ) ).toList();
        return new RexCall( any, OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_ITEM ), nodes );
    }


    private RexNode convertMath( String key, BsonValue bsonValue, AlgDataType rowType ) {
        if ( key.equals( "$literal" ) ) {
            return convertLiteral( bsonValue );
        }
        if ( key.equals( "$sum" ) ) {
            RexNode input = convertExpressionValue( bsonValue, rowType );
            List<RexNode> arguments = bsonValue instanceof BsonArray array && array.size() == 1
                    ? List.of( input, cluster.getRexBuilder().makeLiteral( true ) )
                    : List.of( input );
            return new RexCall( DocumentType.ofDoc(), mathOperators.get( key ), arguments );
        }
        String errorMsg = "After a " + String.join( ",", mathOperators.keySet() ) + " a list of literals or documents is needed.";
        if ( !bsonValue.isArray() ) {
            throw new GenericRuntimeException( errorMsg );
        }
        List<RexNode> nodes = bsonValue.asArray().stream().map( operand -> convertExpressionValue( operand, rowType ) )
                .collect( Collectors.toCollection( ArrayList::new ) );
        return getMathCall( key, nodes );
    }


    private RexNode getMathCall( String key, List<RexNode> operands ) {
        Operator operator = mathOperators.get( key );
        if ( List.of( "$divide", "$subtract", "$mod", "$pow" ).contains( key ) ) {
            if ( operands.size() != 2 ) {
                throw new GenericRuntimeException( key + " requires exactly two operands" );
            }
            AlgDataType type = key.equals( "$subtract" ) ? nullableAny : DocumentType.ofDoc();
            return new RexCall( type, operator, operands );
        }
        if ( key.equals( "$add" ) ) {
            return new RexCall( DocumentType.ofDoc(), operator, operands );
        }
        if ( key.equals( "$multiply" ) ) {
            return operands.stream().reduce( (left, right) -> new RexCall( nullableAny, operator, List.of( left, right ) ) )
                    .orElseGet( () -> convertLiteral( new BsonInt32( 1 ) ) );
        }
        return getFixedCall( operands, operator, PolyType.ANY );
    }


    private RexNode convertDistance( BsonValue bsonValue, boolean isSpherical, AlgDataType rowType ) {
        BsonArray bsonArray = bsonValue.asArray();
        List<RexNode> operands = new ArrayList<>();
        assert bsonArray.size() == 3;
        BsonValue distanceField = bsonArray.get( 0 );
        BsonValue coordinates = bsonArray.get( 1 );
        BsonValue distanceMultiplier = bsonArray.get( 2 );

        // Reference to field from document
        operands.add( getIdentifier( distanceField.asString().getValue().substring( 1 ), rowType ) );

        PolyGeometry polyGeometry;
        if ( coordinates.isDocument() ) {
            BsonDocument geometry = coordinates.asDocument();
            try {
                polyGeometry = PolyGeometry.fromGeoJson( geometry.toJson() );
            } catch ( InvalidGeometryException e ) {
                throw new RuntimeException( e );
            }
        } else if ( coordinates.isArray() ) {
            GeometryFactory geoFactory = isSpherical
                    ? new GeometryFactory( new PrecisionModel(), WGS_84 )
                    : new GeometryFactory();
            Coordinate point = convertArrayToCoordinate( coordinates.asArray() );
            polyGeometry = new PolyGeometry( geoFactory.createPoint( point ) );
        } else {
            throw new GenericRuntimeException( "$near supports either a legacy coordinate pair of the form [x, y] or a $geometry object." );
        }
        // Geometry from filter
        operands.add( convertGeometry( polyGeometry ) );

        operands.add( convertLiteral( distanceMultiplier ) );

        return getFixedCall( operands, OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_GEO_DISTANCE ), PolyType.ANY );
    }


    private RexNode convertSingleMath( String key, BsonValue value, AlgDataType rowType ) {
        Operator op = singleMathOperators.get( key );
        if ( value.isArray() ) {
            throw new GenericRuntimeException( "The " + key + " operator needs either a single expression or a document." );
        }
        RexNode node;
        if ( value.isDocument() ) {
            node = translateDocument( value.asDocument(), rowType, null );
        } else if ( value.isString() && value.asString().getValue().startsWith( "$" ) ) {
            node = getIdentifier( value.asString().getValue().substring( 1 ), rowType );
        } else {
            node = convertLiteral( value );
        }

        return new RexCall( any, op, Collections.singletonList( node ) );
    }


    private RexNode convertGate( String key, String parentKey, BsonValue bsonValue, AlgDataType rowType ) {

        Operator op;
        switch ( key ) {
            case "$and":
                if ( notActive ) {
                    throw new GenericRuntimeException( "$logical operations inside $not operations are not possible." );
                }
                op = OperatorRegistry.get( OperatorName.AND );
                return convertLogicalArray( parentKey, bsonValue, rowType, op, false );
            case "$or":
                if ( notActive ) {
                    throw new GenericRuntimeException( "$logical operations inside $not operations are not possible." );
                }
                op = OperatorRegistry.get( OperatorName.OR );
                return convertLogicalArray( parentKey, bsonValue, rowType, op, false );
            case "$nor":
                if ( notActive ) {
                    throw new GenericRuntimeException( "$logical operations inside $not operations are not possible." );
                }
                op = OperatorRegistry.get( OperatorName.AND );
                return convertLogicalArray( parentKey, bsonValue, rowType, op, true );
            case "$not":
                this.notActive = true;
                op = OperatorRegistry.get( OperatorName.NOT );
                if ( bsonValue.isArray() && bsonValue.asArray().size() == 1 ) {
                    AlgDataType type = cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN );
                    return new RexCall( type, op, Collections.singletonList( translateDocument( bsonValue.asArray().get( 0 ).asDocument(), rowType, parentKey ) ) );
                } else {
                    throw new GenericRuntimeException( "After a $not an array is needed" );
                }

            default:
                throw new GenericRuntimeException( "This logical operator was not recognized:" );
        }
    }


    private RexNode convertLogicalArray( String parentKey, BsonValue bsonValue, AlgDataType rowType, Operator op, boolean isNegated ) {
        String errorMsg = "After logical operators \"$and\",\"$or\" and \"nor\" an array of documents is needed";
        if ( bsonValue.isArray() ) {
            List<RexNode> operands = convertArray( parentKey, bsonValue.asArray(), false, rowType, errorMsg );
            if ( isNegated ) {
                operands = operands.stream().map( this::negate ).toList();
            }
            return getFixedCall( operands, op, PolyType.BOOLEAN );
        } else {
            throw new GenericRuntimeException( errorMsg );
        }
    }


    private List<RexNode> convertArray( String parentKey, BsonArray bsonValue, boolean allowsLiteral, AlgDataType rowType, String errorMsg ) {
        List<RexNode> operands = new ArrayList<>();
        for ( BsonValue value : bsonValue ) {
            if ( value.isDocument() ) {
                operands.add( translateDocument( value.asDocument(), rowType, parentKey ) );
            } else if ( value.isString() && value.asString().getValue().startsWith( "$" ) ) {
                operands.add( getIdentifier( value.asString().getValue().substring( 1 ), rowType ) );
            } else if ( allowsLiteral ) {
                operands.add( convertLiteral( value ) );
            } else {
                throw new GenericRuntimeException( errorMsg );
            }
        }
        return operands;
    }


    private RexNode convertField( String parentKey, BsonValue bsonValue, AlgDataType rowType ) {
        if ( bsonValue instanceof BsonDocument document && !document.isEmpty() && document.getFirstKey().startsWith( "$" ) ) {
            return translateDocument( document, rowType, parentKey );
        }
        if ( bsonValue.isRegularExpression() ) {
            return convertRegex( bsonValue, parentKey, rowType );
        }

        // A literal document or array is an equality operand, including its field order.
        AlgDataType type = cluster.getTypeFactory().createTypeWithNullability( cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ), true );
        return new RexCall(
                type,
                OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_EQUALS ),
                List.of( getIdentifier( parentKey, rowType ), convertLiteral( bsonValue ) ) );
    }


    private RexNode getIdentifier( String parentKey, AlgDataType rowType ) {
        return getIdentifier( parentKey, rowType, false );
    }


    private RexNode getIdentifier( String parentKey, AlgDataType rowType, boolean useAccess ) {
        if ( useAccess ) {
            return attachAccess( parentKey, rowType );
        }
        // as it is possible to query relational schema with mql we have to block this step when this happens
        if ( !usesDocumentModel ) {
            throw new GenericRuntimeException( "The used identifier is not part of the table." );
        }

        // we look if we already extracted a part of the document

        return translateDocValue( null, parentKey );

    }


    private RexNode attachAccess( String parentKey, AlgDataType rowType ) {
        AlgDataTypeField field = rowType.getField( parentKey, false, false );
        return attachAccess( field.getIndex(), rowType );
    }


    private RexNode attachAccess( int index, AlgDataType rowType ) {
        CorrelationId correlId = cluster.createCorrel();
        cluster.getMapCorrelToAlg().put( correlId, LogicalDocumentScan.create( cluster, entity ) );
        return builder.makeFieldAccess( builder.makeCorrel( rowType, correlId ), index );
    }


    private RexNode getFixedCall( List<RexNode> operands, Operator op, PolyType polyType ) {
        if ( operands.size() == 1 ) {
            if ( op.getKind() == Kind.NOT && operands.get( 0 ) instanceof RexCall && ((RexCall) operands.get( 0 )).op.getKind() == Kind.NOT ) {
                // we have a nested NOT, which can be removed
                return ((RexCall) operands.get( 0 )).operands.get( 0 );
            }

            return operands.get( 0 );
        } else {
            List<RexNode> toRemove = new ArrayList<>();
            List<RexNode> toAdd = new ArrayList<>();
            // maybe we have to fix nested AND or OR combinations
            for ( RexNode operand : operands ) {
                if ( operand instanceof RexCall && ((RexCall) operand).op.getName().equals( op.getName() ) ) { // TODO DL maybe remove if not longer same type
                    toAdd.addAll( ((RexCall) operand).operands );
                    toRemove.add( operand );
                }
            }
            if ( !toAdd.isEmpty() ) {
                operands.addAll( toAdd );
                operands.removeAll( toRemove );
            }

            return new RexCall( cluster.getTypeFactory().createTypeWithNullability( cluster.getTypeFactory().createPolyType( polyType ), true ), op, operands );
        }
    }


    private RexNode translateDocument( BsonDocument bsonDocument, AlgDataType rowType, String parentKey ) {
        List<RexNode> operands = new ArrayList<>();

        for ( Entry<String, BsonValue> entry : bsonDocument.entrySet() ) {
            switch ( entry.getKey() ) {
                case "$regex":
                    operands.add( convertRegex( bsonDocument, parentKey, rowType ) );
                    break;
                case "$options":
                    if ( !bsonDocument.containsKey( "$regex" ) ) {
                        throw new GenericRuntimeException( "$options requires $regex" );
                    }
                    break;
                case "$geoIntersects":
                    operands.add( convertGeoIntersects( bsonDocument, parentKey, rowType ) );
                    break;
                case "$geoWithin":
                    operands.add( convertGeoWithin( bsonDocument, parentKey, rowType ) );
                    break;
                case "$near":
                    operands.add( convertNear( bsonDocument, parentKey, false, rowType ) );
                    break;
                case "$nearSphere":
                    operands.add( convertNear( bsonDocument, parentKey, true, rowType ) );
                    break;
                case "$minDistance", "$maxDistance":
                    // Already handled by $near or $nearSphere
                    break;
                default:
                    // normal handling
                    operands.add( convertEntry( entry.getKey(), parentKey, entry.getValue(), rowType ) );
                    break;
            }
        }
        return getFixedCall( operands, OperatorRegistry.get( OperatorName.AND ), PolyType.BOOLEAN );
    }


    private RexNode translateLogical( String key, String parentKey, BsonValue bsonValue, AlgDataType rowType ) {
        List<RexNode> nodes = new ArrayList<>();
        Operator op = mappings.get( key );
        switch ( op.getKind() ) {
            case IN:
            case NOT_IN:
                return convertIn( bsonValue, op, parentKey, rowType );
            default:
                if ( parentKey != null ) {
                    RexNode id = getIdentifier( parentKey, rowType );
                    nodes.add( id );
                }
                nodes.add( convertLiteral( bsonValue ) );
                return new RexCall( cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ), op, nodes );
        }
    }


    /**
     * Translates a $regex filter field
     * <pre>
     *      { <field>: { $regex: /pattern/, $options: '<options>' } }
     *      { <field>: { $regex: 'pattern', $options: '<options>' } }
     *      { <field>: { $regex: /pattern/<options> } }
     * </pre>
     *
     * @param bson the regex information as BSON,
     * which is either a document with the necessary keys ($regex, $options) or BsonRegularExpression
     * @param parentKey the key of the parent document
     * @param rowType the rowType of the node which is filtered by regex
     * @return the filtered node
     */
    private RexNode convertRegex( BsonValue bson, String parentKey, AlgDataType rowType ) {
        String options = "";
        BsonValue regex;
        if ( bson.isDocument() ) {
            BsonDocument bsonDocument = bson.asDocument();
            if ( bsonDocument.containsKey( "$options" ) ) {
                if ( !(bsonDocument.get( "$options" ) instanceof BsonString regexOptions) ) {
                    throw new GenericRuntimeException( "$regex $options must be a string" );
                }
                options = regexOptions.getValue();
            }
            regex = bsonDocument.get( "$regex" );
        } else if ( bson.isRegularExpression() ) {
            regex = bson;
        } else {
            throw new GenericRuntimeException( "$regex either needs to be either a document or a regular expression." );
        }

        String stringRegex;
        if ( regex.isString() ) {
            stringRegex = regex.asString().getValue();
        } else if ( regex.isRegularExpression() ) {
            BsonRegularExpression regbson = regex.asRegularExpression();
            stringRegex = regbson.getPattern();
            options += regbson.getOptions();
        } else {
            throw new GenericRuntimeException( "$regex needs to be either a regular expression or a string" );
        }

        return getRegex( stringRegex, options, parentKey, rowType );
    }


    private RexCall getRegex( String stringRegex, String options, String parentKey, AlgDataType rowType ) {
        return new RexCall(
                cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ),
                OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_REGEX_MATCH ),
                Arrays.asList(
                        getIdentifier( parentKey, rowType ),
                        convertLiteral( new BsonString( stringRegex ) ),
                        convertLiteral( new BsonBoolean( options.contains( "i" ) ) ),
                        convertLiteral( new BsonBoolean( options.contains( "m" ) ) ),
                        convertLiteral( new BsonBoolean( options.contains( "x" ) ) ),
                        convertLiteral( new BsonBoolean( options.contains( "s" ) ) )
                ) );
    }


    private RexNode convertGeoIntersects( BsonValue bson, String parentKey, AlgDataType rowType ) {
        // We convert the $geometry object to a PolyGeometry String.
        BsonDocument geometry = bson.asDocument().get( "$geoIntersects" ).asDocument().get( "$geometry" ).asDocument();
        PolyGeometry polyGeometry;
        try {
            polyGeometry = PolyGeometry.fromGeoJson( geometry.toJson() );
        } catch ( InvalidGeometryException e ) {
            throw new GenericRuntimeException( "$geometry operand of $geoIntersects could not be parsed as GeoJSON.", e );
        }

        return new RexCall(
                cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ),
                OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_GEO_INTERSECTS ),
                Arrays.asList(
                        getIdentifier( parentKey, rowType ),
                        convertGeometry( polyGeometry )
                ) );
    }


    private RexNode convertGeoWithin( BsonValue bson, String parentKey, AlgDataType rowType ) {
        // We convert the $geometry object to a PolyGeometry String.
        BsonDocument geometry = bson.asDocument().get( "$geoWithin" ).asDocument();
        PolyGeometry polyGeometry = null;
        PolyDouble distance = new PolyDouble( -1d );

        if ( geometry.containsKey( "$geometry" ) ) {
            geometry = geometry.get( "$geometry" ).asDocument();
            try {
                polyGeometry = PolyGeometry.fromGeoJson( geometry.toJson() );
            } catch ( InvalidGeometryException e ) {
                throw new GenericRuntimeException( "$geometry operand of $geoWithin could not be parsed as GeoJSON.", e );
            }
        }

        if ( geometry.containsKey( "$box" ) ) {
            BsonArray box = geometry.get( "$box" ).asArray();
            Coordinate bottomLeft = convertArrayToCoordinate( box.get( 0 ).asArray() );
            Coordinate topRight = convertArrayToCoordinate( box.get( 1 ).asArray() );
            Coordinate topLeft = new Coordinate( bottomLeft.x, topRight.y );
            Coordinate bottomRight = new Coordinate( topRight.x, bottomLeft.y );
            // Form a closed Ring, starting on the bottom left and going clockwise.
            Coordinate[] linearRing = new Coordinate[]{
                    bottomLeft,
                    topLeft,
                    topRight,
                    bottomRight,
                    bottomLeft
            };
            GeometryFactory geoFactory = new GeometryFactory();
            polyGeometry = new PolyGeometry( geoFactory.createPolygon( linearRing ) );
        } else if ( geometry.containsKey( "$polygon" ) ) {
            BsonArray polygon = geometry.get( "$polygon" ).asArray();
            ArrayList<Coordinate> linearRing = new ArrayList<>();
            for ( BsonValue coordinate : polygon ) {
                linearRing.add( convertArrayToCoordinate( coordinate.asArray() ) );
            }
            GeometryFactory geoFactory = new GeometryFactory();
            polyGeometry = new PolyGeometry( geoFactory.createPolygon( linearRing.toArray( new Coordinate[0] ) ) );
        } else if ( geometry.containsKey( "$center" ) ) {
            BsonArray circle = geometry.get( "$center" ).asArray();
            Coordinate center = convertArrayToCoordinate( circle.get( 0 ).asArray() );
            double radius = convertBsonValueToDouble( circle.get( 1 ) );
            distance = new PolyDouble( radius );

            // As GeoJSON does not define a circle shape, we will create a Point instead. Then we can
            // check if the distance between the shape and the point is inside the radius.
            GeometryFactory geoFactory = new GeometryFactory();
            polyGeometry = new PolyGeometry( geoFactory.createPoint( center ) );
        } else if ( geometry.containsKey( "$centerSphere" ) ) {
            BsonArray circle = geometry.get( "$centerSphere" ).asArray();
            Coordinate center = convertArrayToCoordinate( circle.get( 0 ).asArray() );
            double radius = convertBsonValueToDouble( circle.get( 1 ) );
            distance = new PolyDouble( radius );

            // As $centerSphere works in the spherical instead of the planar coordinate system, we need
            // to use the default WGS84 CRS when creating the shape.
            GeometryFactory geoFactory = new GeometryFactory( new PrecisionModel(), WGS_84 );
            // As GeoJSON does not define a circle shape, we will create a Point instead. Then we can
            // check if the distance between the shape and the point is inside the radius.
            polyGeometry = new PolyGeometry( geoFactory.createPoint( center ) );
        }

        if ( polyGeometry == null ) {
            throw new GenericRuntimeException( "$geoWithin arguments needs to be one of the following: $geometry, $box, $polygon, $center, $centerSphere" );
        }

        return new RexCall(
                cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ),
                OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_GEO_WITHIN ),
                Arrays.asList(
                        getIdentifier( parentKey, rowType ),
                        convertGeometry( polyGeometry ),
                        // TODO: Possible to have null?
                        convertLiteral( new BsonDouble( distance.doubleValue() ) )
                ) );
    }


    private AlgNode convertGeoNear( BsonValue bson, AlgNode node, AlgDataType rowType ) {
        if ( !bson.isDocument() ) {
            throw new GenericRuntimeException( "$geoNear called without any options" );
        }
        BsonDocument options = bson.asDocument();

        // Required
        // The output field that contains the calculated distsance.
        BsonString distanceField = null;
        PolyGeometry near = null;

        if ( !options.containsKey( "distanceField" ) || !options.containsKey( "near" ) ) {
            throw new GenericRuntimeException( "distanceField and near for $geoNear are required." );
        }

        // Optional
        // Factor to multiply all computed distances by
        BsonDouble distanceMultiplier = new BsonDouble( 1 );
        // Includes a field in the output document with the geometry from the near field.
        BsonString includeLocs = new BsonString( "" );
        // Specify which spatial index should be used when calculating distances
        BsonString key = new BsonString( "" );
        // Filter: The maximum distance the result can be from the point specified in near
        BsonDouble maxDistance = new BsonDouble( -1 );
        // Filter: The minimum distance the result can be from the point specified in near
        BsonDouble minDistance = new BsonDouble( -1 );
        // Determines if $nearSphere or $near semantics should be used. Default: $near.
        boolean spherical = false;

        distanceField = options.getString( "distanceField" );
        BsonValue bsonNear = options.get( "near" );

        if ( options.containsKey( "spherical" ) ) {
            spherical = options.getBoolean( "spherical" ).getValue();
        }

        if ( bsonNear.isArray() ) {
            // When using legacy coordinates, only $minDistance is valid.
            GeometryFactory geoFactory = spherical
                    ? new GeometryFactory( new PrecisionModel(), WGS_84 )
                    : new GeometryFactory();
            Coordinate point = convertArrayToCoordinate( bsonNear.asArray() );
            near = new PolyGeometry( geoFactory.createPoint( point ) );
        } else if ( bsonNear.isDocument() ) {
            if ( !spherical ) {
                throw new GenericRuntimeException( "Cannot use spherical=false when using a GeoJSON object for the near key." );
            }
            BsonDocument nearGeoJson = bsonNear.asDocument();
            BsonDocument geometry = nearGeoJson.getDocument( "$geometry" );
            try {
                near = PolyGeometry.fromGeoJson( geometry.toJson() );
            } catch ( InvalidGeometryException e ) {
                throw new RuntimeException( e );
            }
        } else {
            throw new GenericRuntimeException( " Value of %s must be either an array or a Document ", key );
        }

        if ( options.containsKey( "includeLocs" ) ) {
            includeLocs = options.getString( "includeLocs" );
        }

        if ( options.containsKey( "key" ) ) {
            key = options.getString( "key" );
        }

        if ( options.containsKey( "distanceMultiplier" ) ) {
            BsonNumber multiplier = options.getNumber( "distanceMultiplier" );
            if ( multiplier.isInt32() ) {
                distanceMultiplier = new BsonDouble( multiplier.asInt32().intValue() );
            } else if ( multiplier.isInt64() ) {
                distanceMultiplier = new BsonDouble( (double) multiplier.asInt64().longValue() );
            } else if ( multiplier.isDouble() ) {
                distanceMultiplier = multiplier.asDouble();
            } else {
                throw new GenericRuntimeException( "distanceField must be a number type" );
            }
        }

        if ( options.containsKey( "maxDistance" ) ) {
            BsonNumber maxDist = options.getNumber( "maxDistance" );
            if ( maxDist.isInt32() ) {
                maxDistance = new BsonDouble( maxDist.asInt32().intValue() );
            } else if ( maxDist.isInt64() ) {
                maxDistance = new BsonDouble( (double) maxDist.asInt64().longValue() );
            } else if ( maxDist.isDouble() ) {
                maxDistance = maxDist.asDouble();
            } else {
                throw new GenericRuntimeException( "distanceField must be a number type" );
            }
        }

        if ( options.containsKey( "minDistance" ) ) {
            BsonNumber minDist = options.getNumber( "minDistance" );
            if ( minDist.isInt32() ) {
                minDistance = new BsonDouble( minDist.asInt32().intValue() );
            } else if ( minDist.isInt64() ) {
                minDistance = new BsonDouble( (double) minDist.asInt64().longValue() );
            } else if ( minDist.isDouble() ) {
                minDistance = minDist.asDouble();
            } else {
                throw new GenericRuntimeException( "distanceField must be a number type" );
            }
        }

        RexNode query;
        if ( options.containsKey( "query" ) ) {
            query = translateDocument( options.getDocument( "query" ), rowType, null );
        } else {
            // TODO RB: Is there a better way to represent an empty a non-existant RexCall? null is not allowed.
            query = convertLiteral( new BsonBoolean( false ) );
        }

        return LogicalDocumentFilter.create(
                node,
                new RexCall(
                        cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ),
                        OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_GEO_NEAR ),
                        Arrays.asList(
                                // Required
                                convertGeometry( near ),
                                getIdentifier( distanceField.getValue(), rowType ),
                                // Optional
                                convertLiteral( distanceMultiplier ),
                                getIdentifier( includeLocs.getValue(), rowType ),
                                convertLiteral( key ),
                                convertLiteral( maxDistance ),
                                convertLiteral( minDistance ),
                                query
                                // Spherical is encoded in PolyGeometry as CRS.
                        ) )
        );
    }


    private RexNode convertNear( BsonValue bson, String parentKey, boolean isSpherical, AlgDataType rowType ) {
        String key = isSpherical ? "$nearSphere" : "$near";
        BsonDocument bsonDocument = bson.asDocument();
        BsonValue innerNear = bsonDocument.get( key );

        BsonNumber minDistance = new BsonInt32( -1 );
        BsonNumber maxDistance = new BsonInt32( -1 );
        PolyGeometry polyGeometry;

        if ( innerNear.isArray() ) {
            // When using legacy coordinates, only $minDistance is valid.
            if ( bsonDocument.containsKey( "$maxDistance" ) ) {
                maxDistance = bsonDocument.getNumber( "$maxDistance" );
            }
            GeometryFactory geoFactory = isSpherical
                    ? new GeometryFactory( new PrecisionModel(), WGS_84 )
                    : new GeometryFactory();
            Coordinate point = convertArrayToCoordinate( innerNear.asArray() );
            polyGeometry = new PolyGeometry( geoFactory.createPoint( point ) );
        } else if ( innerNear.isDocument() ) {
            BsonDocument near = innerNear.asDocument();
            BsonDocument geometry = near.getDocument( "$geometry" );
            try {
                polyGeometry = PolyGeometry.fromGeoJson( geometry.toJson() );
            } catch ( InvalidGeometryException e ) {
                throw new RuntimeException( e );
            }
            if ( near.containsKey( "$minDistance" ) ) {
                minDistance = near.get( "$minDistance" ).asNumber();
            }
            if ( near.containsKey( "$maxDistance" ) ) {
                maxDistance = near.get( "$maxDistance" ).asNumber();
            }
        } else {
            throw new GenericRuntimeException( " Value of %s must be either an array or a Document ", key );
        }

        return new RexCall(
                cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ),
                OperatorRegistry.get( QueryLanguage.from( MONGO ), isSpherical ? OperatorName.MQL_NEAR_SPHERE : OperatorName.MQL_NEAR ),
                Arrays.asList(
                        getIdentifier( parentKey, rowType ),
                        convertGeometry( polyGeometry ),
                        convertLiteral( minDistance ),
                        convertLiteral( maxDistance )
                ) );
    }


    /**
     * Converts an $exists field according to the provided information
     *
     * <pre>
     * { field: { $exists: <boolean> } }
     * </pre>
     *
     * @param value the information of the $exists field
     * @param parentKey the name of the parent key
     * @param rowType the row information of the filtered node
     * @return a node with the applied filter
     */
    private RexNode convertExists( BsonValue value, String parentKey, AlgDataType rowType ) {
        if ( !value.isBoolean() ) {
            throw new GenericRuntimeException( "$exists without a boolean is not supported" );
        }

        List<String> keys = Arrays.asList( parentKey.split( "\\." ) );

        return new RexCall(
                cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ),
                OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_EXISTS ),
                List.of( subElement.orElseGet( () -> RexIndexRef.of( 0, rowType ) ), convertLiteral( value.asBoolean() ), getStringArray( keys ) ) );
    }


    private int getIndexOfParentField( String parentKey, AlgDataType rowType ) {
        int index = rowType.getFieldNames().indexOf( parentKey );
        if ( index < 0 ) {
            index = rowType.getFieldNames().indexOf( parentKey.split( "\\." )[0] );
            if ( index < 0 ) {
                throw new GenericRuntimeException( "The field does not exist in the collection" );
            }
        }
        return index;
    }


    private RexNode convertExpressionReference( String reference ) {
        String path = reference.substring( 1 );
        if ( reference.startsWith( "$$" ) ) {
            int separator = reference.indexOf( '.', 2 );
            String variable = separator < 0 ? reference : reference.substring( 0, separator );
            if ( !variable.equals( "$$ROOT" ) && !variable.equals( "$$CURRENT" ) ) {
                throw new GenericRuntimeException( "Unsupported MQL expression variable " + variable );
            }
            if ( separator < 0 ) {
                return expressionFieldReference( List.of() );
            }
            path = reference.substring( separator + 1 );
        }

        List<String> fields = List.of( path.split( "\\.", -1 ) );
        if ( fields.contains( "" ) ) {
            throw new GenericRuntimeException( "Empty field name in MQL expression reference " + reference );
        }
        return expressionFieldReference( fields );
    }


    private RexNode convertExpr( BsonValue bsonValue, AlgDataType rowType ) {
        if ( bsonValue instanceof BsonDocument document && document.size() == 1 && document.getFirstKey().startsWith( "$" ) ) {
            return convertExpressionCall( document, rowType );
        }
        throw new GenericRuntimeException( "After $expr there needs to be an operator document with a single entry" );
    }


    private RexNode expressionFieldReference( List<String> path ) {
        if ( !usesDocumentModel ) {
            throw new GenericRuntimeException( "The used identifier is not part of the table." );
        }
        if ( subElement.isPresent() ) {
            return subElement.get();
        }
        AlgDataType type = DocumentType.ofDoc();
        return new RexCall( type, OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_EXPR_QUERY_VALUE ),
                new RexNameRef( path, null, type ) );
    }


    private RexNode convertExpressionValue( BsonValue value, AlgDataType rowType ) {
        if ( value.isString() && value.asString().getValue().startsWith( "$" ) ) {
            return convertExpressionReference( value.asString().getValue() );
        }
        if ( value instanceof BsonDocument document ) {
            if ( !document.isEmpty() && document.getFirstKey().startsWith( "$" ) ) {
                return convertExpressionCall( document, rowType );
            }
            List<RexNode> operands = new ArrayList<>();
            // Field names are metadata. Values may themselves be expressions.
            BsonArray names = new BsonArray( document.keySet().stream().map( key -> (BsonValue) new BsonString( key ) ).toList() );
            operands.add( convertLiteral( names ) );
            document.values().forEach( field -> operands.add( convertExpressionValue( field, rowType ) ) );
            return new RexCall( DocumentType.ofDoc(), OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_EXPR_DOCUMENT ), operands );
        }
        if ( value instanceof BsonArray array ) {
            List<RexNode> elements = array.stream().map( element -> convertExpressionValue( element, rowType ) ).toList();
            AlgDataType type = cluster.getTypeFactory().createArrayType( nullableAny, elements.size() );
            return new RexCall( type, OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_EXPR_ARRAY ), elements );
        }
        return convertExpressionLiteral( value );
    }


    private RexNode convertExpressionCall( BsonDocument expression, AlgDataType rowType ) {
        if ( expression.size() != 1 ) {
            throw new GenericRuntimeException( "An expression operator document must have exactly one entry" );
        }
        String key = expression.getFirstKey();
        BsonValue value = expression.get( key );
        if ( key.equals( "$literal" ) ) {
            return convertExpressionLiteral( value );
        }
        if ( key.equals( "$arrayElemAt" ) ) {
            return convertArrayAt( value, rowType );
        }
        if ( key.equals( "$slice" ) ) {
            return convertSliceExpression( value, rowType );
        }
        if ( key.equals( "$sum" ) ) {
            return convertMath( key, value, rowType );
        }

        OperatorName comparison = switch ( key ) {
            case "$eq" -> OperatorName.MQL_EXPR_EQUALS;
            case "$ne" -> OperatorName.MQL_EXPR_NOT_EQUALS;
            case "$lt" -> OperatorName.MQL_EXPR_LT;
            case "$lte" -> OperatorName.MQL_EXPR_LTE;
            case "$gt" -> OperatorName.MQL_EXPR_GT;
            case "$gte" -> OperatorName.MQL_EXPR_GTE;
            default -> null;
        };
        if ( comparison != null ) {
            if ( !(value instanceof BsonArray operands) || operands.size() != 2 ) {
                throw new GenericRuntimeException( key + " requires exactly two expression operands" );
            }
            List<RexNode> nodes = operands.stream().map( operand -> convertExpressionValue( operand, rowType ) ).toList();
            AlgDataType type = cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN );
            return new RexCall( type, OperatorRegistry.get( QueryLanguage.from( MONGO ), comparison ), nodes );
        }
        if ( mathOperators.containsKey( key ) && value instanceof BsonArray operands ) {
            List<RexNode> nodes = operands.stream().map( operand -> convertExpressionValue( operand, rowType ) ).collect( Collectors.toCollection( ArrayList::new ) );
            return getMathCall( key, nodes );
        }
        if ( singleMathOperators.containsKey( key ) ) {
            return new RexCall( any, singleMathOperators.get( key ), List.of( convertExpressionValue( value, rowType ) ) );
        }
        throw new GenericRuntimeException( "Unsupported expression operator or operands: " + key );
    }


    private RexNode convertExpressionLiteral( BsonValue value ) {
        if ( value.isNull() ) {
            return builder.constantNull();
        }
        if ( value.isInt64() ) {
            return new RexLiteral( BsonUtil.toPolyValue( value ), DocumentType.ofDoc(), PolyType.DOCUMENT );
        }
        return convertLiteral( value );
    }


    /**
     * Converts a $jsonSchema filter field
     * <pre>
     *     { $jsonSchema: <JSON Schema object> }
     * </pre>
     *
     * @param bsonValue the information of the $jsonSchema in BSON format
     * @param rowType the row information of the filtered node
     * @return a node with the applied filter
     */
    private RexNode convertJsonSchema( BsonValue bsonValue, AlgDataType rowType ) {
        if ( bsonValue.isDocument() ) {
            return new RexCall( nullableAny, OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_JSON_MATCH ), Collections.singletonList( RexIndexRef.of( getIndexOfParentField( DocumentType.DOCUMENT_FIELD, rowType ), rowType ) ) );
        } else {
            throw new GenericRuntimeException( "After $jsonSchema there needs to follow a document" );
        }
    }


    /**
     * Converts a $size filter field
     * <pre>
     *     { $size: <expression> }
     * </pre>
     *
     * @param bsonValue the information of the $size in BSON format
     * @param parentKey the name of the parent key
     * @param rowType the row information of the filtered node
     * @return a node with the applied filter
     */
    private RexNode convertSize( BsonValue bsonValue, String parentKey, AlgDataType rowType ) {
        if ( bsonValue.isNumber() ) {
            RexNode id = getIdentifier( parentKey, rowType );
            return new RexCall( cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ), OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_SIZE_MATCH ), Arrays.asList( id, convertLiteral( bsonValue ) ) );
        } else {
            throw new GenericRuntimeException( "After $size there needs to follow a number" );
        }
    }


    /**
     * Converts a $elemMatch field, this only returns if the fields is an array and a value matches the provided queries
     * <pre>
     *     { <field>: { $elemMatch: { <query1>, <query2>, ... } } }
     * </pre>
     *
     * @param bsonValue the information of the $elemMatch in BSON format
     * @param parentKey the name of the parent key
     * @param rowType the row information of the filtered node
     * @return a node with the applied filter
     */
    private RexNode convertElemMatch( BsonValue bsonValue, String parentKey, AlgDataType rowType ) {
        if ( !bsonValue.isDocument() ) {
            throw new GenericRuntimeException( "After $elemMatch there needs to follow a document" );
        }
        RexNode array = getIdentifier( parentKey, rowType );
        Optional<RexNode> outerElement = subElement;
        subElement = Optional.of( new RexElementRef( array, DocumentType.ofDoc() ) );
        List<RexNode> nodes = new ArrayList<>();
        try {
            for ( Entry<String, BsonValue> entry : bsonValue.asDocument().entrySet() ) {
                nodes.add( convertEntry( entry.getKey(), "", entry.getValue(), rowType ) );
            }
        } finally {
            subElement = outerElement;
        }

        RexNode op = nodes.isEmpty()
                ? cluster.getRexBuilder().makeLiteral( true )
                : getFixedCall( nodes, OperatorRegistry.get( OperatorName.AND ), PolyType.BOOLEAN );

        return new RexCall( cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ),
                OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_ELEM_MATCH ),
                List.of( array, op, convertLiteral( new BsonString( bsonValue.asDocument().toJson() ) ) ) );
    }


    /**
     * Converts an $all field, this only returns if the fields is an array and all fields matches the provided queries
     * <pre>
     *     { <field>: { $all: [ <value1> , <value2> ... ] } }
     * </pre>
     *
     * @param bsonValue the information of the $all in BSON format
     * @param parentKey the name of the parent key
     * @param rowType the row information of the filtered node
     * @return a node with the applied filter
     */
    private RexNode convertAll( BsonValue bsonValue, String parentKey, AlgDataType rowType ) {
        AlgDataType type = cluster.getTypeFactory().createTypeWithNullability( cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ), true );
        if ( bsonValue.isArray() ) {
            List<RexNode> arr = convertArray( parentKey, bsonValue.asArray(), true, rowType, "" );
            RexNode id = getIdentifier( parentKey, rowType );

            List<RexNode> operands = new ArrayList<>();
            for ( RexNode rexNode : arr ) {
                operands.add( new RexCall( type, OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_EQUALS ), Arrays.asList( id, rexNode ) ) );
            }

            return getFixedCall( operands, OperatorRegistry.get( OperatorName.AND ), PolyType.BOOLEAN );
        } else {
            throw new GenericRuntimeException( "After $all there needs to follow a array" );
        }
    }


    /**
     * Converts an $type field, this only the field if it matches the provided type
     * <pre>
     *     { field: { $type: <BSON type> } }
     * </pre>
     * or
     * <pre>
     *     { field: { $type: [ <BSON type1> , <BSON type2>, ... ] } }
     * </pre>
     *
     * @param value the information of the $type in BSON format
     * @param parentKey the name of the parent key
     * @param rowType the row information of the filtered node
     * @return a node with the applied filter
     */
    private RexNode convertType( BsonValue value, String parentKey, AlgDataType rowType ) {
        if ( value instanceof BsonArray array && array.isEmpty() ) {
            throw new GenericRuntimeException( "$type requires at least one BSON type" );
        }
        List<Integer> numbers = value.isArray()
                ? value.asArray().stream().map( this::getSelectorTypeNumber ).toList()
                : List.of( getSelectorTypeNumber( value ) );
        RexCall types = getIntArray( DocumentUtil.removePlaceholderTypes( numbers ) );
        return new RexCall(
                cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ),
                OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_TYPE_MATCH ),
                Arrays.asList( getIdentifier( parentKey, rowType ), types ) );
    }


    private int getSelectorTypeNumber( BsonValue value ) {
        if ( value.isString() ) {
            return DocumentUtil.getTypeNumber( value.asString().getValue() );
        }
        if ( !value.isNumber() ) {
            throw new GenericRuntimeException( "$type expects a BSON type name, a numeric code, or an array of these" );
        }
        BsonNumber number = value.asNumber();
        int code = number.intValue();
        if ( number.doubleValue() != code || code < -1 || code > 127 || code == 0 || BsonType.findByValue( code ) == null ) {
            throw new GenericRuntimeException( "Invalid BSON type code: " + number );
        }
        return code;
    }


    /**
     * Inverts the provided node by wrapping it in a NOT
     *
     * @param node the node, which is wrapped
     * @return the wrapped node
     */
    private RexNode negate( RexNode node ) {
        return new RexCall( cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ), OperatorRegistry.get( OperatorName.NOT ), Collections.singletonList( node ) );
    }


    /**
     * Specifies where an underlying field is located in a document.
     * <pre>
     *  {
     *      key1: val1,
     *      key2: {
     *          key22: "test"
     *      }
     *  }
     * </pre>
     * on retrieval of key22:
     * <pre>
     *     DOC_QUERY_VALUE(["key2", "key22"])
     * </pre>
     *
     * @param index positions of the column in which the parent document is stored
     * @param key the key in the form "key2.key22"
     * @return the node, which defines the retrieval of the underlying key
     */
    public RexNode translateDocValue( @Nullable Integer index, String key ) {
        List<String> names = Arrays.asList( key.split( "\\." ) );
        if ( subElement.isPresent() ) {
            if ( key.isEmpty() ) {
                return subElement.get();
            }
            return new RexCall( DocumentType.ofDoc(), OperatorRegistry.get( QueryLanguage.from( MONGO ), OperatorName.MQL_MATCH_QUERY_VALUE ),
                    List.of( subElement.get(), getStringArray( names ) ) );
        }
        return new RexNameRef( names, index, DocumentType.ofDoc() );
    }


    private RexCall getIntArray( List<Integer> elements ) {
        List<RexNode> rexNodes = new ArrayList<>();
        for ( Integer name : elements ) {
            rexNodes.add( convertLiteral( new BsonInt32( name ) ) );
        }

        AlgDataType type = cluster.getTypeFactory().createArrayType(
                cluster.getTypeFactory().createPolyType( PolyType.INTEGER ),
                rexNodes.size() );
        return DocumentUtil.getArray( rexNodes, type );
    }


    private RexCall getStringArray( List<String> elements ) {
        List<RexNode> rexNodes = new ArrayList<>();
        int maxSize = 0;
        AlgDataType type = cluster.getTypeFactory().createPolyType( PolyType.CHAR, 200 );
        for ( String name : elements ) {
            rexNodes.add( new RexLiteral( PolyString.of( name ), type, PolyType.CHAR ) );
            maxSize = Math.max( name.length(), maxSize );
        }

        AlgDataType arrayType = cluster.getTypeFactory().createArrayType(
                cluster.getTypeFactory().createPolyType( PolyType.CHAR, maxSize ),
                rexNodes.size() );
        return DocumentUtil.getArray( rexNodes, arrayType );
    }


    private RexNode convertLiteral( BsonValue bsonValue ) {
        if ( bsonValue.isNull() ) {
            return builder.constantNull();
        }
        Pair<PolyValue, PolyType> valuePair = RexLiteral.convertType( BsonUtil.toPolyValue( bsonValue ), new DocumentType() );
        return new RexLiteral( valuePair.left, new DocumentType(), valuePair.right );
    }


    private RexNode convertGeometry( PolyGeometry geometry ) {
        Pair<PolyValue, PolyType> valuePair = RexLiteral.convertType( geometry, new DocumentType() );
        return new RexLiteral( valuePair.left, new DocumentType(), valuePair.right );
    }


    /**
     * Converts an $in or $nin operation, by transforming it to an OR with all values
     *
     * @param bsonValue the value, which specifies the $in operation
     * @param op if the operation is an $in or $nin operation
     * @param key the field, which values have to be present in
     * @param rowType the row information of the collection/table
     * @return the transformed $in operation
     */
    private RexNode convertIn( BsonValue bsonValue, Operator op, String key, AlgDataType rowType ) {
        AlgDataType type = cluster.getTypeFactory().createTypeWithNullability( cluster.getTypeFactory().createPolyType( PolyType.BOOLEAN ), true );

        List<RexNode> operands = new ArrayList<>();
        boolean isIn = op.getOperatorName() == OperatorName.IN;
        op = isIn ? OperatorRegistry.get( OperatorName.OR ) : OperatorRegistry.get( OperatorName.AND );
        Operator comparison = OperatorRegistry.get( QueryLanguage.from( MONGO ), isIn ? OperatorName.MQL_EQUALS : OperatorName.MQL_NOT_EQUALS );
        RexNode id = getIdentifier( key, rowType );

        for ( BsonValue literal : bsonValue.asArray() ) {
            if ( literal.isRegularExpression() ) {
                RexNode filter = getRegex( literal.asRegularExpression().getPattern(), literal.asRegularExpression().getOptions(), key, rowType );
                if ( !isIn ) {
                    filter = negate( filter );
                }
                operands.add( filter );
            } else {
                operands.add( new RexCall( type, comparison, Arrays.asList( id, convertLiteral( literal ) ) ) );
            }
        }

        return getFixedCall( operands, op, PolyType.BOOLEAN );
    }


    private AlgNode combineProjection( BsonDocument projection, AlgNode node, AlgDataType rowType, boolean findProjection ) {
        if ( projection.isEmpty() ) {
            if ( findProjection ) {
                return node;
            }
            throw new GenericRuntimeException( "$project requires at least one field" );
        }
        Map<String, BsonValue> fields = new LinkedHashMap<>();
        flattenProjection( projection, "", fields );
        validateProjectionPaths( fields.keySet() );

        Map<String, RexNode> includes = new LinkedHashMap<>();
        List<String> excludes = new ArrayList<>();
        BsonDocument slices = new BsonDocument();
        for ( Entry<String, BsonValue> entry : fields.entrySet() ) {
            String name = entry.getKey();
            BsonValue value = entry.getValue();
            BsonArray slice = findProjection ? findSliceArguments( value ) : null;
            if ( slice != null ) {
                slices.put( name, slice );
            } else if ( value.isBoolean() || value.isNumber() ) {
                if ( isProjectionInclusion( value ) ) {
                    includes.put( name, getIdentifier( name, rowType ) );
                } else {
                    excludes.add( name );
                }
            } else {
                includes.put( name, value.isString() && value.asString().getValue().equals( "$$REMOVE" )
                        ? getIdentifier( "$REMOVE", rowType )
                        : convertExpressionValue( value, rowType ) );
            }
        }

        String id = DocumentType.DOCUMENT_ID;
        boolean keepId = includes.get( id ) instanceof RexNameRef ref && ref.getName().equals( id );
        boolean excludesFields = excludes.stream().anyMatch( name -> !name.equals( id ) );
        if ( excludesFields && includes.size() > (keepId ? 1 : 0) ) {
            throw new GenericRuntimeException( "Include projection and exclude projections are not possible at the same time." );
        }
        if ( !excludesFields && !includes.isEmpty() ) {
            slices.keySet().forEach( name -> includes.put( name, getIdentifier( name, rowType ) ) );
            if ( fields.keySet().stream().noneMatch( name -> name.equals( id ) || name.startsWith( id + "." ) ) ) {
                includes.put( id, getIdentifier( id, rowType ) );
            }
        } else {
            includes.clear();
        }
        return LogicalDocumentProject.create( node, includes, excludes, Map.of(), slices.isEmpty() ? null : convertLiteral( slices ) );
    }


    private AlgNode combineUnset( BsonValue value, AlgNode node ) {
        List<BsonValue> fields = value.isArray() ? value.asArray().getValues() : List.of( value );
        if ( fields.isEmpty() || fields.stream().anyMatch( field -> !field.isString() ) ) {
            throw new GenericRuntimeException( "$unset requires a field name or a nonempty array of field names" );
        }
        List<String> paths = fields.stream().map( field -> field.asString().getValue() ).toList();
        validateProjectionPaths( new HashSet<>( paths ) );
        return LogicalDocumentProject.create( node, Map.of(), paths, Map.of() );
    }


    private static void flattenProjection( BsonDocument projection, String prefix, Map<String, BsonValue> fields ) {
        for ( Entry<String, BsonValue> entry : projection.entrySet() ) {
            String name = prefix + entry.getKey();
            BsonValue value = entry.getValue();
            if ( value instanceof BsonDocument nested ) {
                if ( nested.isEmpty() ) {
                    throw new GenericRuntimeException( "Empty nested projection for " + name );
                }
                if ( !nested.getFirstKey().startsWith( "$" ) ) {
                    flattenProjection( nested, name + ".", fields );
                    continue;
                }
            }
            if ( fields.putIfAbsent( name, value ) != null ) {
                throw new GenericRuntimeException( "Conflicting projection paths: " + name );
            }
        }
    }


    private static void validateProjectionPaths( Set<String> paths ) {
        for ( String name : paths ) {
            if ( name.indexOf( '\0' ) >= 0 || List.of( name.split( "\\.", -1 ) ).contains( "" ) ) {
                throw new GenericRuntimeException( "Invalid projection path: " + name );
            }
            for ( int end = name.indexOf( '.' ); end >= 0; end = name.indexOf( '.', end + 1 ) ) {
                if ( paths.contains( name.substring( 0, end ) ) ) {
                    throw new GenericRuntimeException( "Conflicting projection paths: " + name );
                }
            }
        }
    }


    private static boolean isProjectionInclusion( BsonValue value ) {
        if ( value.isBoolean() ) {
            return value.asBoolean().getValue();
        }
        if ( value.asNumber().doubleValue() != 0 ) {
            return true;
        }
        return value.isDecimal128() && new BigDecimal( value.asDecimal128().getValue().toString() ).signum() != 0;
    }


    private static BsonArray findSliceArguments( BsonValue value ) {
        if ( !(value instanceof BsonDocument expression) || expression.size() != 1 || !expression.containsKey( "$slice" ) ) {
            return null;
        }
        BsonValue argument = expression.get( "$slice" );
        if ( argument.isNumber() ) {
            return new BsonArray( List.of( findSliceInteger( argument ) ) );
        }
        if ( argument instanceof BsonArray array && array.size() == 2 && array.stream().allMatch( BsonValue::isNumber ) ) {
            BsonInt32 count = findSliceInteger( array.get( 1 ) );
            if ( count.getValue() <= 0 ) {
                throw new GenericRuntimeException( "A find $slice with a position requires a positive count" );
            }
            return new BsonArray( List.of( findSliceInteger( array.get( 0 ) ), count ) );
        }
        return null;
    }


    private static BsonInt32 findSliceInteger( BsonValue value ) {
        if ( value.isDecimal128() && value.asDecimal128().getValue().isFinite() ) {
            BigDecimal exact = new BigDecimal( value.asDecimal128().getValue().toString() );
            return new BsonInt32( exact.max( BigDecimal.valueOf( Integer.MIN_VALUE ) ).min( BigDecimal.valueOf( Integer.MAX_VALUE ) ).intValue() );
        }
        return new BsonInt32( (int) value.asNumber().doubleValue() );
    }


    private AlgNode combineAddFields( BsonValue value, AlgNode node, AlgDataType rowType, boolean updating ) {
        if ( !(value instanceof BsonDocument fields) ) {
            throw new GenericRuntimeException( "$addFields requires a document" );
        }
        if ( fields.isEmpty() ) {
            return node;
        }
        Map<String, RexNode> additions = new LinkedHashMap<>();
        fields.forEach( ( name, expression ) -> addProjectionAssignments( name, expression, rowType, additions ) );
        for ( String name : additions.keySet() ) {
            if ( updating && (name.equals( DocumentType.DOCUMENT_ID ) || name.startsWith( DocumentType.DOCUMENT_ID + "." )) ) {
                throw new GenericRuntimeException( "The _id field is immutable." );
            }
            for ( int end = name.indexOf( '.' ); end >= 0; end = name.indexOf( '.', end + 1 ) ) {
                if ( additions.containsKey( name.substring( 0, end ) ) ) {
                    throw new GenericRuntimeException( "Conflicting $addFields paths: " + name );
                }
            }
        }
        return LogicalDocumentProject.create( node, Map.of(), List.of(), additions );
    }


    private void addProjectionAssignments( String name, BsonValue expression, AlgDataType rowType, Map<String, RexNode> additions ) {
        if ( List.of( name.split( "\\.", -1 ) ).contains( "" ) ) {
            throw new GenericRuntimeException( "Empty component in $addFields path: " + name );
        }
        if ( expression instanceof BsonDocument nested && !nested.isEmpty() && !nested.getFirstKey().startsWith( "$" ) ) {
            nested.forEach( ( key, value ) -> {
                if ( key.contains( "." ) || key.startsWith( "$" ) ) {
                    throw new GenericRuntimeException( "Invalid field name in a nested $addFields specification: " + key );
                }
                addProjectionAssignments( name + "." + key, value, rowType, additions );
            } );
            return;
        }
        RexNode fieldValue;
        if ( expression instanceof BsonDocument document && document.isEmpty() ) {
            // Older MongoDB servers reject an empty sub-object unless it is an explicit literal.
            fieldValue = convertExpressionLiteral( document );
        } else if ( expression.isString() && expression.asString().getValue().equals( "$$REMOVE" ) ) {
            fieldValue = getIdentifier( "$REMOVE", rowType );
        } else {
            fieldValue = convertExpressionValue( expression, rowType );
        }
        if ( additions.putIfAbsent( name, fieldValue ) != null ) {
            throw new GenericRuntimeException( "Conflicting $addFields paths: " + name );
        }
    }


}

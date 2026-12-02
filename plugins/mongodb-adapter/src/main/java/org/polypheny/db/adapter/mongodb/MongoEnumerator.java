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
 *
 * This file incorporates code covered by the following terms:
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.polypheny.db.adapter.mongodb;


import com.mongodb.client.MongoCursor;
import com.mongodb.client.gridfs.GridFSBucket;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map.Entry;
import java.util.Set;
import java.util.function.Function;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.function.Function1;
import org.apache.commons.lang3.NotImplementedException;
import org.bson.BsonDocument;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.bson.Document;
import org.polypheny.db.adapter.mongodb.util.MongoTupleType;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyInterval;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.type.entity.spatial.PolyGeometry;
import org.polypheny.db.type.entity.temporal.PolyBsonTemporal;
import org.polypheny.db.type.entity.temporal.PolyDate;
import org.polypheny.db.type.entity.temporal.PolyTime;
import org.polypheny.db.type.entity.temporal.PolyTimestamp;
import org.polypheny.db.util.BsonUtil;


/**
 * Enumerator that reads from a MongoDB collection.
 */
class MongoEnumerator implements Enumerator<PolyValue[]> {

    protected final Iterator<PolyValue[]> cursor;
    protected final GridFSBucket bucket;
    protected PolyValue[] current;


    /**
     * Creates a MongoEnumerator.
     *
     * @param cursor Mongo iterator (usually a {@link com.mongodb.ServerCursor})
     */
    MongoEnumerator( Iterator<PolyValue[]> cursor, GridFSBucket bucket ) {
        this.cursor = cursor;
        this.bucket = bucket;
    }


    @Override
    public PolyValue[] current() {
        return current;
    }


    @Override
    public boolean moveNext() {
        try {
            if ( cursor.hasNext() ) {
                current = cursor.next();
                return true;
            } else {
                current = null;
                return false;
            }
        } catch ( Exception e ) {
            throw new GenericRuntimeException( e );
        }
    }


    @Override
    public void reset() {
        throw new UnsupportedOperationException();
    }


    @Override
    public void close() {
        if ( cursor instanceof MongoCursor ) {
            ((MongoCursor<?>) cursor).close();
        }
        // AggregationOutput implements Iterator but not DBCursor. There is no available close() method -- apparently there is no open resource.
    }


    static <E> Function1<Document, E> mapGetter() {
        return a0 -> (E) a0;
    }


    /**
     *
     */
    static Function1<Document, PolyValue[]> listGetter( final MongoTupleType type ) {
        List<Function<BsonValue, PolyValue>> trans = new ArrayList<>();
        for ( MongoTupleType sub : type.subs ) {
            String adjustedName = sub.name.startsWith( "$f" ) ? "_" + sub.name.substring( 2 ) : sub.name;
            trans.add( o -> convert( o.asDocument().get( adjustedName ), sub ) );
        }
        if ( type.type == PolyType.DOCUMENT ) {
            trans.add( o -> convert( o, type ) );
        }

        return e -> {
            BsonDocument doc = e.toBsonDocument();

            return trans.stream().map( t -> t.apply( doc ) ).toArray( PolyValue[]::new );
        };
    }


    static Function1<Document, PolyValue[]> getter( MongoTupleType tupleType ) {
        return tupleType == null
                ? mapGetter()
                : listGetter( tupleType );
    }


    private static PolyValue convert( BsonValue o, MongoTupleType type ) {
        if ( o == null || o.isNull() ) {
            return new PolyNull();
        }

        return switch ( type.type ) {
            case BIGINT -> PolyLong.of( o.asNumber().longValue() );
            case INTEGER, SMALLINT, TINYINT -> {
                if ( o.isNumber() ) {
                    yield PolyInteger.of( o.asNumber().intValue() );
                } else if ( o.isDecimal128() ) {
                    // mongodb handles -0 separately to 0
                    yield PolyInteger.of( o.asDecimal128().decimal128Value().doubleValue() );
                } else {
                    throw new NotImplementedException();
                }
            }
            case BOOLEAN -> PolyBoolean.of( o.asBoolean().getValue() );
            case TEXT, CHAR, VARCHAR -> {
                if ( o.isString() ) {
                    yield PolyString.of( o.asString().getValue() );
                } else if ( o.isDocument() ) {
                    BsonDocument doc = o.asDocument();
                    Set<Entry<String, BsonValue>> entries = doc.entrySet();
                    if ( entries.size() != 1 ) {
                        throw new NotImplementedException( "Expected exactly one key in BSON document to string" );
                    }
                    Entry<String, BsonValue> s = entries.stream().findFirst().get();
                    if ( !s.getKey().equals( "$literal" ) ) {
                        throw new NotImplementedException( String.format( "Expected exactly one key '$literal' not '%s' in BSON document to string", s.getKey() ) );
                    }
                    yield PolyString.of( s.getValue().asString().getValue() );
                } else {
                    throw new NotImplementedException( String.format( "Cannot convert BSON object of type %s to string", o.getBsonType() ) );
                }
            }
            case DECIMAL -> {
                if ( o.isNumber() ) {
                    yield PolyBigDecimal.of( o.asNumber().doubleValue() );
                } else if ( o.isDecimal128() ) {
                    yield PolyBigDecimal.of( o.asDecimal128().decimal128Value().bigDecimalValue() );
                } else {
                    throw new NotImplementedException();
                }
            }
            case FLOAT, REAL, DOUBLE -> {
                if ( o.isNumber() ) {
                    yield PolyDouble.of( o.asNumber().doubleValue() );
                } else if ( o.isDecimal128() ) {
                    yield PolyDouble.of( o.asDecimal128().decimal128Value().bigDecimalValue().doubleValue() );
                } else {
                    throw new NotImplementedException();
                }
            }
            case FILE, AUDIO, IMAGE, VIDEO -> handleMultimedia( o, type );
            case INTERVAL -> new PolyInterval( o.asDocument().get( BsonUtil.DOC_MILLIS_KEY ).asNumber().longValue(), o.asDocument().get( BsonUtil.DOC_MONTH_KEY ).asNumber().longValue() );
            case BINARY, VARBINARY -> PolyBinary.of( o.asBinary().getData() );
            case TIMESTAMP -> PolyTimestamp.of( o.asNumber().longValue() );
            case TIME -> PolyTime.of( o.asNumber().longValue() );
            case DATE -> PolyDate.of( o.asNumber().longValue() );
            case DOCUMENT -> polyDocumentFromBson( o.asDocument() );
            case ARRAY -> BsonUtil.toPolyValue( o.asArray() );
            case GEOMETRY -> PolyGeometry.of( o.asString().getValue() );
            default -> throw new NotImplementedException();
        };

    }


    /**
     * This only requires to handle binary files, interaction with bucket is handled before.
     *
     * @param value the data
     * @param type the describing type of the data
     * @return the transformed PolyValue
     */
    private static PolyValue handleMultimedia( BsonValue value, MongoTupleType type ) {
        if ( value.isBinary() ) {
            return PolyBinary.of( value.asBinary().getData() );
        }
        throw new GenericRuntimeException( "Multimedia type " + type.type + " is not correctly handled." );
    }


    private static PolyDocument polyDocumentFromBson( BsonDocument document ) {
        PolyDocument doc = new PolyDocument();
        for ( String key : document.keySet() ) {
            doc.put( PolyString.of( key ), convert( document.get( key ), document.get( key ).getBsonType() ) );
        }
        return doc;
    }


    private static PolyValue convert( BsonValue value, BsonType bsonType ) {
        return switch ( bsonType ) {
            case DOUBLE -> PolyDouble.of( value.asDouble().getValue() );
            case STRING -> PolyString.of( value.asString().getValue() );
            case DOCUMENT -> polyDocumentFromBson( value.asDocument() );
            case ARRAY -> PolyList.of( value.asArray().getValues().stream().map( v -> convert( v, v.getBsonType() ) ).toArray( PolyValue[]::new ) );
            case BINARY -> PolyBinary.of( value.asBinary().getData() );
            case OBJECT_ID -> PolyString.of( value.asObjectId().getValue().toHexString() );
            case BOOLEAN -> PolyBoolean.of( value.asBoolean().getValue() );
            case DATE_TIME -> new PolyBsonTemporal( false, value.asDateTime().getValue() );
            case NULL -> PolyNull.NULL;
            case INT32 -> PolyInteger.of( value.asInt32().getValue() );
            case TIMESTAMP -> new PolyBsonTemporal( true, value.asTimestamp().getValue() );
            case INT64 -> PolyLong.of( value.asInt64().getValue() );
            case DECIMAL128 -> PolyBigDecimal.of( value.asDecimal128().decimal128Value().bigDecimalValue() );
            default -> throw new NotImplementedException();
        };
    }


}

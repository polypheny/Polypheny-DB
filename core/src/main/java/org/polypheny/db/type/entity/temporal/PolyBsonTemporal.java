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

package org.polypheny.db.type.entity.temporal;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.activej.serializer.annotations.Deserialize;
import io.activej.serializer.annotations.Serialize;
import lombok.EqualsAndHashCode;
import lombok.Value;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.bson.BsonDateTime;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.jetbrains.annotations.NotNull;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;

/** A BSON UTC date in milliseconds or a logical BSON timestamp with an unsigned increment. */
@Value
@EqualsAndHashCode(callSuper = true)
public class PolyBsonTemporal extends PolyValue {

    @Serialize
    @JsonProperty("logicalTimestamp")
    public boolean logicalTimestamp;
    @Serialize
    @JsonProperty("value")
    public long value;

    @JsonCreator
    public PolyBsonTemporal( @Deserialize("logicalTimestamp") @JsonProperty("logicalTimestamp") boolean logicalTimestamp,
            @Deserialize("value") @JsonProperty("value") long value ) {
        super( PolyType.BSON_TEMPORAL );
        this.logicalTimestamp = logicalTimestamp;
        this.value = value;
    }


    public BsonValue toBson() {
        return logicalTimestamp ? new BsonTimestamp( value ) : new BsonDateTime( value );
    }


    @Override
    public String toJson() {
        if ( logicalTimestamp ) {
            return "{\"$timestamp\":{\"t\":" + (value >>> 32) + ",\"i\":" + (value & 0xFFFFFFFFL) + "}}";
        }
        return "{\"$date\":{\"$numberLong\":\"" + value + "\"}}";
    }


    @Override
    public int compareTo( @NotNull PolyValue other ) {
        if ( !(other instanceof PolyBsonTemporal temporal) ) {
            return -1;
        }
        if ( logicalTimestamp != temporal.logicalTimestamp ) {
            return Boolean.compare( logicalTimestamp, temporal.logicalTimestamp );
        }
        return logicalTimestamp ? Long.compareUnsigned( value, temporal.value ) : Long.compare( value, temporal.value );
    }


    @Override
    public Expression asExpression() {
        return Expressions.new_( PolyBsonTemporal.class, Expressions.constant( logicalTimestamp ), Expressions.constant( value ) );
    }


    @Override
    public PolyBsonTemporal copy() {
        return this;
    }


    @Override
    public @NotNull Long deriveByteSize() {
        return Long.BYTES + 1L;
    }


    @Override
    public BsonValue toJava() {
        return toBson();
    }


    @Override
    public String toString() {
        return toJson();
    }

}

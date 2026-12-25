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

package org.polypheny.db.catalog.entity.mapping.rules;

import static org.polypheny.db.catalog.entity.mapping.rules.RuleDefinition.orderedSet;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.activej.serializer.annotations.SerializeClass;
import io.activej.serializer.annotations.SerializeNullable;
import io.activej.serializer.annotations.SerializeRecord;
import java.util.Set;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyValue;

@SerializeRecord
public record RelConvertColumnMappingRule( @JsonProperty long targetLogicalColumnId,
        @JsonProperty @SerializeNullable @SerializeClass(MappingValueSerializerDef.class) PolyValue defaultValue, @JsonProperty boolean errorAsDefault ) implements RelColumnMappingRule {

    public static final RuleDefinition<RelConvertColumnMappingRule> DEFINITION =
            new RuleDefinition<>( "REL_CONVERT_COLUMN", "Convert", RelConvertColumnMappingRule.class,
                    orderedSet( PolyType.BOOLEAN, PolyType.TINYINT, PolyType.SMALLINT, PolyType.INTEGER, PolyType.BIGINT,
                            PolyType.DECIMAL, PolyType.FLOAT, PolyType.REAL, PolyType.DOUBLE,
                            PolyType.DATE, PolyType.TIME, PolyType.TIMESTAMP, PolyType.INTERVAL,
                            PolyType.CHAR, PolyType.VARCHAR, PolyType.TEXT, PolyType.BINARY, PolyType.VARBINARY,
                            PolyType.JSON, PolyType.GEOMETRY, PolyType.FILE, PolyType.IMAGE, PolyType.VIDEO, PolyType.AUDIO ),
                    orderedSet( MappingValueType.STRING, MappingValueType.NUMBER, MappingValueType.BOOLEAN, MappingValueType.NULL, MappingValueType.ERROR ),
                    Set.of() );


    public static boolean supports( AlgDataType source, AlgDataType target ) {
        return ScalarConversions.supports( source, target ) && DEFINITION.supportedTargetTypes().contains( target.getPolyType() );
    }

}

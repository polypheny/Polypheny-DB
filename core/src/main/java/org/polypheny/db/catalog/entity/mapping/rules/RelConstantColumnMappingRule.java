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

import java.util.Set;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.activej.serializer.annotations.SerializeClass;
import io.activej.serializer.annotations.SerializeNullable;
import io.activej.serializer.annotations.SerializeRecord;
import org.polypheny.db.type.entity.PolyValue;


/**
 * Sets a target column to a constant value without reading a source field.
 * */
@SerializeRecord
public record RelConstantColumnMappingRule( @JsonProperty long targetLogicalColumnId,
                                            @JsonProperty @SerializeNullable @SerializeClass(MappingValueSerializerDef.class) PolyValue value ) implements RelColumnMappingRule {

    public static final RuleDefinition<RelConstantColumnMappingRule> DEFINITION =
            new RuleDefinition<>( "REL_CONSTANT_COLUMN", "Constant", RelConstantColumnMappingRule.class,
                    Set.of(),
                    Set.of(),
                    orderedSet( MappingValueType.STRING, MappingValueType.NUMBER, MappingValueType.BOOLEAN, MappingValueType.NULL ) ); // supported default value types

}

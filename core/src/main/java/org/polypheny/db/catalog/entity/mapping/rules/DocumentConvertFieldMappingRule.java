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
import java.util.List;
import java.util.Set;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;

/**
 * DocumentConvertFieldMappingRule
 * specifies how to copy a source document field to a target path with type conversion
 */
@SerializeRecord
public record DocumentConvertFieldMappingRule( @JsonProperty List<String> sourcePath, @JsonProperty List<String> targetPath,
                                            @JsonProperty @SerializeNullable PolyType targetType, @JsonProperty @SerializeNullable Integer precision,
                                            @JsonProperty @SerializeNullable Integer scale,
                                            @JsonProperty @SerializeNullable @SerializeClass(MappingValueSerializerDef.class) PolyValue defaultValue,
                                            @JsonProperty boolean errorAsDefault ) implements DocumentFieldMappingRule {

    public static final RuleDefinition<DocumentConvertFieldMappingRule> DEFINITION =
            new RuleDefinition<>( "DOCUMENT_CONVERT_FIELD", "Convert", DocumentConvertFieldMappingRule.class,
                    orderedSet( PolyType.BOOLEAN, PolyType.INTEGER, PolyType.BIGINT, PolyType.DECIMAL,
                            PolyType.DOUBLE, PolyType.VARCHAR, PolyType.DATE, PolyType.TIME, PolyType.TIMESTAMP ),
                    orderedSet( MappingValueType.STRING, MappingValueType.NUMBER, MappingValueType.BOOLEAN, MappingValueType.NULL, MappingValueType.ERROR ),
                    Set.of() );


    public DocumentConvertFieldMappingRule {
        sourcePath = sourcePath == null ? List.of() : List.copyOf( sourcePath );
        targetPath = targetPath == null ? List.of() : List.copyOf( targetPath );
    }

}

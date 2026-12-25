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
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;

@SerializeRecord
public record RelToDocumentCopyColumnMappingRule( @JsonProperty long sourceColumnId,
                                                  @JsonProperty List<String> targetPath,
                                                  @JsonProperty @SerializeNullable @SerializeClass(MappingValueSerializerDef.class) PolyValue defaultValue ) implements RelToDocumentColumnMappingRule {

    public static final Set<PolyType> SUPPORTED_SOURCE_TYPES = Collections.unmodifiableSet( EnumSet.of(
            PolyType.BOOLEAN, PolyType.TINYINT, PolyType.SMALLINT, PolyType.INTEGER, PolyType.BIGINT,
            PolyType.DECIMAL, PolyType.FLOAT, PolyType.REAL, PolyType.DOUBLE, PolyType.CHAR, PolyType.VARCHAR,
            PolyType.TEXT, PolyType.DATE, PolyType.TIME, PolyType.TIMESTAMP ) );

    public static final RuleDefinition<RelToDocumentCopyColumnMappingRule> DEFINITION =
            new RuleDefinition<>( "REL_TO_DOCUMENT_COPY_COLUMN", "Copy", RelToDocumentCopyColumnMappingRule.class,
                    Set.of(), orderedSet( MappingValueType.STRING, MappingValueType.NUMBER, MappingValueType.BOOLEAN, MappingValueType.NULL ), Set.of() );


    public RelToDocumentCopyColumnMappingRule {
        targetPath = targetPath == null ? List.of() : List.copyOf( targetPath );
    }

}


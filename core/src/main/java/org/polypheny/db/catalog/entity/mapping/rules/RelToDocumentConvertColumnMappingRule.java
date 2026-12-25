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

import com.fasterxml.jackson.annotation.JsonProperty;
import io.activej.serializer.annotations.SerializeClass;
import io.activej.serializer.annotations.SerializeNullable;
import io.activej.serializer.annotations.SerializeRecord;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.type.PolyTypeUtil;
import org.polypheny.db.type.entity.PolyValue;

@SerializeRecord
public record RelToDocumentConvertColumnMappingRule( @JsonProperty long sourceColumnId,
        @JsonProperty List<String> targetPath,
        @JsonProperty @SerializeNullable PolyType targetType,
        @JsonProperty @SerializeNullable Integer precision,
        @JsonProperty @SerializeNullable Integer scale,
        @JsonProperty @SerializeNullable @SerializeClass(MappingValueSerializerDef.class) PolyValue defaultValue,
        @JsonProperty boolean errorAsDefault ) implements RelToDocumentColumnMappingRule {

    public static final Set<PolyType> SUPPORTED_TARGET_TYPES = Collections.unmodifiableSet( EnumSet.of(
            PolyType.BOOLEAN, PolyType.INTEGER, PolyType.BIGINT, PolyType.DECIMAL,
            PolyType.DOUBLE, PolyType.VARCHAR, PolyType.DATE, PolyType.TIME, PolyType.TIMESTAMP, PolyType.DOCUMENT ) );

    public static final Set<MappingValueType> SUPPORTED_DEFAULT_TYPES = Collections.unmodifiableSet( EnumSet.of(
            MappingValueType.STRING, MappingValueType.NUMBER, MappingValueType.BOOLEAN, MappingValueType.NULL, MappingValueType.ERROR ) );

    public static final RuleDefinition<RelToDocumentConvertColumnMappingRule> DEFINITION =
            new RuleDefinition<>( "REL_TO_DOCUMENT_CONVERT_COLUMN", "Convert", RelToDocumentConvertColumnMappingRule.class,
                    SUPPORTED_TARGET_TYPES, SUPPORTED_DEFAULT_TYPES, Set.of() );


    public RelToDocumentConvertColumnMappingRule {
        targetPath = targetPath == null ? List.of() : List.copyOf( targetPath );
    }


    public AlgDataType targetDataType( AlgDataTypeFactory factory ) {
        int resolvedPrecision = PolyTypeUtil.resolvePrecision( targetType, precision );
        AlgDataType type = targetType.allowsScale()
                ? factory.createPolyType( targetType, resolvedPrecision, PolyTypeUtil.resolveScale( targetType, scale ) )
                : targetType.allowsPrec() ? factory.createPolyType( targetType, resolvedPrecision ) : factory.createPolyType( targetType );
        return factory.createTypeWithNullability( type, true );
    }

}


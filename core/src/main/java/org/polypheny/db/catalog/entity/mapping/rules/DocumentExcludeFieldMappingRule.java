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
import io.activej.serializer.annotations.SerializeRecord;
import java.util.List;
import java.util.Set;

/**
 * DocumentExcludeFieldMappingRule
 * specifies the source document field to exclude from the mapped document.
 */
@SerializeRecord
public record DocumentExcludeFieldMappingRule( @JsonProperty List<String> sourcePath ) implements DocumentFieldMappingRule {

    public static final RuleDefinition<DocumentExcludeFieldMappingRule> DEFINITION =
            new RuleDefinition<>( "DOCUMENT_EXCLUDE_FIELD", "Exclude", DocumentExcludeFieldMappingRule.class,
                    Set.of(),
                    Set.of(),
                    Set.of() );


    public DocumentExcludeFieldMappingRule {
        sourcePath = sourcePath == null ? List.of() : List.copyOf( sourcePath );
    }


    @Override
    public List<String> targetPath() {
        return List.of();
    }


    @Override
    public boolean supportsTargetPath() {
        return false;
    }

}

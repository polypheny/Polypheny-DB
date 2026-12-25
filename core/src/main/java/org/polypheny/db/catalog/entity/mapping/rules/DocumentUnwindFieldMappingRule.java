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
 * Expands source list elements into documents and maps each element value to the target path.
 */
@SerializeRecord
public record DocumentUnwindFieldMappingRule( @JsonProperty List<String> sourcePath, @JsonProperty List<String> targetPath ) implements DocumentFieldMappingRule {

    public static final RuleDefinition<DocumentUnwindFieldMappingRule> DEFINITION =
            new RuleDefinition<>( "DOCUMENT_UNWIND_FIELD", "Unwind", DocumentUnwindFieldMappingRule.class,
                    Set.of(),
                    Set.of(),
                    Set.of(), true, true );


    public DocumentUnwindFieldMappingRule {
        sourcePath = sourcePath == null ? List.of() : List.copyOf( sourcePath );
        targetPath = targetPath == null ? List.of() : List.copyOf( targetPath );
    }

}

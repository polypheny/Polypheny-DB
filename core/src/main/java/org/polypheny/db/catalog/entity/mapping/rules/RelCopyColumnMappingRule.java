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

/**
 * Maps a physical column to logical column.
 */
@SerializeRecord
public record RelCopyColumnMappingRule( @JsonProperty long targetLogicalColumnId ) implements RelColumnMappingRule {

    public static final RuleDefinition<RelCopyColumnMappingRule> DEFINITION =
            new RuleDefinition<>( "REL_COPY_COLUMN", "Copy", RelCopyColumnMappingRule.class,
                    List.of(),
                    List.of(),
                    List.of() );

}

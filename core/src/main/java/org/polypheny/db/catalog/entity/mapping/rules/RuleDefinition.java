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

import java.util.List;
import org.polypheny.db.type.PolyType;

/**
 * Immutable mapping Rule wrapper.
 * Used for rule presentation in UI.
 * It also links that ID to the backend rule class.
 */
public record RuleDefinition<R extends MappingRule>( String id, String label, Class<R> ruleClass,
                                                     List<PolyType> supportedTargetTypes,
                                                     List<MappingValueType> supportedDefaultTypes,
                                                     List<MappingValueType> supportedConstantTypes,
                                                     boolean targetPathOptional, boolean allowsChildOverrides ) {

    public RuleDefinition( String id, String label, Class<R> ruleClass, List<PolyType> supportedTargetTypes,
            List<MappingValueType> supportedDefaultTypes, List<MappingValueType> supportedConstantTypes ) {
        this( id, label, ruleClass, supportedTargetTypes, supportedDefaultTypes, supportedConstantTypes, false, false );
    }


    public RuleDefinition {
        // copy by supplied lists
        supportedTargetTypes = List.copyOf( supportedTargetTypes );
        supportedDefaultTypes = List.copyOf( supportedDefaultTypes );
        supportedConstantTypes = List.copyOf( supportedConstantTypes );
    }
}

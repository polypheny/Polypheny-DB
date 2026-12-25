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

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;
import org.polypheny.db.type.PolyType;

/**
 * Mapping rule metadata.
 * Used for rule presentation in UI.
 * It also links that ID to the backend rule class.
 */
public record RuleDefinition<R extends MappingRule>( String id, String label, Class<R> ruleClass,
                                                     Set<PolyType> supportedTargetTypes,
                                                     Set<MappingValueType> supportedDefaultTypes,
                                                     Set<MappingValueType> supportedConstantTypes,
                                                     boolean targetPathOptional, boolean allowsChildOverrides ) {

    public RuleDefinition( String id, String label, Class<R> ruleClass, Set<PolyType> supportedTargetTypes,
            Set<MappingValueType> supportedDefaultTypes, Set<MappingValueType> supportedConstantTypes ) {
        this( id, label, ruleClass, supportedTargetTypes, supportedDefaultTypes, supportedConstantTypes, false, false );
    }


    @SafeVarargs
    public static <T> Set<T> orderedSet( T... types ) {
        Set<T> result = new LinkedHashSet<>();
        Collections.addAll( result, types );
        return result;
    }
}

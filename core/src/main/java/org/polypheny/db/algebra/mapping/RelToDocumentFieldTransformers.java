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

package org.polypheny.db.algebra.mapping;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.polypheny.db.algebra.mapping.RuleRepository.Registration;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.algebra.mapping.expression.RelToDocumentMappingExpressionBuilder;

public final class RelToDocumentFieldTransformers {

    public static final RelToDocumentFieldTransformers DEFAULT = new RelToDocumentFieldTransformers( RuleRepository.relToDocumentRegistrations() );

    private final Map<Class<? extends MappingRule>, Registration<?>> transformers;


    public RelToDocumentFieldTransformers( List<? extends Registration<?>> registrations ) {
        Map<Class<? extends MappingRule>, Registration<?>> registered = new HashMap<>();
        for ( var registration : registrations ) {
            var ruleClass = registration.definition().ruleClass();
            if ( registered.putIfAbsent( ruleClass, registration ) != null ) {
                throw MappingError.Duplicate.transformer( ruleClass.getName() );
            }
        }
        transformers = Map.copyOf( registered );
    }


    public RelToDocumentFieldTransformer.FieldExpression transform( MappingRule rule, RelToDocumentMappingExpressionBuilder builder ) {
        var registration = transformers.get( rule.getClass() );
        if ( registration == null ) {
            throw MappingError.Missing.transformer( rule.getClass().getName() );
        }
        return apply( registration, rule, builder );
    }


    private static <R extends MappingRule> RelToDocumentFieldTransformer.FieldExpression apply(
            Registration<R> registration, MappingRule rule, RelToDocumentMappingExpressionBuilder builder ) {
        return registration.relToDocumentTransformer().transform( registration.definition().ruleClass().cast( rule ), builder );
    }

}


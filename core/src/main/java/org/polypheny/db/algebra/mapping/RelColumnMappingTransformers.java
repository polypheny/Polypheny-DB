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
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.algebra.mapping.expression.RelMappingExpressionBuilder;


/**
 * Register a transformer for each supported field-rule type.
 */
public final class RelColumnMappingTransformers {

    // Get transformers from rule repository
    public static final RelColumnMappingTransformers DEFAULT = new RelColumnMappingTransformers( RuleRepository.relColumnRegistrations() );

    private final Map<Class<? extends MappingRule>, Registration<?>> transformers;


    public RelColumnMappingTransformers( List<? extends Registration<?>> registrations ) {
        Map<Class<? extends MappingRule>, Registration<?>> registered = new HashMap<>();
        for ( var registration : registrations ) {
            var ruleClass = registration.definition().ruleClass();
            if ( registered.putIfAbsent( ruleClass, registration ) != null ) {
                throw MappingError.Duplicate.transformer( ruleClass.getName() );
            }
        }
        transformers = Map.copyOf( registered );
    }


    /**
     * Checks whether a transformer is registered for the mapping rule
     */
    public void requireSupported( MappingRule rule ) {
        if ( !transformers.containsKey( rule.getClass() ) ) {
            throw MappingError.Missing.transformer( rule.getClass().getName() );
        }
    }


    /**
     * Create expression for planner node
     */
    public RexNode transform( MappingRule rule, AlgDataTypeField targetField, RelMappingExpressionBuilder expressionBuilder ) {
        requireSupported( rule );
        RexNode expression = apply( transformers.get( rule.getClass() ), rule, targetField, expressionBuilder );
        if ( expression == null || !targetField.getType().equals( expression.getType() ) ) {
            throw MappingError.Algebra.resultTypeMismatch( expressionBuilder.getMapping().id(), targetField.getName() );
        }
        return expression;
    }


    /**
     * Create planner node
     */
    private static <R extends MappingRule> RexNode apply( Registration<R> registration, MappingRule rule, AlgDataTypeField targetField, RelMappingExpressionBuilder expressionBuilder ) {
        return registration.relTransformer().transform( registration.definition().ruleClass().cast( rule ), targetField, expressionBuilder );
    }

}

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
import org.polypheny.db.catalog.entity.mapping.rules.DocumentFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.algebra.mapping.expression.DocumentMappingExpressionBuilder;


/**
 * Provides transformer lookup by document field rule type and invokes
 * the corresponding transformer to build a query-plan expression and its output paths.
 */
public final class DocumentFieldMappingTransformers {

    // provides the standard registry using transformers from RuleRepository
    public static final DocumentFieldMappingTransformers DEFAULT = new DocumentFieldMappingTransformers( RuleRepository.docFieldRegistrations() );

    private final Map<Class<? extends MappingRule>, Registration<?>> transformers;


    /**
     * Registers transformers by the rule class in their definitions and rejects duplicate registrations.
     */
    public DocumentFieldMappingTransformers( List<? extends Registration<?>> registrations ) {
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
     * Checks that a transformer exists for the rule’s class
     */
    public void requireSupported( MappingRule rule ) {
        if ( !transformers.containsKey( rule.getClass() ) ) {
            throw MappingError.Missing.transformer( rule.getClass().getName() );
        }
    }


    /**
     * Selects the transformer, calls it to build a projection, and verifies that its expression is non-null and has the expected type
     */
    public DocumentFieldMappingTransformationResult transform( MappingRule rule, DocumentMappingExpressionBuilder expressionBuilder ) {
        requireSupported( rule );
        var projection = apply( transformers.get( rule.getClass() ), rule, expressionBuilder );
        if ( projection == null || projection.expression() == null || !projection.expression().getType().equals( expressionBuilder.getFieldType() ) ) {
            var field = rule instanceof DocumentFieldMappingRule documentField
                    ? String.join( ".", documentField.supportsSourcePath() ? documentField.sourcePath() : documentField.targetPath() ) : rule.getClass().getName();
            throw MappingError.Algebra.resultTypeMismatch( expressionBuilder.getMapping().id(), field );
        }
        return projection;
    }


    private static <R extends MappingRule> DocumentFieldMappingTransformationResult apply( Registration<R> registration, MappingRule rule, DocumentMappingExpressionBuilder expressionBuilder ) {
        return registration.docTransformer().transform( registration.definition().ruleClass().cast( rule ), expressionBuilder );
    }

}


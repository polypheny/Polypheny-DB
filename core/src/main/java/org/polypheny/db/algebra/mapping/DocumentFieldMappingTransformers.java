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
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.rex.RexNode;


/**
 * Provides transformer lookup by document field rule type and invokes
 * the corresponding transformer to build a query-plan expression.
 */
public final class DocumentFieldMappingTransformers {

    // provides the standard registry using transformers from RuleRepository
    public static final DocumentFieldMappingTransformers DEFAULT = new DocumentFieldMappingTransformers( RuleRepository.docFieldTransformers() );

    private final Map<Class<? extends MappingRule>, DocumentFieldMappingTransformer<?>> transformers;


    /**
     * Registers transformers by their ruleType() and rejects duplicate registrations
     */
    public DocumentFieldMappingTransformers( List<? extends DocumentFieldMappingTransformer<?>> implementations ) {
        Map<Class<? extends MappingRule>, DocumentFieldMappingTransformer<?>> registered = new HashMap<>();
        for ( var transformer : implementations ) {
            if ( registered.putIfAbsent( transformer.ruleType(), transformer ) != null ) {
                throw MappingError.Duplicate.transformer( transformer.ruleType().getName() );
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
     * Selects the transformer, calls it to build an expression, and verifies that the result is non-null and has the expected type
     */
    public RexNode transform( MappingRule rule, DocumentMappingExpressionBuilder context ) {
        requireSupported( rule );
        var projection = apply( transformers.get( rule.getClass() ), rule, context );
        if ( projection == null || !projection.getType().equals( context.getFieldType() ) ) {
            var field = rule instanceof DocumentCopyFieldMappingRule copy ? String.join( ".", copy.sourcePath() )
                    : rule instanceof DocumentConvertFieldMappingRule conversion ? String.join( ".", conversion.sourcePath() )
                    : rule instanceof DocumentExcludeFieldMappingRule exclude ? String.join( ".", exclude.sourcePath() ) : rule.getClass().getName();
            throw MappingError.Algebra.resultTypeMismatch( context.getMapping().id(), field );
        }
        return projection;
    }


    private static <R extends MappingRule> RexNode apply( DocumentFieldMappingTransformer<R> transformer, MappingRule rule, DocumentMappingExpressionBuilder context ) {
        return transformer.transform( transformer.ruleType().cast( rule ), context );
    }

}


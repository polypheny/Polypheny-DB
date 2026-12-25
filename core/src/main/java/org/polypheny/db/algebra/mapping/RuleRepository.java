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

import java.util.List;
import java.util.Optional;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelConstantColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RuleDefinition;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;

/**
 * The repository exposes mapping rules definitions and corresponding transformer lists,
 * provides different lookups
 */
public final class RuleRepository {

    private static final List<Registration<?>> RULES = List.of(
            new Registration<>( RelCopyColumnMappingRule.DEFINITION, new RelCopyColumnTransformer(), null ),
            new Registration<>( RelConvertColumnMappingRule.DEFINITION, new RelConvertColumnTransformer(), null ),
            new Registration<>( RelConstantColumnMappingRule.DEFINITION, new RelConstantColumnTransformer(), null ),
            new Registration<>( DocumentCopyEntireMappingRule.DEFINITION, null, null ),
            new Registration<>( DocumentCopyFieldMappingRule.DEFINITION, null, new DocumentCopyFieldTransformer() ),
            new Registration<>( DocumentConvertFieldMappingRule.DEFINITION, null, new DocumentConvertFieldTransformer() ),
            new Registration<>( DocumentUnwindFieldMappingRule.DEFINITION, null, new DocumentUnwindFieldTransformer() ),
            new Registration<>( DocumentConstantMappingRule.DEFINITION, null, new DocumentConstantTransformer(), new RelToDocumentConstantTransformer() ),
            new Registration<>( DocumentExcludeFieldMappingRule.DEFINITION, null, new DocumentExcludeFieldTransformer() ),
            new Registration<>( RelToDocumentCopyColumnMappingRule.DEFINITION, null, null, new RelToDocumentCopyColumnTransformer() ),
            new Registration<>( RelToDocumentConvertColumnMappingRule.DEFINITION, null, null, new RelToDocumentConvertColumnTransformer() ) );

    private static final List<RuleDefinition<?>> DEFINITIONS = RULES.stream().<RuleDefinition<?>>map( Registration::definition ).toList();


    private RuleRepository() {
    }


    public static List<RuleDefinition<?>> definitions() {
        return DEFINITIONS;
    }


    public static Optional<RuleDefinition<?>> definitionFor( Class<? extends MappingRule> ruleClass ) {
        return DEFINITIONS.stream().filter( definition -> definition.ruleClass().equals( ruleClass ) ).findFirst();
    }


    public static Optional<RuleDefinition<?>> definitionForId( String id ) {
        return DEFINITIONS.stream().filter( definition -> definition.id().equals( id ) ).findFirst();
    }


    public static List<Registration<?>> relColumnRegistrations() {
        return RULES.stream().filter( rule -> rule.relTransformer() != null ).toList();
    }


    public static List<Registration<?>> docFieldRegistrations() {
        return RULES.stream().filter( rule -> rule.docTransformer() != null ).toList();
    }


    public static List<Registration<?>> relToDocumentRegistrations() {
        return RULES.stream().filter( rule -> rule.relToDocumentTransformer() != null ).toList();
    }


    public record Registration<R extends MappingRule>( RuleDefinition<R> definition, @Nullable RelColumnMappingTransformer<R> relTransformer,
                                                        @Nullable DocumentFieldMappingTransformer<R> docTransformer,
                                                        @Nullable RelToDocumentFieldTransformer<R> relToDocumentTransformer ) {

        public Registration( RuleDefinition<R> definition, RelColumnMappingTransformer<R> relTransformer, DocumentFieldMappingTransformer<R> docTransformer ) {
            this( definition, relTransformer, docTransformer, null );
        }
    }

}

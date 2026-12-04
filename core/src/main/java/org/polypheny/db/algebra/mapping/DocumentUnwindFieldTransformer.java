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

import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.rex.RexNode;


/**
 * Projects the element value produced by a document expansion.
 */
public final class DocumentUnwindFieldTransformer implements DocumentFieldMappingTransformer<DocumentUnwindFieldMappingRule> {

    @Override
    public Class<DocumentUnwindFieldMappingRule> ruleType() {
        return DocumentUnwindFieldMappingRule.class;
    }


    /**
     * builds an expression describing the operation
     */
    @Override
    public RexNode transform( DocumentUnwindFieldMappingRule rule, DocumentMappingExpressionBuilder context ) {
        return context.readSourceField( rule.sourcePath() );
    }

}


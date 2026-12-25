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

import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.algebra.mapping.expression.DocumentMappingExpressionBuilder;


/** Compiles a document field action into a value-and-presence expression and its output paths. */
@FunctionalInterface
public interface DocumentFieldMappingTransformer<R extends MappingRule> {

    // builds an expression and output paths describing the operation during query planning. The query engine evaluates that expression on the actual data during execution.
    // document field transformers use DocumentMappingExpressionBuilder to build their expressions
    DocumentFieldMappingTransformationResult transform( R rule, DocumentMappingExpressionBuilder expressionBuilder );

}


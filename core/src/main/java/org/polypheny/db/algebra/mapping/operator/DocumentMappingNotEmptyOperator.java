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

package org.polypheny.db.algebra.mapping.operator;

import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.nodes.LangFunctionOperator;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.Litmus;


/**
 * Implements "Include empty documents" when unchecked.
 * The query plan adds a filter after mapping and Unwind.
 */
public final class DocumentMappingNotEmptyOperator extends LangFunctionOperator {

    public static final DocumentMappingNotEmptyOperator INSTANCE = new DocumentMappingNotEmptyOperator();

    // The operator represents that check in the query plan; the actual check runs in DocumentMappingRuntimeFunctions.isNotEmpty()
    // Operator supplies the Boolean condition for filter

    public DocumentMappingNotEmptyOperator() {
        super( "$documentMappingNotEmpty", Kind.DOCUMENT_MAPPING_NOT_EMPTY, PolyType.BOOLEAN );
    }


    @Override
    public boolean validRexOperands( int count, Litmus litmus ) {
        return litmus.check( count == 1, "$documentMappingNotEmpty requires a mapped document" );
    }

}

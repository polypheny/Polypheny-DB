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
import org.polypheny.db.type.OperandCountRange;
import org.polypheny.db.type.PolyOperandCountRanges;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.Litmus;


/**
 * Reads an original document path while preserving the difference between missing and null.
 * Supplies a default for missing fields, skipping unsupported array traversal.
 */
public final class DocumentMappingCopyOperator extends LangFunctionOperator {

    public static final DocumentMappingCopyOperator INSTANCE = new DocumentMappingCopyOperator();

    private static final OperandCountRange OPERAND_COUNT = PolyOperandCountRanges.between( 3, 4 );

    public DocumentMappingCopyOperator() {
        super( "$documentMappingCopy", Kind.OTHER_FUNCTION, PolyType.ARRAY, PolyType.ANY );
    }

    @Override
    public boolean validRexOperands( int count, Litmus litmus ) {
        return litmus.check( OPERAND_COUNT.isValidCount( count ), "$documentMappingCopy requires a source document, source path and default value" );
    }
}

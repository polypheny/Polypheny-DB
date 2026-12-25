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
import org.polypheny.db.util.Litmus;


/**
 * Constructs a mapped document from pass-through paths and projected field values.
 */
public final class DocumentMappingProjectOperator extends LangFunctionOperator {

    public static final DocumentMappingProjectOperator INSTANCE = new DocumentMappingProjectOperator();

    private static final OperandCountRange OPERAND_COUNT = PolyOperandCountRanges.from( 5 );


    public DocumentMappingProjectOperator() {
        super( "$documentMappingProject", Kind.OTHER_FUNCTION, binding -> binding.getOperandType( 0 ), operands -> operands.get( 0 ) );
    }


    @Override
    public boolean validRexOperands( int count, Litmus litmus ) {
        return litmus.check( OPERAND_COUNT.isValidCount( count ), "$documentMappingProject requires a source document, mode, configured paths, target paths, mapping name and optional field values" );
    }

}

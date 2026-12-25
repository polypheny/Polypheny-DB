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

public final class RelToDocumentConvertOperator extends LangFunctionOperator {

    public static final RelToDocumentConvertOperator INSTANCE = new RelToDocumentConvertOperator();


    private RelToDocumentConvertOperator() {
        super( "$relToDocumentConvert", Kind.OTHER_FUNCTION, PolyType.ANY );
    }


    @Override
    public boolean validRexOperands( int count, Litmus litmus ) {
        return litmus.check( count == 10, "Column conversion requires a value, source/target types, precision, scale, mapping, column, target path, default and error setting" );
    }

}


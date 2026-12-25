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

package org.polypheny.db.catalog.mapping.validation;

import java.util.LinkedHashSet;
import java.util.Set;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.DocumentConversions;
import org.polypheny.db.type.ScalarConversions;

public final class RelToDocumentConversions {

    private RelToDocumentConversions() {
    }


    public static boolean supports( AlgDataType source, AlgDataType target ) {
        return target.getPolyType() == PolyType.DOCUMENT
                ? DocumentConversions.supports( source )
                : ScalarConversions.supports( source, target );
    }


    public static Set<PolyType> targetTypes( AlgDataType source ) {
        Set<PolyType> targets = new LinkedHashSet<>( ScalarConversions.targetTypes( source ) );
        targets.retainAll( RelToDocumentConvertColumnMappingRule.SUPPORTED_TARGET_TYPES );
        if ( DocumentConversions.supports( source ) ) {
            targets.add( PolyType.DOCUMENT );
        }
        return targets;
    }


}

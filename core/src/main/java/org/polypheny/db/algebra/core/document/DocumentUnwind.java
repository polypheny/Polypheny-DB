/*
 * Copyright 2019-2024 The Polypheny Project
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

package org.polypheny.db.algebra.core.document;

import lombok.EqualsAndHashCode;
import lombok.Value;
import lombok.experimental.NonFinal;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.SingleAlg;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;

@EqualsAndHashCode(callSuper = true)
@Value
@NonFinal
public class DocumentUnwind extends SingleAlg implements DocumentAlg {

    public String path;
    public boolean preserveNullAndEmptyArrays;
    public @Nullable String includeArrayIndex;


    protected DocumentUnwind( AlgCluster cluster, AlgTraitSet traits, AlgNode input, String path, boolean preserveNullAndEmptyArrays, @Nullable String includeArrayIndex ) {
        super( cluster, traits, input );

        this.path = path;
        this.preserveNullAndEmptyArrays = preserveNullAndEmptyArrays;
        this.includeArrayIndex = includeArrayIndex;
    }


    @Override
    public DocType getDocType() {
        return DocType.UNWIND;
    }


    @Override
    public AlgWriter explainTerms( AlgWriter writer ) {
        return super.explainTerms( writer ).item( "path", path )
                .itemIf( "preserveNullAndEmptyArrays", true, preserveNullAndEmptyArrays )
                .itemIf( "includeArrayIndex", includeArrayIndex, includeArrayIndex != null );
    }


    @Override
    public boolean isDataModifying() {
        return false;
    }

}

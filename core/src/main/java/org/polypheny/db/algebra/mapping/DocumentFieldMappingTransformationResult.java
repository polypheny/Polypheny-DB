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
import org.polypheny.db.rex.RexNode;


/**
 * Contains the transformer's complete result
 *
 * @param pathsToRemove Removed from the output copy in entire-document mode before mapped fields are written.
 */
public record DocumentFieldMappingTransformationResult( RexNode expression, List<String> targetPath, List<List<String>> pathsToRemove ) {

    public DocumentFieldMappingTransformationResult {
        targetPath = List.copyOf( targetPath );
        pathsToRemove = pathsToRemove.stream().map( List::copyOf ).toList();
    }

}

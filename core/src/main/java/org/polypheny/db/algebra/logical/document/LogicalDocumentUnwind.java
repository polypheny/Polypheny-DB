/*
 * Copyright 2019-2025 The Polypheny Project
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

package org.polypheny.db.algebra.logical.document;

import java.util.List;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.document.DocumentUnwind;
import org.polypheny.db.algebra.polyalg.arguments.BooleanArg;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.polyalg.arguments.StringArg;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.plan.Convention;

/**
 * Represents an unwind operation in the logical query plan
 */
public class LogicalDocumentUnwind extends DocumentUnwind {

    public LogicalDocumentUnwind( AlgCluster cluster, AlgTraitSet traits, String path, AlgNode node ) {
        super( cluster, traits, node, path );
    }

    // mapping constructor
    public LogicalDocumentUnwind( AlgCluster cluster, AlgTraitSet traits, List<String> pathSegments, AlgNode node, boolean preserveNullAndEmptyArrays ) {
        super( cluster, traits, node, pathSegments, preserveNullAndEmptyArrays );
    }


    public static LogicalDocumentUnwind create( String path, AlgNode node ) {
        return new LogicalDocumentUnwind( node.getCluster(), node.getTraitSet(), path, node );
    }


    /**
     * factory creates a mapping unwind node
     */
    public static LogicalDocumentUnwind createMapping( List<String> pathSegments, AlgNode node, boolean preserveNullAndEmptyArrays ) {
        // Convention.NONE identifies this as a logical operation.
        // Even if the input already has an execution convention, the new unwind must still go through conversion
        // to its executable implementation.
        return new LogicalDocumentUnwind( node.getCluster(), node.getTraitSet().replace( Convention.NONE ), pathSegments, node, preserveNullAndEmptyArrays );
    }


    public static LogicalDocumentUnwind create( PolyAlgArgs args, List<AlgNode> children, AlgCluster cluster ) {
        if ( mode( args ) == Mode.QUERY ) {
            return create( args.getArg( "path", StringArg.class ).getArg(), children.get( 0 ) );
        }
        return createMapping( pathSegments( args ), children.get( 0 ), args.getArg( "preserveNullAndEmptyArrays", BooleanArg.class ).toBool() );
    }


    @Override
    public LogicalDocumentUnwind copy( AlgTraitSet traitSet, List<AlgNode> inputs ) {
        return mode == Mode.QUERY
                ? new LogicalDocumentUnwind( inputs.get( 0 ).getCluster(), traitSet, path, inputs.get( 0 ) )
                : new LogicalDocumentUnwind( inputs.get( 0 ).getCluster(), traitSet, pathSegments, inputs.get( 0 ), preserveNullAndEmptyArrays );
    }

}

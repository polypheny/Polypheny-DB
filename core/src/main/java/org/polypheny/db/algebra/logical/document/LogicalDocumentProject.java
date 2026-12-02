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

package org.polypheny.db.algebra.logical.document;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.jetbrains.annotations.NotNull;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgShuttle;
import org.polypheny.db.algebra.core.document.DocumentProject;
import org.polypheny.db.algebra.polyalg.arguments.ListArg;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.polyalg.arguments.RexArg;
import org.polypheny.db.algebra.polyalg.arguments.StringArg;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.util.Pair;


public class LogicalDocumentProject extends DocumentProject {

    /**
     * Subclass of {@link DocumentProject} not targeted at any particular engine or calling convention.
     */
    public LogicalDocumentProject( AlgCluster cluster, AlgTraitSet traits, AlgNode input, Map<String, ? extends RexNode> includes, List<String> excludes, @NotNull Map<String, ? extends RexNode> adds ) {
        this( cluster, traits, input, includes, excludes, adds, null );
    }


    public LogicalDocumentProject( AlgCluster cluster, AlgTraitSet traits, AlgNode input, Map<String, ? extends RexNode> includes, List<String> excludes, @NotNull Map<String, ? extends RexNode> adds, RexNode findSlices ) {
        super( cluster, traits, input, includes, excludes, adds, findSlices );
    }


    public static LogicalDocumentProject create( AlgNode node, Map<String, RexNode> includes, List<String> excludes, Map<String, RexNode> adds ) {
        return create( node, includes, excludes, adds, null );
    }


    public static LogicalDocumentProject create( AlgNode node, Map<String, RexNode> includes, List<String> excludes, Map<String, RexNode> adds, RexNode findSlices ) {
        return new LogicalDocumentProject( node.getCluster(), node.getTraitSet(), node, includes, excludes, adds, findSlices );
    }


    public static LogicalDocumentProject create( AlgNode node, List<RexNode> includes, List<String> includesName, List<String> excludes ) {
        return create( node, Pair.zip( includesName, includes ).stream().collect( Collectors.toMap( e -> e.left, e -> e.right ) ), excludes, Map.of() );
    }


    public static LogicalDocumentProject create( AlgNode node, List<RexNode> includes, List<String> includesName ) {
        return create( node, includes, includesName, List.of() );
    }


    public static LogicalDocumentProject create( PolyAlgArgs args, List<AlgNode> children, AlgCluster cluster ) {
        ListArg<RexArg> includes = args.getListArg( "includes", RexArg.class );
        ListArg<StringArg> excludes = args.getListArg( "excludes", StringArg.class );
        Map<String, RexNode> additions = args.getListArg( "adds", RexArg.class ).toStringKeyedMap( RexArg::getAlias, RexArg::getNode );
        return create( children.get( 0 ),
                includes.toStringKeyedMap( RexArg::getAlias, RexArg::getNode ),
                excludes.map( StringArg::getArg ),
                additions,
                args.getArg( "findSlices", RexArg.class ).getNode() );
    }


    @Override
    public LogicalDocumentProject copy( AlgTraitSet traitSet, List<AlgNode> inputs ) {
        return new LogicalDocumentProject( inputs.get( 0 ).getCluster(), traitSet, inputs.get( 0 ), includes, excludes, adds, findSlices );
    }


    @Override
    public AlgNode accept( AlgShuttle shuttle ) {
        return shuttle.visit( this );
    }


    @Override
    public PolyAlgArgs bindArguments() {
        PolyAlgArgs args = new PolyAlgArgs( getPolyAlgDeclaration() );

        if ( findSlices != null ) {
            args.put( "findSlices", new RexArg( findSlices ) );
        }
        return args.put( "includes", new ListArg<>( includes, RexArg::new ) )
                .put( "excludes", new ListArg<>( excludes, StringArg::quoted ) )
                .put( "adds", new ListArg<>( adds, RexArg::new ) );
    }

}

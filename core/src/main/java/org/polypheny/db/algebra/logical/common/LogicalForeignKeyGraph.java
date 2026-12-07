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

package org.polypheny.db.algebra.logical.common;

import java.util.List;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.polyalg.arguments.BooleanArg;
import org.polypheny.db.algebra.polyalg.arguments.ListArg;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.polyalg.arguments.StringArg;
import org.polypheny.db.algebra.type.GraphType;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.schema.trait.ModelTrait;


/** Constructs a read-only graph from the reconstructed tables and declared foreign keys of a relational namespace. */
public class LogicalForeignKeyGraph extends LogicalTransformer {

    public final String namespace;
    public final boolean nodesOnly;


    public LogicalForeignKeyGraph( AlgCluster cluster, AlgTraitSet traits, List<AlgNode> inputs, List<String> names, String namespace, boolean nodesOnly ) {
        super( cluster, traits, inputs, names, ModelTrait.RELATIONAL, ModelTrait.GRAPH, GraphType.of(), true );
        this.namespace = namespace;
        this.nodesOnly = nodesOnly;
    }


    public static LogicalForeignKeyGraph create( PolyAlgArgs args, List<AlgNode> children, AlgCluster cluster ) {
        return new LogicalForeignKeyGraph( cluster, cluster.traitSet(), children, args.getListArg( "names", StringArg.class ).map( StringArg::getArg ),
                args.getArg( "namespace", StringArg.class ).getArg(), args.getArg( "nodesOnly", BooleanArg.class ).toBool() );
    }


    @Override
    public AlgNode copy( AlgTraitSet traits, List<AlgNode> inputs ) {
        return new LogicalForeignKeyGraph( getCluster(), traits, inputs, names, namespace, nodesOnly );
    }


    @Override
    public AlgWriter explainTerms( AlgWriter writer ) {
        return super.explainTerms( writer ).item( "namespace", namespace ).item( "names", names ).itemIf( "nodesOnly", true, nodesOnly );
    }


    @Override
    public PolyAlgArgs bindArguments() {
        return arguments( new PolyAlgArgs( getPolyAlgDeclaration() ), namespace, names, nodesOnly );
    }


    public static PolyAlgArgs arguments( PolyAlgArgs args, String namespace, List<String> names, boolean nodesOnly ) {
        args.put( "namespace", StringArg.quoted( namespace ) );
        args.put( "names", new ListArg<>( names, StringArg::quoted ) );
        args.put( "nodesOnly", new BooleanArg( nodesOnly ) );
        return args;
    }

}

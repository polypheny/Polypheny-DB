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

package org.polypheny.db.algebra.enumerable;

import java.util.ArrayList;
import java.util.List;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.logical.common.LogicalForeignKeyGraph;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.functions.ForeignKeyGraph;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;


public class EnumerableForeignKeyGraph extends EnumerableTransformer {

    private final String namespace;
    private final boolean nodesOnly;


    public EnumerableForeignKeyGraph( LogicalForeignKeyGraph logical, List<AlgNode> inputs ) {
        super( logical.getCluster(), inputs, logical.names, logical.getTraitSet().replace( EnumerableConvention.INSTANCE ),
                logical.inModelTrait, logical.outModelTrait, logical.getTupleType(), true );
        this.namespace = logical.namespace;
        this.nodesOnly = logical.nodesOnly;
    }


    public static EnumerableForeignKeyGraph create( PolyAlgArgs args, List<AlgNode> children, AlgCluster cluster ) {
        return new EnumerableForeignKeyGraph( LogicalForeignKeyGraph.create( args, children, cluster ), children );
    }


    @Override
    public AlgNode copy( AlgTraitSet traits, List<AlgNode> inputs ) {
        return new EnumerableForeignKeyGraph( new LogicalForeignKeyGraph( getCluster(), traits, inputs, names, namespace, nodesOnly ), inputs );
    }


    @Override
    public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
        BlockBuilder builder = new BlockBuilder();
        List<Expression> tables = new ArrayList<>();
        List<Expression> columns = new ArrayList<>();
        for ( int i = 0; i < getInputs().size(); i++ ) {
            AlgNode input = getInput( i );
            Result rows = implementor.visitChild( this, i, (EnumerableAlg) input, Prefer.ARRAY );
            tables.add( builder.append( "table" + i, rows.block() ) );
            columns.add( strings( input.getTupleType().getFieldNames() ) );
        }
        Expression view = Expressions.call( ForeignKeyGraph.class, "bind", DataContext.ROOT, Expressions.constant( namespace ),
                strings( names ), EnumUtils.expressionList( columns ), Expressions.constant( nodesOnly ), implementor.foreignKeyGraphIdentities() );
        builder.add( Expressions.return_( null, Expressions.call( view, "build", EnumUtils.expressionList( tables ) ) ) );
        return implementor.result( PhysTypeImpl.of( implementor.getTypeFactory(), getTupleType(), JavaTupleFormat.ARRAY ), builder.toBlock() );
    }


    private static Expression strings( List<String> values ) {
        return EnumUtils.expressionList( values.stream().map( value -> (Expression) Expressions.constant( value ) ).toList() );
    }


    @Override
    public AlgWriter explainTerms( AlgWriter writer ) {
        return super.explainTerms( writer ).item( "namespace", namespace ).item( "names", names ).itemIf( "nodesOnly", true, nodesOnly );
    }


    @Override
    public PolyAlgArgs bindArguments() {
        return LogicalForeignKeyGraph.arguments( new PolyAlgArgs( getPolyAlgDeclaration() ), namespace, names, nodesOnly );
    }

}

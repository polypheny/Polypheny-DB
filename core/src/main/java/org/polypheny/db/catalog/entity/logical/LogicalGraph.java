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

package org.polypheny.db.catalog.entity.logical;

import io.activej.serializer.annotations.Deserialize;
import io.activej.serializer.annotations.Serialize;
import java.io.Serial;
import java.util.List;
import lombok.EqualsAndHashCode;
import lombok.Value;
import lombok.experimental.NonFinal;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.GraphType;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.type.entity.PolyString;

@EqualsAndHashCode(callSuper = true)
@Value
@NonFinal
public class LogicalGraph extends LogicalEntity {

    @Serial
    private static final long serialVersionUID = 7343856827901459672L;

    @Serialize
    public boolean caseSensitive;


    public LogicalGraph(
            @Deserialize("id") long id,
            @Deserialize("name") String name,
            @Deserialize("modifiable") boolean modifiable,
            @Deserialize("caseSensitive") boolean caseSensitive ) {
        super( id, name, id, EntityType.ENTITY, DataModel.GRAPH, modifiable );
        this.caseSensitive = caseSensitive;
    }


    public LogicalGraph( LogicalGraph graph ) {
        this( graph.id, graph.name, graph.modifiable, graph.caseSensitive );
    }


    @Override
    public Expression asExpression() {
        return Expressions.call( Catalog.CATALOG_EXPRESSION, "getCollection", Expressions.constant( id ) );
    }


    @Override
    public ObjectType getLockableObjectType() {
        return ObjectType.ENTITY;
    }


    /** A SQL table name in a graph denotes a node label or an ordered pair of endpoint labels. */
    public static SubstitutionGraph relationalView( long graphId, boolean caseSensitive, String name ) {
        int arrow = name.indexOf( "->" );
        if ( arrow > 0 && arrow + 2 < name.length() && arrow == name.lastIndexOf( "->" ) ) {
            return edgeTable( graphId, caseSensitive, name.substring( 0, arrow ), name.substring( arrow + 2 ) );
        }
        return nodeTable( graphId, caseSensitive, name );
    }


    public static EdgeTable edgeTable( long graphId, boolean caseSensitive, String sourceLabel, String targetLabel ) {
        return new EdgeTable( graphId, caseSensitive, sourceLabel + "->" + targetLabel, sourceLabel, targetLabel );
    }


    public static SubstitutionGraph nodeTable( long graphId, boolean caseSensitive, String label ) {
        return new SubstitutionGraph( graphId, label, false, caseSensitive, List.of( PolyString.of( label ) ) );
    }


    public static class SubstitutionGraph extends LogicalGraph {

        @Serial
        private static final long serialVersionUID = 7343856827901459672L;
        public final List<PolyString> names;


        public SubstitutionGraph( long id, String name, boolean modifiable, boolean caseSensitive, List<PolyString> names ) {
            super( id, name, modifiable, caseSensitive );
            this.names = names;
        }

    }


    /** Read-only relational bag with one row per directed edge between the named endpoint labels. */
    @EqualsAndHashCode(callSuper = true)
    public static final class EdgeTable extends SubstitutionGraph {

        @Serial
        private static final long serialVersionUID = 1L;

        public final String sourceLabel;
        public final String targetLabel;


        private EdgeTable( long graphId, boolean caseSensitive, String name, String sourceLabel, String targetLabel ) {
            super( graphId, name, false, caseSensitive, List.of( PolyString.of( name ) ) );
            this.sourceLabel = sourceLabel;
            this.targetLabel = targetLabel;
        }


        @Override
        public AlgDataType getTupleType() {
            return GraphType.ofRelationalEdges();
        }
    }

}

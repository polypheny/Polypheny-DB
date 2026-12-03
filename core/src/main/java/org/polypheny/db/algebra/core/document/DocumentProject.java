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

package org.polypheny.db.algebra.core.document;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.stream.Collectors;
import org.jetbrains.annotations.NotNull;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.SingleAlg;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexNameRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexShuttle;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;


public abstract class DocumentProject extends SingleAlg implements DocumentAlg {


    public Map<String, ? extends RexNode> includes;
    public List<String> excludes;
    public Map<String, ? extends RexNode> adds;
    public final RexNode findSlices;


    /**
     * Creates a {@link DocumentProject}.
     * {@link ModelTrait#DOCUMENT} native node of a project.
     */
    protected DocumentProject( AlgCluster cluster, AlgTraitSet traits, AlgNode input, @NotNull Map<String, ? extends RexNode> includes, @NotNull List<String> excludes, @NotNull Map<String, ? extends RexNode> adds ) {
        this( cluster, traits, input, includes, excludes, adds, null );
    }


    protected DocumentProject( AlgCluster cluster, AlgTraitSet traits, AlgNode input, @NotNull Map<String, ? extends RexNode> includes, @NotNull List<String> excludes, @NotNull Map<String, ? extends RexNode> adds, RexNode findSlices ) {
        super( cluster, traits, input );
        this.includes = includes;
        this.adds = adds;
        this.excludes = excludes;
        this.findSlices = findSlices;
        Map<String, RexNode> map = new HashMap<>();
        map.putAll( adds );
        map.putAll( includes );
        this.rowType = DocumentType.ofIncludes( map ).ofExcludes( excludes );
    }


    @Override
    public DocType getDocType() {
        return DocType.PROJECT;
    }


    @Override
    public AlgWriter explainTerms( AlgWriter writer ) {
        return super.explainTerms( writer ).itemIf( "findSlices", findSlices, findSlices != null );
    }


    @Override
    public AlgNode accept( RexShuttle shuttle ) {
        List<RexNode> exp = this.includes.values().stream().map( p -> (RexNode) p ).collect( Collectors.toList() );
        List<RexNode> exps = shuttle.apply( exp );
        if ( exp == exps ) {
            return this;
        }
        return copy( traitSet, List.of( input ) );
    }


    public RexNode asSingleProject() {
        RexNode projection = buildProjection();
        if ( findSlices == null ) {
            return projection;
        }
        return getCluster().getRexBuilder().makeCall( DocumentType.ofId(),
                OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_PROJECT_SLICES ), projection, findSlices );
    }


    private RexNode buildProjection() {
        RexBuilder builder = getCluster().getRexBuilder();
        // The Enumerable projection emits one BSON document, including when it has one named field.
        AlgDataType documentType = DocumentType.ofId();
        RexNode doc = RexIndexRef.of( 0, documentType );
        List<RexNode> nodes = new ArrayList<>();
        nodes.add( doc );
        // A null key replaces the root rather than projecting named fields.
        boolean inclusionExcludesId = excludes.equals( List.of( DocumentType.DOCUMENT_ID ) ) && !includes.containsKey( DocumentType.DOCUMENT_ID );
        if ( !includes.isEmpty() && includes.keySet().stream().noneMatch( Objects::isNull ) && adds.isEmpty() && (excludes.isEmpty() || inclusionExcludesId) ) {
            List<String> retained = new ArrayList<>();
            List<String> computed = new ArrayList<>();
            List<RexNode> expressions = new ArrayList<>();
            includes.forEach( ( name, expression ) -> {
                if ( expression instanceof RexNameRef ref && ref.getIndex().isEmpty() && ref.getName().equals( name ) ) {
                    retained.add( name );
                } else {
                    computed.add( name );
                    expressions.add( expression );
                }
            } );
            nodes.add( projectionPaths( builder, retained ) );
            if ( computed.isEmpty() ) {
                return builder.makeCall( documentType, OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_PROJECT_INCLUDES ), nodes );
            }
            nodes.add( projectionPaths( builder, computed ) );
            nodes.addAll( expressions );
            return builder.makeCall( documentType, OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_PROJECT_FIELDS ), nodes );
        }

        nodes.add( projectionPaths( builder, includes.keySet().stream().filter( Objects::nonNull ).toList() ) );
        nodes.addAll( includes.entrySet().stream().filter( o -> Objects.nonNull( o.getKey() ) ).map( Entry::getValue ).toList() );

        if ( !adds.isEmpty() ) {
            nodes.clear();
            nodes.add( doc );
            nodes.add(
                    builder.makeLiteral(
                            PolyList.copyOf( adds.keySet().stream().filter( Objects::nonNull ).map( v -> PolyList.copyOf( Arrays.stream( v.split( "\\." ) ).map( PolyString::of ).toList() ) )
                                    .toList() ),
                            builder.getTypeFactory().createArrayType( builder.getTypeFactory().createPolyType( PolyType.CHAR, 255 ), -1 ), PolyType.ARRAY ) );
            nodes.addAll( adds.entrySet().stream().filter( o -> Objects.nonNull( o.getKey() ) ).map( Entry::getValue ).toList() );

            doc = builder.makeCall( documentType, OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_MERGE_ADD ), nodes );
            return doc;
        }

        if ( !includes.isEmpty() ) {
            doc = builder.makeCall( documentType, OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_MERGE ), nodes );

            List<Entry<String, ? extends RexNode>> root = includes.entrySet().stream().filter( obj -> Objects.isNull( obj.getKey() ) ).collect( Collectors.toList() );
            if ( !root.isEmpty() ) {
                return builder.makeCall( documentType, OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_REPLACE_ROOT ), root.get( 0 ).getValue() );
            }
        }

        if ( !excludes.isEmpty() ) {
            doc = builder.makeCall(
                    documentType,
                    OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_PROJECT_EXCLUDES ),
                    doc,
                    projectionPaths( builder, excludes ) );
        }

        return doc;
    }


    private RexNode projectionPaths( RexBuilder builder, List<String> fields ) {
        return builder.makeLiteral(
                PolyList.copyOf( fields.stream()
                        .map( field -> PolyList.copyOf( Arrays.stream( field.split( "\\." ) ).map( PolyString::of ).toList() ) )
                        .toList() ),
                builder.getTypeFactory().createArrayType( builder.getTypeFactory().createPolyType( PolyType.CHAR, 255 ), -1 ), PolyType.ARRAY );
    }


    @Override
    public boolean isDataModifying() {
        return false;
    }

}

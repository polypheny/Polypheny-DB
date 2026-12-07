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

package org.polypheny.db.algebra.rules;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.AlgFactories;
import org.polypheny.db.algebra.logical.common.LogicalMappingTransform;
import org.polypheny.db.algebra.logical.document.LogicalDocumentMappingTransform;
import org.polypheny.db.algebra.logical.document.LogicalDocumentProject;
import org.polypheny.db.algebra.logical.document.LogicalDocumentFilter;
import org.polypheny.db.algebra.mapping.DocumentMappingNotEmptyOperator;
import org.polypheny.db.algebra.logical.document.LogicalDocumentUnwind;
import org.polypheny.db.algebra.logical.relational.LogicalRelMappingTransform;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.mapping.DocumentMappingExpressionBuilder;
import org.polypheny.db.algebra.mapping.DocumentFieldMappingTransformers;
import org.polypheny.db.algebra.mapping.DocumentFieldMappingTransformationResult;
import org.polypheny.db.algebra.mapping.RelMappingExpressionBuilder;
import org.polypheny.db.algebra.mapping.RelColumnMappingTransformers;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.plan.AlgOptRule;
import org.polypheny.db.plan.AlgOptRuleCall;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexNode;


/**
 * Applies relational column and document field mappings to an allocation's physical scan.
 * Applied after routing has selected an allocation.
 */
public final class MappingTransformRule extends AlgOptRule {

    public static final MappingTransformRule REL_INSTANCE = new MappingTransformRule( LogicalRelMappingTransform.class );
    public static final MappingTransformRule DOC_INSTANCE = new MappingTransformRule( LogicalDocumentMappingTransform.class );

    private final RelColumnMappingTransformers relTransformers;
    private final DocumentFieldMappingTransformers docTransformers;


    public MappingTransformRule( Class<? extends LogicalMappingTransform> transformClass ) {
        this( transformClass, RelColumnMappingTransformers.DEFAULT, DocumentFieldMappingTransformers.DEFAULT );
    }


    public MappingTransformRule( Class<? extends LogicalMappingTransform> transformClass, RelColumnMappingTransformers transformers ) {
        this( transformClass, transformers, DocumentFieldMappingTransformers.DEFAULT );
    }


    public MappingTransformRule( Class<? extends LogicalMappingTransform> transformClass, DocumentFieldMappingTransformers transformers ) {
        this( transformClass, RelColumnMappingTransformers.DEFAULT, transformers );
    }


    public MappingTransformRule( Class<? extends LogicalMappingTransform> transformClass, RelColumnMappingTransformers relTransformers, DocumentFieldMappingTransformers docTransformers ) {
        super( operand( transformClass, any() ), AlgFactories.LOGICAL_BUILDER, MappingTransformRule.class.getSimpleName() + "_" + transformClass.getSimpleName() );
        this.relTransformers = relTransformers;
        this.docTransformers = docTransformers;
    }


    @Override
    public void onMatch( AlgOptRuleCall call ) {
        call.transformTo( apply( call.alg( 0 ) ) );
    }


    public AlgNode apply( LogicalMappingTransform transform ) {
        if ( transform instanceof LogicalDocumentMappingTransform document ) {
            return applyDocument( document );
        }
        if ( transform instanceof LogicalRelMappingTransform relational ) {
            return applyRelational( relational );
        }
        throw MappingError.Unsupported.transform( transform.getClass().getName() );
    }


    private AlgNode applyDocument( LogicalDocumentMappingTransform transform ) {
        // Build the field expressions
        var projections = projectFields( transform );
        // Start with the source plan
        AlgNode input = transform.getInput();
        Set<List<String>> expanded = new HashSet<>();
        for ( var rule : transform.getMapping().rules() ) {
            // Insert an unwind node for each distinct unwind source path
            if ( rule instanceof DocumentUnwindFieldMappingRule unwind && expanded.add( unwind.sourcePath() ) ) {
                input = LogicalDocumentUnwind.createMapping( unwind.sourcePath(), input,
                        transform.getMapping().hasRule( DocumentCopyEntireMappingRule.class ) );
            }
        }
        // Put the projection above the updated input
        if ( !isIdentity( projections ) ) {
            input = new LogicalDocumentProject(
                    transform.getCluster(), transform.getTraitSet(), input,
                    Collections.singletonMap( null, projections.get( 0 ) ),
                    List.of(),
                    Map.of() );
        }
        if ( !transform.getMapping().includeEmptyDocuments() ) {
            // Check the completed mapping result, including fields supplied by constants and defaults.
            var rexBuilder = transform.getCluster().getRexBuilder();
            var document = rexBuilder.makeInputRef( input.getTupleType().getFields().get( 0 ).getType(), 0 );
            input = LogicalDocumentFilter.create( input, rexBuilder.makeCall( DocumentMappingNotEmptyOperator.INSTANCE, document ) );
        }
        return input;
    }


    public List<RexNode> projectFields( LogicalDocumentMappingTransform transform ) {
        transform.getBinding().validate( transform.getMapping() );
        return List.of( projectDocument( transform.getMapping(), transform.getInput().getTupleType(), transform.getCluster().getRexBuilder() ) );
    }


    public RexNode projectDocument( SchemaMapping mapping, AlgDataType inputType, RexBuilder rexBuilder ) {
        var expressionBuilder = new DocumentMappingExpressionBuilder( mapping, inputType, rexBuilder );
        List<DocumentFieldMappingTransformationResult> fields = new ArrayList<>();
        for ( var rule : mapping.rules() ) {
            if ( !(rule instanceof DocumentCopyEntireMappingRule) ) {
                docTransformers.requireSupported( rule );
                fields.add( docTransformers.transform( rule, expressionBuilder ) );
            }
        }
        return expressionBuilder.project( fields );
    }


    private AlgNode applyRelational( LogicalRelMappingTransform transform ) {
        AlgNode input = transform.getInput();
        List<RexNode> projects = projectFields( transform );

        // If the physical scan already has exactly the required row type and column order, return it.
        if ( input.getTupleType().equals( transform.getTupleType() )
                && input.getTupleType().getFieldIds().equals( transform.getTupleType().getFieldIds() ) && isIdentity( projects ) ) {
            return input;
        }

        // Physical scan returns the right columns in a different order, or returns extra columns.
        // Build a LogicalRelProject that selects and orders the physical fields into the logical row type.
        return LogicalRelProject.create( input, projects, transform.getTupleType() );
    }


    public List<RexNode> projectFields( LogicalRelMappingTransform transform ) {
        AlgNode input = transform.getInput();
        var expressionBuilder = new RelMappingExpressionBuilder( transform.getMapping(), transform.getBinding(), input.getTupleType(), transform.getTupleType(),
                input.getCluster().getRexBuilder(), input.getCluster().getSnapshot() );
        List<RexNode> fields = new ArrayList<>();
        for ( var rule : expressionBuilder.getFieldRules() ) {
            relTransformers.requireSupported( rule );
            var targetField = expressionBuilder.resolveTargetField( rule.targetLogicalColumnId() );
            if ( targetField != null ) {
                fields.add( relTransformers.transform( rule, targetField, expressionBuilder ) );
            }
        }
        return expressionBuilder.project( fields );
    }


    private static boolean isIdentity( List<RexNode> projects ) {
        for ( int i = 0; i < projects.size(); i++ ) {
            if ( !(projects.get( i ) instanceof RexIndexRef ref) || ref.getIndex() != i ) {
                return false;
            }
        }
        return true;
    }

}

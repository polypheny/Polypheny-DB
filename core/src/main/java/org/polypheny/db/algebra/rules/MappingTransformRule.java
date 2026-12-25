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
import java.util.List;
import java.util.Map;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.AlgFactories;
import org.polypheny.db.algebra.logical.common.LogicalMappingTransform;
import org.polypheny.db.algebra.logical.document.LogicalDocumentMappingTransform;
import org.polypheny.db.algebra.logical.document.LogicalDocumentProject;
import org.polypheny.db.algebra.logical.document.LogicalDocumentFilter;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingNotEmptyOperator;
import org.polypheny.db.algebra.logical.document.LogicalDocumentUnwind;
import org.polypheny.db.algebra.logical.relational.LogicalRelMappingTransform;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.mapping.expression.DocumentMappingExpressionBuilder;
import org.polypheny.db.algebra.mapping.DocumentUnwindFieldTransformer;
import org.polypheny.db.algebra.mapping.DocumentFieldMappingTransformers;
import org.polypheny.db.algebra.mapping.DocumentFieldMappingTransformationResult;
import org.polypheny.db.algebra.mapping.expression.RelMappingExpressionBuilder;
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
import org.polypheny.db.rex.RexNameRef;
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
            return buildDocumentPlan( document );
        }
        if ( transform instanceof LogicalRelMappingTransform relational ) {
            return buildRelationalPlan( relational );
        }
        throw MappingError.Unsupported.transform( transform.getClass().getName() );
    }


    /**
     * Builds the complete document mapping plan.
     * The stages:
     * - mapping projection
     * - Unwinds
     * - optional root replacement
     * - optional empty filter
     * returns AlgNode:
     * - LogicalDocumentProject: ordinary mappings or root replacement.
     * - LogicalDocumentUnwind: when Unwind is the final stage.
     * - LogicalDocumentFilter: when empty documents must be removed.
     * */
    private AlgNode buildDocumentPlan( LogicalDocumentMappingTransform transform ) {
        // Validate the mapping
        transform.getBinding().validate( transform.getMapping() );

        boolean preserveMissing = transform.getMapping().hasRule( DocumentCopyEntireMappingRule.class );

        // Build the mapped document
        // applies field mappings, conversions, constants, and exclusions
        var projection = projectDocument( transform.getMapping(), transform.getInput().getTupleType(), transform.getCluster().getRexBuilder() );

        // put expression/projection inside a LogicalDocumentProject planner node
        AlgNode result = isIdentity( List.of( projection ) ) ? transform.getInput()
                : new LogicalDocumentProject( transform.getCluster(), transform.getTraitSet(), transform.getInput(),
                        Collections.singletonMap( null, projection ), List.of(), Map.of() );

        DocumentUnwindFieldMappingRule rootRule = null;
        for ( var rule : transform.getMapping().rules() ) {
            if ( rule instanceof DocumentUnwindFieldMappingRule unwind ) {
                // Add sequential Unwind nodes
                for ( String path : DocumentUnwindFieldTransformer.unwindPaths( unwind ) ) {
                    // Each new node reads the preceding node output
                    // Handle deep unwind: each [] adds an explicit array traversal
                    result = LogicalDocumentUnwind.create( path, result, preserveMissing );
                }
                // remember which rule requires root replacement
                if ( unwind.targetPath().isEmpty() ) {
                    rootRule = unwind;
                }
            }
        }

        // Get expression builder
        var rexBuilder = transform.getCluster().getRexBuilder();

        // Apply root replacement
        if ( rootRule != null ) {
            // Remove "*" segments because the arrays have already been expanded
            var path = DocumentUnwindFieldTransformer.outputPath( rootRule ).stream().filter( segment -> !segment.equals( "*" ) ).toList();

            // Build expression that selects the expanded document and makes it the output root.
            RexNode root = RexNameRef.create( path, null, result.getTupleType().getFields().get( 0 ).getType() );
            if ( preserveMissing ) {
                root = new DocumentMappingExpressionBuilder( transform.getMapping(), result.getTupleType(), rexBuilder ).readFieldOrDocument( path );
            }

            // null parameter means using this expression as the whole output document.
            result = new LogicalDocumentProject( transform.getCluster(), transform.getTraitSet(), result,
                    Collections.singletonMap( null, root ), List.of(), Map.of() );
        }

        // Apply empty document filter if needed
        if ( !transform.getMapping().includeEmptyDocuments() ) {
            var document = rexBuilder.makeInputRef( result.getTupleType().getFields().get( 0 ).getType(), 0 );
            result = LogicalDocumentFilter.create( result, rexBuilder.makeCall( DocumentMappingNotEmptyOperator.INSTANCE, document ) );
        }
        return result;
    }


    public List<RexNode> projectFields( LogicalDocumentMappingTransform transform ) {
        transform.getBinding().validate( transform.getMapping() );
        return List.of( projectDocument( transform.getMapping(), transform.getInput().getTupleType(), transform.getCluster().getRexBuilder() ) );
    }


    /**
     * builds an expression describing how the mapping rules produce one output document
     */
    public RexNode projectDocument( SchemaMapping mapping, AlgDataType inputType, RexBuilder rexBuilder ) {
        // Creates an expression builder with a reference to the input document
        var expressionBuilder = new DocumentMappingExpressionBuilder( mapping, inputType, rexBuilder );

        // Convert each rule into an expression for its value and target path and
        // combine them into one expression that constructs the output document
        List<DocumentFieldMappingTransformationResult> fields = new ArrayList<>();
        for ( var rule : mapping.rules() ) {
            if ( !(rule instanceof DocumentCopyEntireMappingRule) ) {
                docTransformers.requireSupported( rule );
                fields.add( docTransformers.transform( rule, expressionBuilder ) );
            }
        }
        return expressionBuilder.project( fields );
    }


    /**
     * Build complete relational plan
     * converts a LogicalRelMappingTransform into an executable planner structure
     * @param transform LogicalRelMappingTransform
     * @return LogicalRelProject that selects and orders the physical fields into the logical row type.
     */
    private AlgNode buildRelationalPlan( LogicalRelMappingTransform transform ) {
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


    /**
     * Checks whether the projection returns the input fields unchanged and in the same order.
     */
    private static boolean isIdentity( List<RexNode> projects ) {
        for ( int i = 0; i < projects.size(); i++ ) {
            if ( !(projects.get( i ) instanceof RexIndexRef ref) || ref.getIndex() != i ) {
                return false;
            }
        }
        return true;
    }

}

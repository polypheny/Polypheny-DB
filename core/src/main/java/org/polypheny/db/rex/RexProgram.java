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
 *
 * This file incorporates code covered by the following terms:
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.polypheny.db.rex;


import com.google.common.collect.ImmutableList;
import com.google.common.collect.Ordering;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.Getter;
import org.polypheny.db.algebra.AlgCollation;
import org.polypheny.db.algebra.AlgCollations;
import org.polypheny.db.algebra.AlgFieldCollation;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.constant.ExplainLevel;
import org.polypheny.db.algebra.externalize.AlgWriterImpl;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.plan.AlgOptUtil;
import org.polypheny.db.type.PolyTypeUtil;
import org.polypheny.db.util.Litmus;
import org.polypheny.db.util.Pair;
import org.polypheny.db.util.Permutation;


/**
 * A collection of expressions which read inputs, compute output expressions, and optionally use a condition to filter rows.
 *
 * Programs are immutable. It may help to use a {@link RexProgramBuilder}, which has the same relationship to {@link RexProgram} as {@link StringBuilder} has to {@link String}.
 *
 * A program can contain aggregate functions. If it does, the arguments to each aggregate function must be an {@link RexIndexRef}.
 *
 * @see RexProgramBuilder
 */
public class RexProgram {

    /**
     * First stage of expression evaluation. The expressions in this array can refer to inputs (using input ordinal #0) or previous expressions in the array (using input ordinal #1).
     */
    private final List<RexNode> exprs;

    /**
     * With {@link #condition}, the second stage of expression evaluation.
     */
    private final List<RexLocalRef> projects;

    /**
     * The optional condition. If null, the calculator does not filter rows.
     */
    private final RexLocalRef condition;

    /**
     * -- GETTER --
     * Returns the type of the input row to the program.
     *
     * @return input row type
     */
    @Getter
    private final AlgDataType inputRowType;

    /**
     * -- GETTER --
     * Returns the type of the output row from this program.
     *
     * @return output row type
     */
    @Getter
    private final AlgDataType outputRowType;

    /**
     * Reference counts for each expression, computed on demand.
     */
    private int[] refCounts;


    /**
     * Creates a program.
     *
     * The expressions must be valid: they must not contain common expressions, forward references, or non-trivial aggregates.
     *
     * @param inputRowType Input row type
     * @param exprs Common expressions
     * @param projects Projection expressions
     * @param condition Condition expression. If null, calculator does not filter rows
     * @param outputRowType Description of the row produced by the program
     */
    public RexProgram( AlgDataType inputRowType, List<? extends RexNode> exprs, List<RexLocalRef> projects, RexLocalRef condition, AlgDataType outputRowType ) {
        this.inputRowType = inputRowType;
        this.exprs = ImmutableList.copyOf( exprs );
        this.projects = ImmutableList.copyOf( projects );
        this.condition = condition;
        this.outputRowType = outputRowType;
        assert isValid( Litmus.THROW, null );
    }

    // REVIEW jvs: The description below is confusing. I think it means "none of the entries are null, there may be none, and there is no further reduction
    // into smaller common sub-expressions possible"?


    /**
     * Returns the common sub-expressions of this program.
     *
     * The list is never null but may be empty; each the expression in the list is not null; and no further reduction into smaller common sub-expressions is possible.
     */
    public List<RexNode> getExprList() {
        return exprs;
    }


    /**
     * Returns an array of references to the expressions which this program is to project. Never null, may be empty.
     */
    public List<RexLocalRef> getProjectList() {
        return projects;
    }


    /**
     * Returns a list of project expressions and their field names.
     */
    public List<Pair<RexLocalRef, String>> getNamedProjects() {
        return new AbstractList<>() {
            @Override
            public int size() {
                return projects.size();
            }


            @Override
            public Pair<RexLocalRef, String> get( int index ) {
                return Pair.of(
                        projects.get( index ),
                        outputRowType.getFields().get( index ).getName() );
            }
        };
    }


    /**
     * Returns the field reference of this program's filter condition, or null if there is no condition.
     */
    public RexLocalRef getCondition() {
        return condition;
    }


    /**
     * Creates a program which calculates projections and filters rows based upon a condition. Does not attempt to eliminate common sub-expressions.
     *
     * @param projectExprs Project expressions
     * @param conditionExpr Condition on which to filter rows, or null if rows are not to be filtered
     * @param outputRowType Output row type
     * @param rexBuilder Builder of rex expressions
     * @return A program
     */
    public static RexProgram create( AlgDataType inputRowType, List<? extends RexNode> projectExprs, RexNode conditionExpr, AlgDataType outputRowType, RexBuilder rexBuilder ) {
        return create( inputRowType, projectExprs, conditionExpr, outputRowType.getFieldNames(), rexBuilder );
    }


    /**
     * Creates a program which calculates projections and filters rows based upon a condition. Does not attempt to eliminate common sub-expressions.
     *
     * @param projectExprs Project expressions
     * @param conditionExpr Condition on which to filter rows, or null if rows are not to be filtered
     * @param fieldNames Names of projected fields
     * @param rexBuilder Builder of rex expressions
     * @return A program
     */
    public static RexProgram create( AlgDataType inputRowType, List<? extends RexNode> projectExprs, RexNode conditionExpr, List<String> fieldNames, RexBuilder rexBuilder ) {
        if ( fieldNames == null ) {
            fieldNames = Collections.nCopies( projectExprs.size(), null );
        } else {
            assert fieldNames.size() == projectExprs.size() : "fieldNames=" + fieldNames + ", exprs=" + projectExprs;
        }
        final RexProgramBuilder programBuilder = new RexProgramBuilder( inputRowType, rexBuilder );
        for ( int i = 0; i < projectExprs.size(); i++ ) {
            programBuilder.addProject( projectExprs.get( i ), fieldNames.get( i ) );
        }
        if ( conditionExpr != null ) {
            programBuilder.addCondition( conditionExpr );
        }
        return programBuilder.getProgram();
    }


    // description of this calc, chiefly intended for debugging
    public String toString() {
        // Intended to produce similar output to explainCalc, but without requiring a {@link AlgNode} or RelOptPlanWriter.
        final AlgWriterImpl pw = new AlgWriterImpl( new PrintWriter( new StringWriter() ) );
        collectExplainTerms( "", pw );
        return pw.simple();
    }


    /**
     * Writes an explanation of the expressions in this program to a plan writer.
     *
     * @param pw Plan writer
     */
    public AlgWriter explainCalc( AlgWriter pw ) {
        return collectExplainTerms( "", pw, pw.getDetailLevel() );
    }


    public AlgWriter collectExplainTerms( String prefix, AlgWriter pw ) {
        return collectExplainTerms( prefix, pw, ExplainLevel.EXPPLAN_ATTRIBUTES );
    }


    /**
     * Collects the expressions in this program into a list of terms and values.
     *
     * @param prefix Prefix for term names, usually the empty string, but useful if an algebra expression contains more than one program
     * @param pw Plan writer
     */
    public AlgWriter collectExplainTerms( String prefix, AlgWriter pw, ExplainLevel level ) {
        final List<AlgDataTypeField> inFields = inputRowType.getFields();
        final List<AlgDataTypeField> outFields = outputRowType.getFields();
        assert outFields.size() == projects.size() : "outFields.length=" + outFields.size() + ", projects.length=" + projects.size();
        pw.item( prefix + "expr#0" + ((inFields.size() > 1) ? (".." + (inFields.size() - 1)) : ""), "{inputs}" );
        for ( int i = inFields.size(); i < exprs.size(); i++ ) {
            pw.item( prefix + "expr#" + i, exprs.get( i ) );
        }

        // If a lot of the fields are simply projections of the underlying expression, try to be a bit less verbose.
        int trivialCount = 0;

        // Do not use the trivialCount optimization if computing digest for the optimizer (as opposed to doing an explain plan).
        if ( level != ExplainLevel.DIGEST_ATTRIBUTES ) {
            trivialCount = countTrivial( projects );
        }

        switch ( trivialCount ) {
            case 0:
                break;
            case 1:
                trivialCount = 0;
                break;
            default:
                pw.item( prefix + "proj#0.." + (trivialCount - 1), "{exprs}" );
                break;
        }

        // Print the non-trivial fields with their names as they appear in the output row type.
        for ( int i = trivialCount; i < projects.size(); i++ ) {
            pw.item( prefix + outFields.get( i ).getName(), projects.get( i ) );
        }
        if ( condition != null ) {
            pw.item( prefix + "$condition", condition );
        }
        return pw;
    }


    /**
     * Returns the number of expressions at the front of an array which are simply projections of the same field.
     *
     * @param refs References
     */
    private static int countTrivial( List<RexLocalRef> refs ) {
        for ( int i = 0; i < refs.size(); i++ ) {
            RexLocalRef ref = refs.get( i );
            if ( ref.getIndex() != i ) {
                return i;
            }
        }
        return refs.size();
    }


    /**
     * Returns the number of expressions in this program.
     */
    public int getExprCount() {
        return exprs.size()
                + projects.size()
                + ((condition == null) ? 0 : 1);
    }


    /**
     * Creates the identity program.
     */
    public static RexProgram createIdentity( AlgDataType rowType ) {
        return createIdentity( rowType, rowType );
    }


    /**
     * Creates a program that projects its input fields but with possibly different names for the output fields.
     */
    public static RexProgram createIdentity( AlgDataType rowType, AlgDataType outputRowType ) {
        if ( rowType != outputRowType && !rowType.getFieldNames().equals( outputRowType.getFieldNames() ) ) {
            throw new IllegalArgumentException( "field type mismatch: " + rowType + " vs. " + outputRowType );
        }
        final List<AlgDataTypeField> fields = rowType.getFields();
        final List<RexLocalRef> projectRefs = new ArrayList<>();
        final List<RexIndexRef> refs = new ArrayList<>();
        for ( int i = 0; i < fields.size(); i++ ) {
            final RexIndexRef ref = RexIndexRef.of( i, fields );
            refs.add( ref );
            projectRefs.add( new RexLocalRef( i, ref.getType() ) );
        }
        return new RexProgram( rowType, refs, projectRefs, null, outputRowType );
    }


    /**
     * Returns whether this program contains windowed aggregate functions
     *
     * @return whether this program contains windowed aggregate functions
     */
    public boolean containsAggs() {
        return RexOver.containsOver( this );
    }


    /**
     * Checks that this program is valid.
     *
     * If <code>fail</code> is true, executes <code>assert false</code>, so will throw an {@link AssertionError} if assertions are enabled.
     * If <code> fail</code> is false, merely returns whether the program is valid.
     *
     * @param litmus What to do if an error is detected
     * @param context Context of enclosing {@link AlgNode}, for validity checking, or null if not known
     * @return Whether the program is valid
     */
    public boolean isValid( Litmus litmus, AlgNode.Context context ) {
        if ( inputRowType == null ) {
            return litmus.fail( null );
        }
        if ( exprs == null ) {
            return litmus.fail( null );
        }
        if ( projects == null ) {
            return litmus.fail( null );
        }
        if ( outputRowType == null ) {
            return litmus.fail( null );
        }

        // If the input row type is a struct (contains fields) then the leading expressions must be references to those fields. But we don't require this if the input row type is, say, a java class.
        if ( inputRowType.isStruct() ) {
            if ( !RexUtil.containIdentity( exprs, inputRowType, litmus ) ) {
                return litmus.fail( null );
            }

            // None of the other fields should be inputRefs.
            for ( int i = inputRowType.getFieldCount(); i < exprs.size(); i++ ) {
                RexNode expr = exprs.get( i );
                if ( expr instanceof RexIndexRef ) {
                    return litmus.fail( null );
                }
            }
        }
        // todo: enable
        if ( false && RexUtil.containNoCommonExprs( exprs, litmus ) ) {
            return litmus.fail( null );
        }
        if ( !RexUtil.containNoForwardRefs( exprs, inputRowType, litmus ) ) {
            return litmus.fail( null );
        }
        if ( !RexUtil.containNoNonTrivialAggs( exprs, litmus ) ) {
            return litmus.fail( null );
        }
        final Checker checker = new Checker( inputRowType, RexUtil.types( exprs ), null, litmus );
        if ( condition != null ) {
            if ( !PolyTypeUtil.inBooleanFamily( condition.getType() ) ) {
                return litmus.fail( "condition must be boolean" );
            }
            condition.accept( checker );
            if ( checker.failCount > 0 ) {
                return litmus.fail( null );
            }
        }
        for ( RexLocalRef project : projects ) {
            project.accept( checker );
            if ( checker.failCount > 0 ) {
                return litmus.fail( null );
            }
        }
        for ( RexNode expr : exprs ) {
            expr.accept( checker );
            if ( checker.failCount > 0 ) {
                return litmus.fail( null );
            }
        }
        return litmus.succeed();
    }


    /**
     * Returns whether an expression always evaluates to null.
     *
     * Like {@link RexUtil#isNull(RexNode)}, null literals are null, and casts of null literals are null. But this method also regards references to null expressions as null.
     *
     * @param expr Expression
     * @return Whether expression always evaluates to null
     */
    public boolean isNull( RexNode expr ) {
        switch ( expr.getKind() ) {
            case LITERAL:
                return ((RexLiteral) expr).getValue() == null;
            case LOCAL_REF:
                RexLocalRef inputRef = (RexLocalRef) expr;
                return isNull( exprs.get( inputRef.index ) );
            case CAST:
                return isNull( ((RexCall) expr).operands.get( 0 ) );
            default:
                return false;
        }
    }


    /**
     * Fully expands a RexLocalRef back into a pure RexNode tree containing no RexLocalRefs (reversing the effect of common subexpression elimination).
     * For example, <code>program.expandLocalRef(program.getCondition())</code> will return the expansion of a program's condition.
     *
     * @param ref a RexLocalRef from this program
     * @return expanded form
     */
    public RexNode expandLocalRef( RexLocalRef ref ) {
        return ref.accept( new ExpansionShuttle( exprs, ref ) );
    }


    /**
     * Splits this program into a list of project expressions and a list of filter expressions.
     *
     * Neither list is null.
     * The filters are evaluated first.
     */
    public Pair<ImmutableList<RexNode>, ImmutableList<RexNode>> split() {
        final List<RexNode> filters = new ArrayList<>();
        if ( condition != null ) {
            AlgOptUtil.decomposeConjunction( expandLocalRef( condition ), filters );
        }
        final ImmutableList.Builder<RexNode> projects = ImmutableList.builder();
        for ( RexLocalRef project : this.projects ) {
            projects.add( expandLocalRef( project ) );
        }
        return Pair.of( projects.build(), ImmutableList.copyOf( filters ) );
    }


    /**
     * Given a list of collations which hold for the input to this program, returns a list of collations which hold for its output. The result is mutable and sorted.
     */
    public List<AlgCollation> getCollations( List<AlgCollation> inputCollations ) {
        final List<AlgCollation> outputCollations = new ArrayList<>();
        deduceCollations(
                outputCollations,
                inputRowType.getFieldCount(),
                projects,
                inputCollations );
        return outputCollations;
    }


    /**
     * Given a list of expressions and a description of which are ordered, populates a list of collations, sorted in natural order.
     */
    public static void deduceCollations( List<AlgCollation> outputCollations, final int sourceCount, List<RexLocalRef> refs, List<AlgCollation> inputCollations ) {
        int[] targets = new int[sourceCount];
        Arrays.fill( targets, -1 );
        for ( int i = 0; i < refs.size(); i++ ) {
            final RexLocalRef ref = refs.get( i );
            final int source = ref.getIndex();
            if ( (source < sourceCount) && (targets[source] == -1) ) {
                targets[source] = i;
            }
        }
        loop:
        for ( AlgCollation collation : inputCollations ) {
            final List<AlgFieldCollation> fieldCollations = new ArrayList<>( 0 );
            for ( AlgFieldCollation fieldCollation : collation.getFieldCollations() ) {
                final int source = fieldCollation.getFieldIndex();
                final int target = targets[source];
                if ( target < 0 ) {
                    continue loop;
                }
                fieldCollations.add( fieldCollation.copy( target ) );
            }

            // Success -- all of the source fields of this key are mapped to the output.
            outputCollations.add( AlgCollations.of( fieldCollations ) );
        }
        outputCollations.sort( Ordering.natural() );
    }


    /**
     * Returns whether the fields on the leading edge of the project list are the input fields.
     *
     * @param fail Whether to throw an assert failure if does not project identity
     */
    public boolean projectsIdentity( final boolean fail ) {
        final int fieldCount = inputRowType.getFieldCount();
        if ( projects.size() < fieldCount ) {
            assert !fail : "program '" + toString() + "' does not project identity for input row type '" + inputRowType + "'";
            return false;
        }
        for ( int i = 0; i < fieldCount; i++ ) {
            RexLocalRef project = projects.get( i );
            if ( project.index != i ) {
                assert !fail : "program " + this + "' does not project identity for input row type '" + inputRowType + "', field #" + i;
                return false;
            }
        }
        return true;
    }


    /**
     * Returns whether this program projects precisely its input fields. It may or may not apply a condition.
     */
    public boolean projectsOnlyIdentity() {
        if ( projects.size() != inputRowType.getFieldCount() ) {
            return false;
        }
        for ( int i = 0; i < projects.size(); i++ ) {
            RexLocalRef project = projects.get( i );
            if ( project.index != i ) {
                return false;
            }
        }
        return true;
    }


    /**
     * Returns whether this program returns its input exactly.
     *
     * This is a stronger condition than {@link #projectsIdentity(boolean)}.
     */
    public boolean isTrivial() {
        return getCondition() == null && projectsOnlyIdentity();
    }


    /**
     * Gets reference counts for each expression in the program, where the references are detected from later expressions in the same program, as well as the project list and condition.
     * Expressions with references counts greater than 1 are true common sub-expressions.
     *
     * @return array of reference counts; the ith element in the returned array is the number of references to getExprList()[i]
     */
    public int[] getReferenceCounts() {
        if ( refCounts != null ) {
            return refCounts;
        }
        refCounts = new int[exprs.size()];
        ReferenceCounter refCounter = new ReferenceCounter();
        RexUtil.apply( refCounter, exprs, null );
        if ( condition != null ) {
            refCounter.visitLocalRef( condition );
        }
        for ( RexLocalRef project : projects ) {
            refCounter.visitLocalRef( project );
        }
        return refCounts;
    }


    /**
     * Returns whether an expression is constant.
     */
    public boolean isConstant( RexNode ref ) {
        return ref.accept( new ConstantFinder() );
    }


    public RexNode gatherExpr( RexNode expr ) {
        return expr.accept( new Marshaller() );
    }


    /**
     * Returns the input field that an output field is populated from, or -1 if it is populated from an expression.
     */
    public int getSourceField( int outputOrdinal ) {
        assert (outputOrdinal >= 0) && (outputOrdinal < this.projects.size());
        RexLocalRef project = projects.get( outputOrdinal );
        int index = project.index;
        while ( true ) {
            RexNode expr = exprs.get( index );
            if ( expr instanceof RexCall && ((RexCall) expr).getOperator().equals( OperatorRegistry.get( OperatorName.IN_FENNEL ) ) ) {
                // drill through identity function
                expr = ((RexCall) expr).getOperands().get( 0 );
            }
            if ( expr instanceof RexLocalRef ) {
                index = ((RexLocalRef) expr).index;
            } else if ( expr instanceof RexIndexRef ) {
                return ((RexIndexRef) expr).index;
            } else {
                return -1;
            }
        }
    }


    /**
     * Returns whether this program is a permutation of its inputs.
     */
    public boolean isPermutation() {
        if ( projects.size() != inputRowType.getFields().size() ) {
            return false;
        }
        for ( int i = 0; i < projects.size(); ++i ) {
            if ( getSourceField( i ) < 0 ) {
                return false;
            }
        }
        return true;
    }


    /**
     * Returns a permutation, if this program is a permutation, otherwise null.
     */
    public Permutation getPermutation() {
        Permutation permutation = new Permutation( projects.size() );
        if ( projects.size() != inputRowType.getFields().size() ) {
            return null;
        }
        for ( int i = 0; i < projects.size(); ++i ) {
            int sourceField = getSourceField( i );
            if ( sourceField < 0 ) {
                return null;
            }
            permutation.set( i, sourceField );
        }
        return permutation;
    }


    /**
     * Returns the set of correlation variables used (read) by this program.
     *
     * @return set of correlation variable names
     */
    public Set<String> getCorrelVariableNames() {
        final Set<String> paramIdSet = new HashSet<>();
        RexUtil.apply(
                new RexVisitorImpl<>( true ) {
                    @Override
                    public Void visitCorrelVariable( RexCorrelVariable correlVariable ) {
                        paramIdSet.add( correlVariable.getName() );
                        return null;
                    }
                },
                exprs,
                null );
        return paramIdSet;
    }


    /**
     * Returns whether this program is in canonical form.
     *
     * @param litmus What to do if an error is detected (program is not in canonical form)
     * @param rexBuilder Rex builder
     * @return whether in canonical form
     */
    public boolean isNormalized( Litmus litmus, RexBuilder rexBuilder ) {
        final RexProgram normalizedProgram = normalize( rexBuilder, null );
        String normalized = normalizedProgram.toString();
        String string = toString();
        if ( !normalized.equals( string ) ) {
            final String message = "Program is not normalized:\n" + "program:    {}\n" + "normalized: {}\n";
            return litmus.fail( message, string, normalized );
        }
        return litmus.succeed();
    }


    /**
     * Creates a simplified/normalized copy of this program.
     *
     * @param rexBuilder Rex builder
     * @param simplify Simplifier to simplify (in addition to normalizing), or null to not simplify
     * @return Normalized program
     */
    public RexProgram normalize( RexBuilder rexBuilder, RexSimplify simplify ) {
        // Normalize program by creating program builder from the program, then converting to a program. getProgram does not need to normalize
        // because the builder was normalized on creation.
        assert isValid( Litmus.THROW, null );
        final RexProgramBuilder builder =
                RexProgramBuilder.create(
                        rexBuilder,
                        inputRowType,
                        exprs,
                        projects,
                        condition,
                        outputRowType,
                        true,
                        simplify );
        return builder.getProgram( false );
    }


    /**
     * Visitor which walks over a program and checks validity.
     */
    static class Checker extends RexChecker {

        private final List<AlgDataType> internalExprTypeList;


        /**
         * Creates a Checker.
         *
         * @param inputRowType Types of the input fields
         * @param internalExprTypeList Types of the internal expressions
         * @param context Context of the enclosing {@link AlgNode}, or null
         * @param litmus Whether to fail
         */
        Checker( AlgDataType inputRowType, List<AlgDataType> internalExprTypeList, AlgNode.Context context, Litmus litmus ) {
            super( inputRowType, context, litmus );
            this.internalExprTypeList = internalExprTypeList;
        }


        /**
         * Overrides {@link RexChecker} method, because {@link RexLocalRef} is illegal in most rex expressions, but legal in a program.
         */
        @Override
        public Boolean visitLocalRef( RexLocalRef localRef ) {
            final int index = localRef.getIndex();
            if ( (index < 0) || (index >= internalExprTypeList.size()) ) {
                ++failCount;
                return litmus.fail( null );
            }
            if ( !AlgOptUtil.eq(
                    "type1",
                    localRef.getType(),
                    "type2",
                    internalExprTypeList.get( index ), litmus ) ) {
                ++failCount;
                return litmus.fail( null );
            }
            return litmus.succeed();
        }

    }


    /**
     * A RexShuttle used in the implementation of {@link RexProgram#expandLocalRef}.
     */
    static class ExpansionShuttle extends RexShuttle {

        private final List<RexNode> exprs;
        private final RexLocalRef root;
        private Map<Integer, RexNode> expanded;


        ExpansionShuttle( List<RexNode> exprs ) {
            this( exprs, null );
        }


        ExpansionShuttle( List<RexNode> exprs, RexLocalRef root ) {
            this.exprs = exprs;
            this.root = root;
        }


        @Override
        public RexNode visitLocalRef( RexLocalRef localRef ) {
            int index = localRef.getIndex();
            RexNode tree = exprs.get( index );
            if ( localRef == root || tree instanceof RexIndexRef || tree instanceof RexLiteral ) {
                return tree.accept( this );
            }
            // Only retain reachable expressions, even when expanding one output of a very wide program.
            if ( expanded == null ) {
                expanded = new HashMap<>();
            }
            RexNode result = expanded.get( index );
            if ( result == null ) {
                result = tree.accept( this );
                expanded.put( index, result );
            }
            return result;
        }

    }


    /**
     * Walks over an expression and determines whether it is constant.
     */
    private class ConstantFinder extends RexUtil.ConstantFinder {

        @Override
        public Boolean visitLocalRef( RexLocalRef localRef ) {
            final RexNode expr = exprs.get( localRef.index );
            return expr.accept( this );
        }


        @Override
        public Boolean visitOver( RexOver over ) {
            return false;
        }


        @Override
        public Boolean visitCorrelVariable( RexCorrelVariable correlVariable ) {
            // Correlating variables are constant WITHIN A RESTART, so that's good enough.
            return true;
        }

    }


    /**
     * Given an expression in a program, creates a clone of the expression with sub-expressions (represented by {@link RexLocalRef}s) fully expanded.
     */
    private class Marshaller extends RexVisitorImpl<RexNode> {

        Marshaller() {
            super( false );
        }


        @Override
        public RexNode visitIndexRef( RexIndexRef inputRef ) {
            return inputRef;
        }


        @Override
        public RexNode visitLocalRef( RexLocalRef localRef ) {
            final RexNode expr = exprs.get( localRef.index );
            return expr.accept( this );
        }


        @Override
        public RexNode visitLiteral( RexLiteral literal ) {
            return literal;
        }


        @Override
        public RexNode visitCall( RexCall call ) {
            final List<RexNode> newOperands = new ArrayList<>();
            for ( RexNode operand : call.getOperands() ) {
                newOperands.add( operand.accept( this ) );
            }
            return call.clone( call.getType(), newOperands );
        }


        @Override
        public RexNode visitOver( RexOver over ) {
            return visitCall( over );
        }


        @Override
        public RexNode visitCorrelVariable( RexCorrelVariable correlVariable ) {
            return correlVariable;
        }


        @Override
        public RexNode visitDynamicParam( RexDynamicParam dynamicParam ) {
            return dynamicParam;
        }


        @Override
        public RexNode visitRangeRef( RexRangeRef rangeRef ) {
            return rangeRef;
        }


        @Override
        public RexNode visitFieldAccess( RexFieldAccess fieldAccess ) {
            final RexNode referenceExpr = fieldAccess.getReferenceExpr().accept( this );
            return new RexFieldAccess( referenceExpr, fieldAccess.getField() );
        }

    }


    /**
     * Visitor which marks which expressions are used.
     */
    private class ReferenceCounter extends RexVisitorImpl<Void> {

        ReferenceCounter() {
            super( true );
        }


        @Override
        public Void visitLocalRef( RexLocalRef localRef ) {
            final int index = localRef.getIndex();
            refCounts[index]++;
            return null;
        }

    }

}


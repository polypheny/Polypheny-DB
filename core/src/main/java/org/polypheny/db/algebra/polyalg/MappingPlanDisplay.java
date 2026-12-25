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

package org.polypheny.db.algebra.polyalg;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexLocalRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexProgram;
import org.polypheny.db.rex.RexUtil;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingConvertOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingCopyOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingProjectOperator;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentConstructOperator;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentConvertOperator;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentCopyOperator;

public final class MappingPlanDisplay {

    private MappingPlanDisplay() {
    }


    public static void addExprLabels( ObjectNode node, RexProgram program, AlgDataType input ) {
        List<String> labels = new ArrayList<>();
        boolean documentMapping = false;
        for ( int i = 0; i < program.getExprList().size(); i++ ) {
            var expression = program.getExprList().get( i );
            if ( expression instanceof RexCall call && (call.getOperator() == RelToDocumentConstructOperator.INSTANCE
                    || call.getOperator() instanceof DocumentMappingProjectOperator) ) {
                var projection = (RexCall) program.expandLocalRef( new RexLocalRef( i, expression.getType() ) );
                if ( projection.getOperator() == RelToDocumentConstructOperator.INSTANCE ) {
                    relationalDocumentFields( projection, input, labels );
                } else {
                    documentFields( projection, labels );
                }
                documentMapping = true;
            }
        }
        if ( !documentMapping ) {
            for ( int i = 0; i < program.getProjectList().size(); i++ ) {
                var value = program.expandLocalRef( program.getProjectList().get( i ) );
                labels.add( relationalField( value, program.getOutputRowType().getFields().get( i ).getName(), input ) );
            }
        }
        var display = node.arrayNode();
        labels.forEach( display::add );
        // Keep executable args intact for PolyAlg editing and reconstruction.
        ((ObjectNode) node.at( "/arguments/exprs/value" )).set( "displayValues", display );
    }


    private static void relationalDocumentFields( RexCall construct, AlgDataType input, List<String> labels ) {
        var paths = literal( construct.getOperands().get( 0 ) ).asList();
        for ( int i = 0; i < paths.size(); i++ ) {
            labels.add( relationalField( construct.getOperands().get( i + 1 ), path( paths.get( i ) ), input ) );
        }
    }


    private static String relationalField( RexNode value, String target, AlgDataType input ) {
        if ( value instanceof RexCall call ) {
            if ( call.isA( Kind.REL_MAPPING_CONVERT ) ) {
                var source = call.getOperands().get( 0 );
                return conversion( relationalSource( source, input ), source.getType().toString(), target, call.getType().toString() );
            }
            if ( call.getOperator() == RelToDocumentConvertOperator.INSTANCE ) {
                var source = call.getOperands().get( 0 );
                return conversion( relationalSource( source, input ), source.getType().toString(), target, targetType( call ) );
            }
        }
        return relationalSource( value, input ) + " > " + target;
    }


    private static String relationalSource( RexNode expression, AlgDataType input ) {
        if ( expression instanceof RexCall call && (call.isA( Kind.REL_MAPPING_CONVERT )
                || call.getOperator() == RelToDocumentCopyOperator.INSTANCE || call.getOperator() == RelToDocumentConvertOperator.INSTANCE) ) {
            return relationalSource( call.getOperands().get( 0 ), input );
        }
        if ( expression instanceof RexIndexRef ref ) {
            return physicalName( input.getFields().get( ref.getIndex() ) );
        }
        return RexUtil.containsInputRef( expression )
                ? PolyAlgUtils.digestWithNames( expression, input.getFields().stream().map( MappingPlanDisplay::physicalName ).toList() ) : "Constant";
    }


    private static String physicalName( AlgDataTypeField field ) {
        return field.getPhysicalName() == null ? field.getName() : field.getPhysicalName();
    }


    private static void documentFields( RexCall project, List<String> labels ) {
        var operands = project.getOperands();
        if ( literal( operands.get( 1 ) ).asBoolean().value ) {
            labels.add( "* > *" );
        }
        for ( PolyValue removed : literal( operands.get( 2 ) ).asList() ) {
            labels.add( path( removed ) + " > Excluded" );
        }
        var targets = literal( operands.get( 3 ) ).asList();
        for ( int i = 0; i < targets.size(); i++ ) {
            if ( targets.get( i ).asList().isEmpty() ) {
                continue;
            }
            var value = operands.get( i + 5 );
            String target = path( targets.get( i ) );
            if ( value instanceof RexCall call && call.getOperator() instanceof DocumentMappingConvertOperator ) {
                labels.add( conversion( path( literal( call.getOperands().get( 1 ) ) ), "ANY", target, targetType( call ) ) );
                continue;
            }
            String source = value instanceof RexCall call && call.getOperator() instanceof DocumentMappingCopyOperator
                    ? path( literal( call.getOperands().get( 1 ) ) ) : "Constant";
            labels.add( source + " > " + target );
        }
    }


    private static String conversion( String source, String sourceType, String target, String targetType ) {
        return source + " (" + sourceType + ") > " + target + " (" + targetType + ")";
    }


    private static String targetType( RexCall conversion ) {
        var operands = conversion.getOperands();
        var type = PolyType.valueOf( literal( operands.get( 2 ) ).asString().value );
        int precision = literal( operands.get( 3 ) ).asNumber().intValue();
        int scale = literal( operands.get( 4 ) ).asNumber().intValue();
        var factory = AlgDataTypeFactory.DEFAULT;
        return (type.allowsScale() ? factory.createPolyType( type, precision, scale )
                : type.allowsPrec() ? factory.createPolyType( type, precision ) : factory.createPolyType( type )).toString();
    }


    private static PolyValue literal( RexNode expression ) {
        return ((RexLiteral) expression).getValue();
    }


    private static String path( PolyValue value ) {
        var path = new StringBuilder();
        for ( PolyValue part : value.asList() ) {
            String segment = part.asString().value;
            if ( segment.equals( "*" ) ) {
                path.append( "[]" );
            } else {
                if ( !path.isEmpty() ) {
                    path.append( '.' );
                }
                path.append( segment );
            }
        }
        return path.toString();
    }

}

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

package org.polypheny.db.algebra.mapping;

import java.util.ArrayList;
import java.util.List;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentUnwindFieldMappingRule;


/**
 * Maps the source arrays before shared document Unwind nodes expand the mapped value.
 */
public final class DocumentUnwindFieldTransformer implements DocumentFieldMappingTransformer<DocumentUnwindFieldMappingRule> {

    @Override
    public Class<DocumentUnwindFieldMappingRule> ruleType() {
        return DocumentUnwindFieldMappingRule.class;
    }


    /**
     * builds an expression describing the operation
     */
    @Override
    public DocumentFieldMappingTransformationResult transform( DocumentUnwindFieldMappingRule rule, DocumentMappingExpressionBuilder expressionBuilder ) {
        // build an expression that reads the source value and places it at the output path, preserving array structure
        // The final List.of() means this rule requests no source-field removal
        return new DocumentFieldMappingTransformationResult( expressionBuilder.readSourceField( rule.sourcePath() ), outputPath( rule ), List.of() );
    }


    public static List<String> outputPath( DocumentUnwindFieldMappingRule rule ) {
        // support empty target
        // for empty target retain it at its source path until Unwind finishes and root replacement runs.
        return rule.targetPath().isEmpty() ? rule.sourcePath() : rule.targetPath();
    }


    /**
     * Returns the field paths that must be expanded, in execution order
     */
    public static List<String> unwindPaths( DocumentUnwindFieldMappingRule rule ) {
        var target = outputPath( rule );
        List<String> fields = new ArrayList<>();
        List<String> stages = new ArrayList<>();
        for ( String segment : target ) {
            if ( segment.equals( "*" ) ) {
                stages.add( String.join( ".", fields ) );
            } else {
                fields.add( segment );
            }
        }
        // Source traversal preserves one list per [] in the projected value. A final array is expanded once too.
        long sourceDepth = rule.sourcePath().stream().filter( "*"::equals ).count()
                + (rule.sourcePath().get( rule.sourcePath().size() - 1 ).equals( "*" ) ? 0 : 1);
        long targetDepth = target.stream().filter( "*"::equals ).count();
        for ( long i = targetDepth; i < sourceDepth; i++ ) {
            stages.add( String.join( ".", fields ) );
        }
        return List.copyOf( stages );
    }

}


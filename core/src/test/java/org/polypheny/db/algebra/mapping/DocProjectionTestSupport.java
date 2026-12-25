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

import java.lang.reflect.Proxy;
import java.util.List;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.rules.MappingTransformRule;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.languages.LanguageManager;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.nodes.BinaryOperator;
import org.polypheny.db.nodes.LangFunctionOperator;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexExecutorImpl;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingConvertOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingCopyOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingNotEmptyOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingProjectOperator;
import org.polypheny.db.algebra.mapping.operator.RelMappingConvertOperator;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentConstructOperator;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentConvertOperator;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentCopyOperator;


public final class DocProjectionTestSupport {

    static {
        ensureCodegenLanguages();
    }


    public static void ensureCodegenLanguages() {
        if ( OperatorRegistry.get( OperatorName.IS_TRUE ) == null ) {
            OperatorRegistry.register( OperatorName.IS_TRUE, new LangFunctionOperator( "testIsTrue", Kind.IS_TRUE, PolyType.BOOLEAN ) );
        }
        if ( OperatorRegistry.get( OperatorName.REL_TO_DOCUMENT_CONSTRUCT ) == null ) {
            OperatorRegistry.register( OperatorName.REL_TO_DOCUMENT_CONSTRUCT, RelToDocumentConstructOperator.INSTANCE );
            OperatorRegistry.register( OperatorName.REL_TO_DOCUMENT_CONVERT, RelToDocumentConvertOperator.INSTANCE );
            OperatorRegistry.register( OperatorName.REL_TO_DOCUMENT_COPY, RelToDocumentCopyOperator.INSTANCE );
        }
        // Production plugins register the shared definitions; core-only tests register those same instances explicitly.
        if ( OperatorRegistry.get( OperatorName.REL_MAPPING_CONVERT ) == null ) {
            OperatorRegistry.register( OperatorName.REL_MAPPING_CONVERT, RelMappingConvertOperator.INSTANCE );
        }
        if ( OperatorRegistry.get( OperatorName.ARRAY_VALUE_CONSTRUCTOR ) == null ) {
            OperatorRegistry.register( OperatorName.ARRAY_VALUE_CONSTRUCTOR,
                    new LangFunctionOperator( "testArray", Kind.ARRAY_VALUE_CONSTRUCTOR, PolyType.ARRAY, PolyType.VARCHAR ) );
        }
        for ( var name : List.of( OperatorName.LESS_THAN, OperatorName.LESS_THAN_OR_EQUAL, OperatorName.GREATER_THAN, OperatorName.GREATER_THAN_OR_EQUAL ) ) {
            if ( OperatorRegistry.get( name ) == null ) {
                OperatorRegistry.register( name, new TestComparisonOperator( name ) );
            }
        }
        if ( OperatorRegistry.get( OperatorName.ITEM ) == null ) {
            OperatorRegistry.register( OperatorName.ITEM, new LangFunctionOperator( "testItem", Kind.OTHER_FUNCTION, PolyType.ANY ) );
        }
        for ( var name : List.of( OperatorName.UPPER, OperatorName.SUBSTRING, OperatorName.CHAR_LENGTH, OperatorName.ORACLE_TRANSLATE3 ) ) {
            if ( OperatorRegistry.get( name ) == null ) {
                OperatorRegistry.register( name, new LangFunctionOperator( "test" + name.name(), Kind.OTHER_FUNCTION,
                        name == OperatorName.CHAR_LENGTH ? PolyType.INTEGER : PolyType.VARCHAR ) );
            }
        }
        // The expression compiler initializes optional-language implementors even in a core-only test.
        for ( String name : List.of( "mongo", "cypher" ) ) {
            if ( !QueryLanguage.containsLanguage( name ) ) {
                var language = new QueryLanguage( name.equals( "mongo" ) ? DataModel.DOCUMENT : DataModel.GRAPH,
                        name, List.of( name.equals( "mongo" ) ? "mql" : "cypher" ), null, () -> null, null, query -> List.of(), query -> query );
                LanguageManager.getINSTANCE().addQueryLanguage( language );
                if ( name.equals( "mongo" ) ) {
                    OperatorRegistry.register( language, OperatorName.MQL_MERGE, new LangFunctionOperator( "testMerge", Kind.OTHER_FUNCTION, PolyType.DOCUMENT ) );
                    OperatorRegistry.register( language, OperatorName.MQL_REPLACE_ROOT, new LangFunctionOperator( "testRoot", Kind.OTHER_FUNCTION, PolyType.DOCUMENT ) );
                    OperatorRegistry.register( language, OperatorName.MQL_QUERY_VALUE, new LangFunctionOperator( "testQuery", Kind.OTHER_FUNCTION, PolyType.ANY ) );
                } else {
                    OperatorRegistry.register( language, OperatorName.CYPHER_LIKE, new LangFunctionOperator( "testLike", Kind.OTHER_FUNCTION, PolyType.BOOLEAN ) );
                }
            }
        }
        var mongo = QueryLanguage.from( "mongo" );
        if ( OperatorRegistry.get( mongo, OperatorName.MQL_EQUALS ) == null ) {
            OperatorRegistry.register( mongo, OperatorName.MQL_EQUALS, new LangFunctionOperator( "testEquals", Kind.EQUALS, PolyType.BOOLEAN ) );
        }
        if ( OperatorRegistry.get( mongo, OperatorName.DOCUMENT_MAPPING_NOT_EMPTY ) == null ) {
            OperatorRegistry.register( mongo, OperatorName.DOCUMENT_MAPPING_NOT_EMPTY, DocumentMappingNotEmptyOperator.INSTANCE );
        }
        if ( OperatorRegistry.get( mongo, OperatorName.DOCUMENT_MAPPING_COPY ) == null ) {
            OperatorRegistry.register( mongo, OperatorName.DOCUMENT_MAPPING_COPY, DocumentMappingCopyOperator.INSTANCE );
        }

        if ( OperatorRegistry.get( mongo, OperatorName.DOCUMENT_MAPPING_PROJECT ) == null ) {
            OperatorRegistry.register( mongo, OperatorName.DOCUMENT_MAPPING_PROJECT, DocumentMappingProjectOperator.INSTANCE );
        }
        if ( OperatorRegistry.get( mongo, OperatorName.DOCUMENT_MAPPING_CONVERT ) == null ) {
            OperatorRegistry.register( mongo, OperatorName.DOCUMENT_MAPPING_CONVERT, DocumentMappingConvertOperator.INSTANCE );
        }
    }


    private static final class TestComparisonOperator extends LangFunctionOperator implements BinaryOperator {

        private TestComparisonOperator( OperatorName name ) {
            super( "test" + name.name(), Kind.OTHER_FUNCTION, PolyType.BOOLEAN );
        }

    }

    static final JavaTypeFactoryImpl TYPE_FACTORY = new JavaTypeFactoryImpl();
    static final RexBuilder REX = new RexBuilder( TYPE_FACTORY );
    static final AlgDataType INPUT = TYPE_FACTORY.builder().add( -1L, "_doc", null, TYPE_FACTORY.createPolyType( PolyType.DOCUMENT ) ).build();


    static Projection compile( SchemaMapping mapping ) {
        return compile( MappingTransformRule.DOC_INSTANCE.projectDocument( mapping, INPUT, REX ) );
    }


    static Projection compile( RexNode expression ) {
        var executable = new RexExecutorImpl( null ).getExecutable( REX, List.of( expression ), INPUT );
        return ( source, runtimeContext ) -> {
            var context = (DataContext) Proxy.newProxyInstance( DataContext.class.getClassLoader(), new Class[]{ DataContext.class }, ( proxy, method, arguments ) -> {
                if ( method.getName().equals( "get" ) && "inputRecord".equals( arguments[0] ) ) {
                    return new PolyValue[]{ source };
                }
                if ( method.getName().equals( "getTypeFactory" ) ) {
                    return TYPE_FACTORY;
                }
                return runtimeContext == null ? null : method.invoke( runtimeContext, arguments );
            } );
            return ((PolyValue) executable.getFunction().apply( context )[0]).asDocument();
        };
    }


    @FunctionalInterface
    interface Projection {

        PolyDocument transform( PolyDocument source, DataContext context );

    }

}

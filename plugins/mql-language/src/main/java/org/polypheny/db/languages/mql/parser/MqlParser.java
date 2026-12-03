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
 */

package org.polypheny.db.languages.mql.parser;

import java.io.Reader;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.bson.BsonDocument;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.languages.NodeParseException;
import org.polypheny.db.languages.Parser;
import org.polypheny.db.languages.ParserFactory;
import org.polypheny.db.languages.ParserImpl;
import org.polypheny.db.languages.mql.MqlFind;
import org.polypheny.db.languages.mql.MqlNode;
import org.polypheny.db.mql.parser.MqlParserImpl;
import org.polypheny.db.runtime.PolyphenyDbContextException;
import org.polypheny.db.util.BsonUtil;
import org.polypheny.db.util.SourceStringReader;


/**
 * A <code>MqlParser</code> parses a MQL statement.
 */
public class MqlParser implements Parser {

    public static final int DEFAULT_IDENTIFIER_MAX_LENGTH = 128;
    private static final Pattern CURSOR_METHOD = Pattern.compile( "\\s*\\.\\s*(limit|sort)\\s*\\(" );
    private static final Pattern END_OF_STATEMENT = Pattern.compile( "\\s*;?\\s*" );

    private final MqlAbstractParserImpl parser;
    private final String cursorOptions;


    private MqlParser( MqlAbstractParserImpl parser, String cursorOptions ) {
        this.cursorOptions = cursorOptions;
        this.parser = parser;
    }


    public static MqlParser create( String mql, MqlParserConfig mqlParserConfig ) {
        return create( new SourceStringReader( mql ), mqlParserConfig );
    }


    public static MqlParser create( Reader reader, MqlParserConfig mqlParserConfig ) {
        String mql = ((SourceStringReader) reader).getSourceString();
        int cursorStart = cursorStart( mql );
        ParserImpl parser = mqlParserConfig.parserFactory().getParser( new SourceStringReader( mql.substring( 0, cursorStart ) ) );

        return new MqlParser( (MqlAbstractParserImpl) parser, mql.substring( cursorStart ) );
    }


    private static int cursorStart( String mql ) {
        Matcher method = CURSOR_METHOD.matcher( mql );
        for ( int open = mql.indexOf( '(' ); open >= 0; ) {
            int close = closingParenthesis( mql, open );
            if ( close < 0 ) {
                break;
            }
            if ( method.region( close + 1, mql.length() ).lookingAt() ) {
                return close + 1;
            }
            open = mql.indexOf( '(', close + 1 );
        }
        return mql.length();
    }


    private static int closingParenthesis( String text, int open ) {
        char quoted = 0;
        char previous = '(';
        int depth = 1;
        for ( int i = open + 1; i < text.length(); i++ ) {
            char current = text.charAt( i );
            if ( quoted != 0 ) {
                if ( current == '\\' ) {
                    i++;
                } else if ( current == quoted ) {
                    quoted = 0;
                    previous = current;
                }
                continue;
            }
            if ( current == '\'' || current == '"' || current == '/' && ":,[(".indexOf( previous ) >= 0 ) {
                quoted = current;
            } else if ( current == '(' ) {
                depth++;
            } else if ( current == ')' && --depth == 0 ) {
                return i;
            }
            if ( !Character.isWhitespace( current ) ) {
                previous = current;
            }
        }
        return -1;
    }


    private void applyCursorOptions( MqlFind find ) {
        Matcher method = CURSOR_METHOD.matcher( cursorOptions );
        int offset = 0;
        while ( method.region( offset, cursorOptions.length() ).lookingAt() ) {
            int close = closingParenthesis( cursorOptions, method.end() - 1 );
            if ( close < 0 ) {
                throw new GenericRuntimeException( "An MQL cursor method is missing its closing parenthesis." );
            }
            String argument = cursorOptions.substring( method.end(), close ).strip();
            if ( method.group( 1 ).equals( "limit" ) ) {
                find.setLimit( Integer.parseInt( argument ) );
            } else {
                find.setSort( BsonDocument.parse( BsonUtil.fixBson( argument ) ) );
            }
            offset = close + 1;
        }
        if ( !END_OF_STATEMENT.matcher( cursorOptions ).region( offset, cursorOptions.length() ).matches() ) {
            throw new GenericRuntimeException( "Unsupported MQL cursor method: " + cursorOptions.substring( offset ).strip() );
        }
    }


    /**
     * Parses a <code>SELECT</code> statement.
     *
     * @throws NodeParseException if there is a parse error
     */
    public MqlNode parseQuery() throws NodeParseException {
        try {
            MqlNode node = parser.parseMqlStmtEof();
            if ( !cursorOptions.isEmpty() ) {
                if ( !(node instanceof MqlFind find) ) {
                    throw new GenericRuntimeException( "Cursor methods can only be applied to a find cursor." );
                }
                applyCursorOptions( find );
            }
            return node;
        } catch ( Throwable ex ) {
            if ( ex instanceof PolyphenyDbContextException ) {
                final String originalMql = parser.getOriginalMql();
                if ( originalMql != null ) {
                    ((PolyphenyDbContextException) ex).setOriginalStatement( originalMql );
                }
            }
            throw parser.normalizeException( ex );
        }
    }


    /**
     * Parses an MQL statement.
     *
     * @return top-level MqlNode representing stmt
     */
    public MqlNode parseStmt() throws NodeParseException {
        return parseQuery();
    }


    /**
     * Builder for a {@link MqlParserConfig}.
     */
    public static ConfigBuilder configBuilder() {
        return new ConfigBuilder();
    }


    /**
     * Interface to define the configuration for a MQL parser.
     *
     * @see ConfigBuilder
     */
    public interface MqlParserConfig {

        /**
         * Default configuration.
         */
        MqlParserConfig DEFAULT = configBuilder().build();


        ParserFactory parserFactory();

    }


    /**
     * Builder for a {@link MqlParserConfig}.
     */
    public static class ConfigBuilder {

        private ParserFactory parserFactory = MqlParserImpl.FACTORY;


        private ConfigBuilder() {
        }


        /**
         * Builds a {@link MqlParserConfig}.
         */
        public MqlParserConfig build() {
            return new ConfigImpl( parserFactory );
        }

    }


    /**
     * Implementation of {@link MqlParserConfig}.
     * Called by builder; all values are in private final fields.
     */
    private record ConfigImpl( ParserFactory parserFactory ) implements MqlParserConfig {

        private ConfigImpl( ParserFactory parserFactory ) {
            this.parserFactory = Objects.requireNonNull( parserFactory );
        }

    }

}

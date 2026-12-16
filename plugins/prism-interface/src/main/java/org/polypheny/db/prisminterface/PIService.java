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

package org.polypheny.db.prisminterface;

import java.io.EOFException;
import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.NotImplementedException;
import org.polypheny.db.algebra.constant.FunctionCategory;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.iface.AuthenticationException;
import org.polypheny.db.transaction.TransactionException;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.nodes.Node;
import org.polypheny.db.prisminterface.statementProcessing.StatementProcessor;
import org.polypheny.db.prisminterface.statements.BatchProgress;
import org.polypheny.db.prisminterface.statements.PIPreparedIndexedStatement;
import org.polypheny.db.prisminterface.statements.PIPreparedNamedStatement;
import org.polypheny.db.prisminterface.statements.PIStatement;
import org.polypheny.db.prisminterface.statements.PIUnparameterizedStatement;
import org.polypheny.db.prisminterface.statements.PIUnparameterizedStatementBatch;
import org.polypheny.db.prisminterface.transport.Transport;
import org.polypheny.db.prisminterface.transport.Transport.ReceivedFrame;
import org.polypheny.db.prisminterface.utils.PrismUtils;
import org.polypheny.db.prisminterface.utils.PrismValueDeserializer;
import org.polypheny.db.prisminterface.utils.PropertyUtils;
import org.polypheny.db.prisminterface.utils.VersionUtils;
import org.polypheny.db.sql.language.SqlJdbcFunctionCall;
import org.polypheny.db.transaction.QueryExecutionScope.InterruptionPause;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.util.DeadlockException;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.util.Util;
import org.polypheny.prism.ClientInfoProperties;
import org.polypheny.prism.ClientInfoPropertiesRequest;
import org.polypheny.prism.ClientInfoPropertiesResponse;
import org.polypheny.prism.CloseResultRequest;
import org.polypheny.prism.CloseResultResponse;
import org.polypheny.prism.CloseStatementRequest;
import org.polypheny.prism.CloseStatementResponse;
import org.polypheny.prism.CommitRequest;
import org.polypheny.prism.CommitResponse;
import org.polypheny.prism.ConnectionCheckRequest;
import org.polypheny.prism.ConnectionCheckResponse;
import org.polypheny.prism.ConnectionProperties;
import org.polypheny.prism.ConnectionPropertiesUpdateRequest;
import org.polypheny.prism.ConnectionPropertiesUpdateResponse;
import org.polypheny.prism.ConnectionRequest;
import org.polypheny.prism.ConnectionResponse;
import org.polypheny.prism.ConnectionResponse.Builder;
import org.polypheny.prism.DbmsVersionRequest;
import org.polypheny.prism.DbmsVersionResponse;
import org.polypheny.prism.DefaultNamespaceRequest;
import org.polypheny.prism.DefaultNamespaceResponse;
import org.polypheny.prism.DisconnectRequest;
import org.polypheny.prism.DisconnectResponse;
import org.polypheny.prism.EntitiesRequest;
import org.polypheny.prism.EntitiesResponse;
import org.polypheny.prism.ErrorResponse;
import org.polypheny.prism.ExecuteIndexedStatementBatchRequest;
import org.polypheny.prism.ExecuteIndexedStatementRequest;
import org.polypheny.prism.ExecuteNamedStatementRequest;
import org.polypheny.prism.ExecuteUnparameterizedStatementBatchRequest;
import org.polypheny.prism.ExecuteUnparameterizedStatementRequest;
import org.polypheny.prism.FetchRequest;
import org.polypheny.prism.Frame;
import org.polypheny.prism.FunctionsRequest;
import org.polypheny.prism.FunctionsResponse;
import org.polypheny.prism.MetaStringResponse;
import org.polypheny.prism.NamespacesRequest;
import org.polypheny.prism.NamespacesResponse;
import org.polypheny.prism.PrepareStatementRequest;
import org.polypheny.prism.PreparedStatementSignature;
import org.polypheny.prism.ProceduresRequest;
import org.polypheny.prism.ProceduresResponse;
import org.polypheny.prism.Request;
import org.polypheny.prism.Request.TypeCase;
import org.polypheny.prism.Response;
import org.polypheny.prism.RollbackRequest;
import org.polypheny.prism.RollbackResponse;
import org.polypheny.prism.SqlKeywordsRequest;
import org.polypheny.prism.SqlNumericFunctionsRequest;
import org.polypheny.prism.SqlStringFunctionsRequest;
import org.polypheny.prism.SqlSystemFunctionsRequest;
import org.polypheny.prism.SqlTimeDateFunctionsRequest;
import org.polypheny.prism.StatementBatchResponse;
import org.polypheny.prism.StatementResponse;
import org.polypheny.prism.StatementResult;
import org.polypheny.prism.TableTypesRequest;
import org.polypheny.prism.TableTypesResponse;
import org.polypheny.prism.TypesRequest;
import org.polypheny.prism.TypesResponse;

@Slf4j
class PIService {

    private final long connectionId;
    private final ClientManager clientManager;
    static final String UNEXPECTED_CONNECTION_FAILURE = "Connection request failed";
    private final Transport con;
    private final PIRequestReader reader;
    private String uuid = null;
    private PIQueryDeadline queryDeadline;


    private PIService( Transport con, long connectionId, ClientManager clientManager, PIRequestReader reader ) {
        this.con = con;
        this.connectionId = connectionId;
        this.clientManager = clientManager;
        this.reader = reader;
    }


    public static void acceptConnection( Transport con, long connectionId, ClientManager clientManager, PIRequestReader reader ) {
        PIService service = new PIService( con, connectionId, clientManager, reader );
        service.acceptLoop();
    }


    static Response createErrorResponse( long id, Throwable failure ) {
        String message = Objects.requireNonNullElse( failure.getMessage(), failure.getClass().getSimpleName() );
        return Response.newBuilder()
                .setId( id )
                .setLast( true )
                .setErrorResponse( ErrorResponse.newBuilder()
                        .setMessage( message )
                        .setDetails( PrismErrorClassifier.details( failure, message ) ) )
                .build();
    }


    private boolean handleFirstMessage( BlockingQueue<Optional<ReceivedFrame>> waiting ) throws IOException {
        boolean success = false;
        Request firstReq = Request.parseFrom( readOneMessage( waiting ).payload() );

        if ( firstReq.getTypeCase() != TypeCase.CONNECTION_REQUEST ) {
            if ( Catalog.mode == RunMode.BENCHMARK ) {
                log.error( "Request failed: First message must be a connection request" );
            }
            sendOneMessage( createErrorResponse( firstReq.getId(), new PIServiceException( "First message must be a connection request", "08P01" ) ) );
            return false;
        }

        Response r;
        try {
            r = connect( firstReq.getConnectionRequest(), new ResponseMaker<>( firstReq, "connection_response" ) );
            success = true;
        } catch ( Throwable e ) {
            if ( Catalog.mode == RunMode.BENCHMARK || !isExpectedConnectionFailure( e ) ) {
                log.error( "Request failed: ", e );
            }
            r = createConnectionErrorResponse( firstReq.getId(), e );
        }
        sendOneMessage( r );
        return success;
    }


    /**
     * Builds the reply to a failed connection request. The client has not authenticated yet, so only the failures
     * the handshake raises on purpose (authentication, transaction setup and protocol errors) keep their message.
     * Any other failure is answered with a neutral {@code XX000} message, and its details stay in the server log.
     */
    static Response createConnectionErrorResponse( long id, Throwable failure ) {
        if ( isExpectedConnectionFailure( failure ) ) {
            return createErrorResponse( id, failure );
        }
        return createErrorResponse( id, new PIServiceException( UNEXPECTED_CONNECTION_FAILURE, "XX000" ) );
    }


    private static boolean isExpectedConnectionFailure( Throwable failure ) {
        return failure instanceof AuthenticationException
                || failure instanceof TransactionException
                || failure instanceof PIServiceException;
    }


    private Response handleRequest( Request req, long startedAtNanos ) throws IOException {
        PIClient client = uuid == null ? null : clientManager.getClient( uuid );
        List<Transaction> observed = client == null ? List.of() : client.observeTransactionBoundaries( req.getTypeCase() == TypeCase.COMMIT_REQUEST );
        Response r;
        try ( PIQueryDeadline deadline = PIQueryDeadline.start( req, client, startedAtNanos ) ) {
            queryDeadline = deadline;
            try {
                checkQueryDeadline();
                r = handleMessage( req, client );
                completeQuery();
            } catch ( Throwable failure ) {
                PIServiceException cancellation = finishFailedQuery( failure );
                Throwable terminalFailure = cancellation == null ? failure : cancellation;
                if ( Catalog.mode == RunMode.BENCHMARK && !(terminalFailure instanceof DeadlockException) ) {
                    log.error( "Request failed: ", terminalFailure );
                }
                r = createErrorResponse( req.getId(), terminalFailure );
            }
        } finally {
            queryDeadline = null;
        }
        if ( observed.stream().anyMatch( transaction -> !transaction.isActive() ) && !r.hasCommitResponse() && !r.hasRollbackResponse()
                && req.getTypeCase() != TypeCase.DISCONNECT_REQUEST ) {
            // An explicit success acknowledges the boundary itself. For every other terminal reply,
            // report the ended transaction first so the client can invalidate local cursors.
            Response.Builder boundary = Response.newBuilder().setId( req.getId() );
            if ( observed.stream().anyMatch( Transaction::isRolledBack ) ) {
                boundary.setRollbackResponse( RollbackResponse.getDefaultInstance() );
            } else {
                boundary.setCommitResponse( CommitResponse.getDefaultInstance() );
            }
            sendOneMessage( boundary.build() );
        }
        sendOneMessage( r );
        return r;
    }


    private void handleMessages() throws IOException {
        BlockingQueue<Optional<ReceivedFrame>> waiting = reader.addConnection( con, connectionId );

        if ( !handleFirstMessage( waiting ) ) {
            return;
        }

        try {
            while ( true ) {
                ReceivedFrame message = readOneMessage( waiting );
                Response r = handleRequest( Request.parseFrom( message.payload() ), message.startedAtNanos() );
                if ( r.getTypeCase() == Response.TypeCase.DISCONNECT_RESPONSE ) {
                    break;
                }
            }
        } catch ( EOFException e ) {
            throw e;
        } catch ( Throwable t ) {
            if ( t.getCause() instanceof PIServiceException p && p.getCause() instanceof EOFException eof ) {
                throw eof;
            }
            throw t;
        }
    }


    private void acceptLoop() {
        String reason = null;
        try {
            handleMessages();
        } catch ( Throwable e ) {
            if ( !(e instanceof EOFException) && !"Broken pipe".equals( e.getMessage() ) ) {
                throw new GenericRuntimeException( e );
            }
            reason = e.getMessage();
        } finally {
            if ( uuid != null ) {
                clientManager.unregisterConnection( clientManager.getClient( uuid ), reason );
            }
            Util.closeNoThrow( con );
        }
    }


    private void sendOneMessage( Response r ) throws IOException {
        try ( InterruptionPause ignored = queryDeadline == null ? null : queryDeadline.pauseInterruptions() ) {
            con.sendMessage( r.toByteArray() );
        }
    }


    private void checkQueryDeadline() {
        if ( queryDeadline != null ) {
            queryDeadline.check();
        }
    }


    private void completeQuery() {
        if ( queryDeadline != null ) {
            queryDeadline.complete();
        }
    }


    private PIServiceException finishFailedQuery( Throwable failure ) {
        return queryDeadline == null ? null : queryDeadline.finish( failure );
    }


    private ReceivedFrame readOneMessage( BlockingQueue<Optional<ReceivedFrame>> waiting ) throws IOException {
        while ( true ) {
            try {
                return waiting.take().orElseThrow( EOFException::new );
            } catch ( InterruptedException e ) {
                // retry
            }
        }
    }



    private Response handleMessage( Request req, PIClient client ) throws IOException {
        if ( client == null ) {
            throw new PIServiceException( "Clients must be authenticated before sending any messages", "28000" );
        }
        checkAutocommitExecution( req, client );

        return switch ( req.getTypeCase() ) {
            case DBMS_VERSION_REQUEST -> getDbmsVersion( req.getDbmsVersionRequest(), new ResponseMaker<>( req, "dbms_version_response" ) );
            case DEFAULT_NAMESPACE_REQUEST -> getDefaultNamespace( req.getDefaultNamespaceRequest(), new ResponseMaker<>( req, "default_namespace_response" ) );
            case TABLE_TYPES_REQUEST -> getTableTypes( req.getTableTypesRequest(), new ResponseMaker<>( req, "table_types_response" ) );
            case TYPES_REQUEST -> getTypes( req.getTypesRequest(), new ResponseMaker<>( req, "types_response" ) );
            case PROCEDURES_REQUEST -> searchProcedures( req.getProceduresRequest(), new ResponseMaker<>( req, "procedures_response" ) );
            case FUNCTIONS_REQUEST -> searchFunctions( req.getFunctionsRequest(), new ResponseMaker<>( req, "functions_response" ) );
            case NAMESPACES_REQUEST -> searchNamespaces( req.getNamespacesRequest(), new ResponseMaker<>( req, "namespaces_response" ) );
            case ENTITIES_REQUEST -> searchEntities( req.getEntitiesRequest(), new ResponseMaker<>( req, "entities_response" ) );
            case SQL_STRING_FUNCTIONS_REQUEST -> getSqlStringFunctions( req.getSqlStringFunctionsRequest(), new ResponseMaker<>( req, "sql_string_functions_response" ) );
            case SQL_SYSTEM_FUNCTIONS_REQUEST -> getSqlSystemFunctions( req.getSqlSystemFunctionsRequest(), new ResponseMaker<>( req, "sql_system_functions_response" ) );
            case SQL_TIME_DATE_FUNCTIONS_REQUEST -> getSqlTimeDateFunctions( req.getSqlTimeDateFunctionsRequest(), new ResponseMaker<>( req, "sql_time_date_functions_response" ) );
            case SQL_NUMERIC_FUNCTIONS_REQUEST -> getSqlNumericFunctions( req.getSqlNumericFunctionsRequest(), new ResponseMaker<>( req, "sql_numeric_functions_response" ) );
            case SQL_KEYWORDS_REQUEST -> getSqlKeywords( req.getSqlKeywordsRequest(), new ResponseMaker<>( req, "sql_keywords_response" ) );
            case CONNECTION_REQUEST -> throw new PIServiceException( "ConnectionRequest only allowed as first message", "08P01" );
            case CONNECTION_CHECK_REQUEST -> checkConnection( req.getConnectionCheckRequest(), new ResponseMaker<>( req, "connection_check_response" ) );
            case DISCONNECT_REQUEST -> disconnect( req.getDisconnectRequest(), new ResponseMaker<>( req, "disconnect_response" ) );
            case CLIENT_INFO_PROPERTIES_REQUEST -> getClientInfoProperties( req.getClientInfoPropertiesRequest(), new ResponseMaker<>( req, "client_info_properties_response" ) );
            case SET_CLIENT_INFO_PROPERTIES_REQUEST -> setClientInfoProperties( req.getSetClientInfoPropertiesRequest(), new ResponseMaker<>( req, "set_client_info_properties_response" ) );
            case EXECUTE_UNPARAMETERIZED_STATEMENT_REQUEST -> executeUnparameterizedStatement( req.getExecuteUnparameterizedStatementRequest(), new ResponseMaker<>( req, "statement_response" ) );
            case EXECUTE_UNPARAMETERIZED_STATEMENT_BATCH_REQUEST -> executeUnparameterizedStatementBatch( req.getExecuteUnparameterizedStatementBatchRequest(), new ResponseMaker<>( req, "statement_batch_response" ) );
            case PREPARE_INDEXED_STATEMENT_REQUEST -> prepareIndexedStatement( req.getPrepareIndexedStatementRequest(), new ResponseMaker<>( req, "prepared_statement_signature" ) );
            case EXECUTE_INDEXED_STATEMENT_REQUEST -> executeIndexedStatement( req.getExecuteIndexedStatementRequest(), new ResponseMaker<>( req, "statement_result" ) );
            case EXECUTE_INDEXED_STATEMENT_BATCH_REQUEST -> executeIndexedStatementBatch( req.getExecuteIndexedStatementBatchRequest(), new ResponseMaker<>( req, "statement_batch_response" ) );
            case PREPARE_NAMED_STATEMENT_REQUEST -> prepareNamedStatement( req.getPrepareNamedStatementRequest(), new ResponseMaker<>( req, "prepared_statement_signature" ) );
            case EXECUTE_NAMED_STATEMENT_REQUEST -> executeNamedStatement( req.getExecuteNamedStatementRequest(), new ResponseMaker<>( req, "statement_result" ) );
            case FETCH_REQUEST -> fetchResult( req.getFetchRequest(), new ResponseMaker<>( req, "frame" ) );
            case CLOSE_STATEMENT_REQUEST -> closeStatement( req.getCloseStatementRequest(), new ResponseMaker<>( req, "close_statement_response" ) );
            case COMMIT_REQUEST -> commitTransaction( req.getCommitRequest(), new ResponseMaker<>( req, "commit_response" ) );
            case ROLLBACK_REQUEST -> rollbackTransaction( req.getRollbackRequest(), new ResponseMaker<>( req, "rollback_response" ) );
            case CONNECTION_PROPERTIES_UPDATE_REQUEST -> updateConnectionProperties( req.getConnectionPropertiesUpdateRequest(), new ResponseMaker<>( req, "connection_properties_update_response" ) );
            case CLOSE_RESULT_REQUEST -> closeResult( req.getCloseResultRequest(), new ResponseMaker<>( req, "close_result_response" ) );
            case TYPE_NOT_SET -> throw new NotImplementedException( "Unsupported call " + req.getTypeCase() );
        };
    }


    private void checkAutocommitExecution( Request request, PIClient client ) {
        if ( !client.isAutoCommit() ) {
            return;
        }
        boolean graphStatement;
        switch ( request.getTypeCase() ) {
            case EXECUTE_UNPARAMETERIZED_STATEMENT_REQUEST -> graphStatement = isGraphLanguage( request.getExecuteUnparameterizedStatementRequest().getLanguageName() );
            case EXECUTE_UNPARAMETERIZED_STATEMENT_BATCH_REQUEST -> graphStatement = request.getExecuteUnparameterizedStatementBatchRequest()
                    .getStatementsList().stream().anyMatch( item -> isGraphLanguage( item.getLanguageName() ) );
            case PREPARE_NAMED_STATEMENT_REQUEST -> {
                // Preparing a named Cypher statement only parses it and does not join the active transaction.
                if ( isGraphLanguage( request.getPrepareNamedStatementRequest().getLanguageName() ) ) {
                    return;
                }
                graphStatement = false;
            }
            case EXECUTE_NAMED_STATEMENT_REQUEST -> graphStatement = client.getStatementManager()
                    .getStatement( request.getExecuteNamedStatementRequest().getStatementId() ).getLanguage().dataModel() == DataModel.GRAPH;
            case PREPARE_INDEXED_STATEMENT_REQUEST, EXECUTE_INDEXED_STATEMENT_REQUEST, EXECUTE_INDEXED_STATEMENT_BATCH_REQUEST -> graphStatement = false;
            default -> {
                return;
            }
        }
        client.getStatementManager().checkAutocommitExecution( graphStatement );
    }


    private static boolean isGraphLanguage( String language ) {
        return QueryLanguage.containsLanguage( language ) && QueryLanguage.from( language ).dataModel() == DataModel.GRAPH;
    }


    private Response connect( ConnectionRequest request, ResponseMaker<ConnectionResponse> responseObserver ) throws AuthenticationException {
        if ( uuid != null ) {
            throw new PIServiceException( "Can only connect once per session", "08P01" );
        }
        Builder responseBuilder = ConnectionResponse.newBuilder()
                .setMajorApiVersion( VersionUtils.getMAJOR_API_VERSION() )
                .setMinorApiVersion( VersionUtils.getMINOR_API_VERSION() )
                .setSupportsGeneratedKeys( true );
        boolean isCompatible = checkApiVersion( request );
        responseBuilder.setIsCompatible( isCompatible );
        if ( isCompatible && request.getMinorApiVersion() >= 5 ) {
            PIQueryDeadline.advertise( responseBuilder );
        }
        ConnectionResponse ConnectionResponse = responseBuilder.build();
        // reject incompatible client
        if ( !isCompatible ) {
            log.info( "Incompatible client and server version" );
            return responseObserver.makeResponse( ConnectionResponse );
        }

        uuid = clientManager.registerConnection( request, con );
        return responseObserver.makeResponse( ConnectionResponse );
    }


    private Response disconnect( DisconnectRequest request, ResponseMaker<DisconnectResponse> responseObserver ) {
        PIClient client = getClient();
        clientManager.unregisterConnection( client, null );
        uuid = null;
        return responseObserver.makeResponse( DisconnectResponse.newBuilder().build() );
    }


    private Response checkConnection( ConnectionCheckRequest request, ResponseMaker<ConnectionCheckResponse> responseObserver ) {
        return responseObserver.makeResponse( ConnectionCheckResponse.newBuilder().build() );
    }


    private Response getDbmsVersion( DbmsVersionRequest request, ResponseMaker<DbmsVersionResponse> responseObserver ) {
        return responseObserver.makeResponse( DbMetaRetriever.getDbmsVersion() );
    }


    private MetaStringResponse buildMetaStringResponse( String string ) {
        return MetaStringResponse.newBuilder()
                .setString( string )
                .build();
    }


    private Response getDefaultNamespace( DefaultNamespaceRequest request, ResponseMaker<DefaultNamespaceResponse> responseObserver ) {
        return responseObserver.makeResponse( DbMetaRetriever.getDefaultNamespace() );
    }


    private Response getTableTypes( TableTypesRequest request, ResponseMaker<TableTypesResponse> responseObserver ) {
        return responseObserver.makeResponse( DbMetaRetriever.getTableTypes() );
    }


    private Response getTypes( TypesRequest request, ResponseMaker<TypesResponse> responseStreamObserver ) {
        return responseStreamObserver.makeResponse( DbMetaRetriever.getTypes() );
    }


    private Response searchNamespaces( NamespacesRequest request, ResponseMaker<NamespacesResponse> responseObserver ) {
        String namespacePattern = request.hasNamespacePattern() ? request.getNamespacePattern() : null;
        String namespaceType = request.hasNamespaceType() ? request.getNamespaceType() : null;
        return responseObserver.makeResponse( DbMetaRetriever.searchNamespaces( namespacePattern, namespaceType ) );
    }


    private Response searchEntities( EntitiesRequest request, ResponseMaker<EntitiesResponse> responseObserver ) {
        String entityPattern = request.hasEntityPattern() ? request.getEntityPattern() : null;
        return responseObserver.makeResponse( DbMetaRetriever.searchEntities( request.getNamespaceName(), entityPattern, getClient() ) );
    }


    private Response getSqlStringFunctions( SqlStringFunctionsRequest request, ResponseMaker<MetaStringResponse> responseObserver ) {
        return responseObserver.makeResponse( buildMetaStringResponse( SqlJdbcFunctionCall.getStringFunctions() ) );
    }


    private Response getSqlSystemFunctions( SqlSystemFunctionsRequest request, ResponseMaker<MetaStringResponse> responseObserver ) {
        return responseObserver.makeResponse( buildMetaStringResponse( SqlJdbcFunctionCall.getSystemFunctions() ) );
    }


    private Response getSqlTimeDateFunctions( SqlTimeDateFunctionsRequest request, ResponseMaker<MetaStringResponse> responseObserver ) {
        return responseObserver.makeResponse( buildMetaStringResponse( SqlJdbcFunctionCall.getTimeDateFunctions() ) );
    }


    private Response getSqlNumericFunctions( SqlNumericFunctionsRequest request, ResponseMaker<MetaStringResponse> responseObserver ) {
        return responseObserver.makeResponse( buildMetaStringResponse( SqlJdbcFunctionCall.getNumericFunctions() ) );
    }


    private Response getSqlKeywords( SqlKeywordsRequest request, ResponseMaker<MetaStringResponse> responseObserver ) {
        // TODO actually return keywords
        return responseObserver.makeResponse( buildMetaStringResponse( "" ) );
    }


    private Response searchProcedures( ProceduresRequest request, ResponseMaker<ProceduresResponse> responseObserver ) {
        String procedurePattern = request.hasProcedureNamePattern() ? request.getProcedureNamePattern() : null;
        return responseObserver.makeResponse( DbMetaRetriever.getProcedures( request.getLanguage(), procedurePattern ) );
    }


    private Response searchFunctions( FunctionsRequest request, ResponseMaker<FunctionsResponse> responseObserver ) {
        QueryLanguage queryLanguage;
        try {
            queryLanguage = QueryLanguage.from( request.getQueryLanguage() );
        } catch ( GenericRuntimeException e ) {
            throw new PIServiceException( e.getMessage(), "0A000", e );
        }
        FunctionCategory functionCategory;
        try {
            functionCategory = FunctionCategory.valueOf( request.getFunctionCategory() );
        } catch ( IllegalArgumentException e ) {
            throw new PIServiceException( e.getMessage(), "22023", e );
        }
        return responseObserver.makeResponse( DbMetaRetriever.getFunctions( queryLanguage, functionCategory ) );
    }


    private Response executeUnparameterizedStatement( ExecuteUnparameterizedStatementRequest request, ResponseMaker<StatementResponse> responseObserver ) throws IOException {
        PIClient client = getClient();
        PIUnparameterizedStatement statement = client.getStatementManager().createUnparameterizedStatement( request );
        Response mid = responseObserver.makeResponse( PrismUtils.createResult( statement ), false );
        sendOneMessage( mid );
        checkQueryDeadline();
        StatementResult result = statement.execute(
                request.hasFetchSize()
                        ? request.getFetchSize()
                        : PropertyUtils.DEFAULT_FETCH_SIZE
        );
        return responseObserver.makeResponse( PrismUtils.createResult( statement, result ) );
    }


    private Response executeUnparameterizedStatementBatch( ExecuteUnparameterizedStatementBatchRequest request, ResponseMaker<StatementBatchResponse> responseObserver ) throws IOException {
        PIClient client = getClient();
        PIUnparameterizedStatementBatch batch = client.getStatementManager().createUnparameterizedStatementBatch( request.getStatementsList() );
        BatchProgress progress = new BatchProgress( batch.getBatchId() );
        boolean reportsProgress = client.supportsPartialBatchResults();
        Response acknowledgment = responseObserver.makeResponse( PrismUtils.createStatementBatchStatus( batch.getBatchId() ), false );
        try {
            if ( reportsProgress ) {
                // The ID acknowledgment precedes progress, even if validation fails before the first member.
                sendOneMessage( acknowledgment );
            }
            checkQueryDeadline();
            List<Node> parsedStatements = batch.validate();
            if ( !reportsProgress ) {
                sendOneMessage( acknowledgment );
            }
            checkQueryDeadline();
            StatementBatchResponse result = batch.executeBatch( parsedStatements, progress );
            completeQuery();
            return responseObserver.makeResponse( result );
        } catch ( Throwable failure ) {
            PIServiceException cancellation = finishFailedQuery( failure );
            Throwable terminalFailure = cancellation == null ? failure : cancellation;
            try {
                client.getStatementManager().closeStatementOrBatch( batch.getBatchId() );
            } catch ( RuntimeException closeFailure ) {
                terminalFailure.addSuppressed( closeFailure );
            }
            sendBatchProgressOnFailure( client, responseObserver, progress, terminalFailure );
            if ( cancellation != null ) {
                throw cancellation;
            }
            throw failure;
        }
    }


    private Response prepareIndexedStatement( PrepareStatementRequest request, ResponseMaker<PreparedStatementSignature> responseObserver ) {
        PIClient client = getClient();
        PIPreparedIndexedStatement statement = client.getStatementManager().createIndexedPreparedInterfaceStatement( request );
        return responseObserver.makeResponse( PrismUtils.createPreparedStatementSignature( statement ) );
    }


    private Response executeIndexedStatement( ExecuteIndexedStatementRequest request, ResponseMaker<StatementResult> responseObserver ) {
        PIClient client = getClient();
        PIPreparedIndexedStatement statement = client.getStatementManager().getIndexedPreparedStatement( request.getStatementId() );
        int fetchSize = request.hasFetchSize()
                ? request.getFetchSize()
                : PropertyUtils.DEFAULT_FETCH_SIZE;
        return responseObserver.makeResponse( statement.execute( PrismValueDeserializer.deserializeParameterList( request.getParameters().getParametersList() ), statement.getParameterMetas(), fetchSize ) );
    }


    private Response executeIndexedStatementBatch( ExecuteIndexedStatementBatchRequest request, ResponseMaker<StatementBatchResponse> resultObserver ) {
        PIClient client = getClient();
        PIPreparedIndexedStatement statement = client.getStatementManager().getIndexedPreparedStatement( request.getStatementId() );
        if ( request.getParametersCount() == 0 ) {
            return resultObserver.makeResponse( PrismUtils.createStatementBatchStatus( statement.getId(), List.of() ) );
        }
        if ( statement.getGeneratedKeySelection() != null || statement.isSequentialBatchExecution() ) {
            BatchProgress progress = new BatchProgress( statement.getId() );
            try {
                List<List<PolyValue>> bindings = request.getParametersList().stream()
                        .map( binding -> PrismValueDeserializer.deserializeParameterList( binding.getParametersList() ) )
                        .toList();
                StatementBatchResponse result = statement.executeSequentialBatch( bindings, progress );
                completeQuery();
                return resultObserver.makeResponse( result );
            } catch ( Throwable failure ) {
                PIServiceException cancellation = finishFailedQuery( failure );
                sendBatchProgressOnFailure( client, resultObserver, progress, cancellation == null ? failure : cancellation );
                if ( cancellation != null ) {
                    throw cancellation;
                }
                throw failure;
            }
        }
        List<List<PolyValue>> valuesList = PrismValueDeserializer.deserializeParameterLists( request.getParametersList() );
        List<Long> updateCounts = statement.executeBatch( valuesList );
        return resultObserver.makeResponse( PrismUtils.createStatementBatchStatus( statement.getId(), updateCounts ) );
    }


    private void sendBatchProgressOnFailure( PIClient client, ResponseMaker<StatementBatchResponse> observer, BatchProgress progress, Throwable failure ) {
        if ( client.supportsPartialBatchResults() ) {
            // A received empty response means that no member survived, even if legacy clients receive no frame.
            try {
                sendOneMessage( observer.makeResponse( progress.partialResponse(), false ) );
            } catch ( IOException sendFailure ) {
                failure.addSuppressed( sendFailure );
            }
        }
    }


    private Response prepareNamedStatement( PrepareStatementRequest request, ResponseMaker<PreparedStatementSignature> responseObserver ) {
        PIClient client = getClient();
        PIPreparedNamedStatement statement = client.getStatementManager().createNamedPreparedInterfaceStatement( request );
        return responseObserver.makeResponse( PrismUtils.createPreparedStatementSignature( statement ) );
    }


    private Response executeNamedStatement( ExecuteNamedStatementRequest request, ResponseMaker<StatementResult> responseObserver ) {
        PIClient client = getClient();
        PIPreparedNamedStatement statement = client.getStatementManager().getNamedPreparedStatement( request.getStatementId() );
        int fetchSize = request.hasFetchSize()
                ? request.getFetchSize()
                : PropertyUtils.DEFAULT_FETCH_SIZE;
        try {
            return responseObserver.makeResponse( statement.execute( PrismValueDeserializer.deserilaizeParameterMap( request.getParameters().getParametersMap() ), fetchSize ) );
        } catch ( Exception e ) {
            throw new GenericRuntimeException( e );
        }
    }


    private Response fetchResult( FetchRequest request, ResponseMaker<Frame> responseObserver ) {
        PIClient client = getClient();
        PIStatement statement = client.getStatementManager().getStatement( request.getStatementId() );
        int fetchSize = request.hasFetchSize()
                ? request.getFetchSize()
                : PropertyUtils.DEFAULT_FETCH_SIZE;
        Frame frame = StatementProcessor.fetch( statement, fetchSize );
        return responseObserver.makeResponse( frame );
    }


    private Response commitTransaction( CommitRequest request, ResponseMaker<CommitResponse> responseStreamObserver ) {
        PIClient client = getClient();
        client.commitCurrentTransaction();
        return responseStreamObserver.makeResponse( CommitResponse.newBuilder().build() );
    }


    private Response rollbackTransaction( RollbackRequest request, ResponseMaker<RollbackResponse> responseStreamObserver ) {
        PIClient client = getClient();
        client.rollbackCurrentTransaction( null );
        return responseStreamObserver.makeResponse( RollbackResponse.newBuilder().build() );
    }


    private Response closeStatement( CloseStatementRequest request, ResponseMaker<CloseStatementResponse> responseObserver ) {
        PIClient client = getClient();
        client.getStatementManager().closeStatementOrBatch( request.getStatementId() );
        return responseObserver.makeResponse( CloseStatementResponse.newBuilder().build() );
    }


    private Response closeResult( CloseResultRequest request, ResponseMaker<CloseResultResponse> responseObserver ) {
        PIClient client = getClient();
        PIStatement statement = client.getStatementManager().getStatement( request.getStatementId() );
        statement.closeResultsAndCommitIfAuto();
        return responseObserver.makeResponse( CloseResultResponse.newBuilder().build() );
    }


    private Response updateConnectionProperties( ConnectionPropertiesUpdateRequest request, ResponseMaker<ConnectionPropertiesUpdateResponse> responseObserver ) {
        PIClient client = getClient();
        ConnectionProperties properties = request.getConnectionProperties();
        boolean changesAutocommit = properties.hasIsAutoCommit() && properties.getIsAutoCommit() != client.isAutoCommit();
        if ( changesAutocommit && client.getStatementManager().hasOpenResult( true ) ) {
            throw new PIServiceException( "Close or finish the open Cypher result before changing autocommit mode", "25001" );
        }
        if ( changesAutocommit && client.hasActiveIsolatedReadTransactions() ) {
            throw new PIServiceException( "Close or finish the open results before changing autocommit mode", "25001" );
        }
        if ( properties.hasIsAutoCommit() ) {
            client.setAutoCommit( properties.getIsAutoCommit() );
        }
        if ( properties.hasNamespaceName() ) {
            String namespaceName = properties.getNamespaceName();
            Optional<LogicalNamespace> optionalNamespace = Catalog.snapshot().getNamespace( namespaceName );
            if ( optionalNamespace.isEmpty() ) {
                throw new PIServiceException( "Getting namespace " + namespaceName + " failed.", "3F000" );
            }
            client.setNamespace( optionalNamespace.get() );
        }
        return responseObserver.makeResponse( ConnectionPropertiesUpdateResponse.newBuilder().build() );
    }


    private Response getClientInfoProperties( ClientInfoPropertiesRequest request, ResponseMaker<ClientInfoProperties> responseObserver ) {
        PIClient client = getClient();
        ClientInfoProperties.Builder responseBuilder = ClientInfoProperties.newBuilder();
        PIClientInfoProperties PIClientInfoProperties = client.getPIClientInfoProperties();
        PIClientInfoProperties.stringPropertyNames().forEach( s -> responseBuilder.putProperties( s, PIClientInfoProperties.getProperty( s ) ) );
        if ( client.supportsClientInfoRemoval() ) {
            // An empty control value advertises removal support without changing the Prism map format.
            responseBuilder.putProperties( PIClientInfoProperties.REMOVE_CLIENT_INFO_PROPERTY, "" );
        }
        return responseObserver.makeResponse( responseBuilder.build() );
    }


    private Response setClientInfoProperties( ClientInfoProperties properties, ResponseMaker<ClientInfoPropertiesResponse> reponseObserver ) {
        PIClient client = getClient();
        String format = properties.getPropertiesMap().get( PIClientInfoProperties.CYPHER_RESULT_FORMAT );
        if ( format != null && !PIClientInfoProperties.AUTO_FORMAT.equals( format ) ) {
            if ( !PIClientInfoProperties.RELATIONAL_FORMAT.equals( format ) ) {
                throw new PIServiceException( "CypherResultFormat must be 'auto' or 'relational'", "22023" );
            }
            if ( !client.supportsGraphValues() ) {
                throw new PIServiceException( "Relational Cypher results require Prism 2.3 or later", "0A000" );
            }
        }
        properties.getPropertiesMap().forEach( ( key, value ) -> {
            if ( PIClientInfoProperties.PARTIAL_BATCH_RESULTS.equals( key ) ) {
                client.setPartialBatchResults( "true".equals( value ) );
            } else if ( PIClientInfoProperties.TRANSACTION_BOUNDARY_EVENTS.equals( key ) ) {
                client.setTransactionBoundaryEvents( "true".equals( value ) );
            } else if ( PIClientInfoProperties.REMOVE_CLIENT_INFO_PROPERTY.equals( key ) ) {
                if ( client.supportsClientInfoRemoval() && !value.isEmpty() ) {
                    client.getPIClientInfoProperties().remove( value );
                }
            } else {
                client.getPIClientInfoProperties().setProperty( key, value );
            }
        } );
        return reponseObserver.makeResponse( ClientInfoPropertiesResponse.newBuilder().build() );
    }


    private PIClient getClient() throws PIServiceException {
        if ( uuid == null ) {
            throw new PIServiceException( "Must authenticate first", "28000" );
        }
        return clientManager.getClient( uuid );
    }


    private static boolean checkApiVersion( ConnectionRequest connectionRequest ) {
        return connectionRequest.getMajorApiVersion() == VersionUtils.getMAJOR_API_VERSION();
    }

}

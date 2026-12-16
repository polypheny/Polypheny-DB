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

package org.polypheny.db.prisminterface;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.channels.SelectableChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import org.junit.jupiter.api.Test;
import org.polypheny.db.iface.AuthenticationException;
import org.polypheny.db.prisminterface.transport.Transport;
import org.polypheny.db.prisminterface.transport.Transport.ReceivedFrame;
import org.polypheny.db.prisminterface.utils.VersionUtils;
import org.polypheny.prism.ConnectionRequest;
import org.polypheny.prism.ErrorResponse;
import org.polypheny.prism.Request;
import org.polypheny.prism.Response;

/**
 * Runs a connection request through the first-message handler with a recording transport.
 */
class PrismFirstMessageTest {

    private static final String MARKER = "internal-diagnostic-4b19";
    private static final long REQUEST_ID = 7;


    @Test
    void unexpectedFailureKeepsDetailsOutOfTheReply() throws Exception {
        ClientManager clientManager = mock( ClientManager.class );
        when( clientManager.registerConnection( any(), any() ) ).thenThrow( new IllegalStateException( "login setup broke at " + MARKER ) );

        List<Response> sent = connect( clientManager, connectionRequest( VersionUtils.getMAJOR_API_VERSION() ) );

        assertEquals( 1, sent.size() );
        Response reply = sent.get( 0 );
        assertEquals( REQUEST_ID, reply.getId() );
        assertTrue( reply.getLast() );
        ErrorResponse error = reply.getErrorResponse();
        assertEquals( PIService.UNEXPECTED_CONNECTION_FAILURE, error.getMessage() );
        assertEquals( PIService.UNEXPECTED_CONNECTION_FAILURE, error.getDetails().getMessage() );
        assertEquals( "XX000", error.getDetails().getState() );
        assertFalse( reply.toString().contains( MARKER ) );
    }


    @Test
    void invalidCredentialsKeepTheirMessage() throws Exception {
        ClientManager clientManager = mock( ClientManager.class );
        when( clientManager.registerConnection( any(), any() ) ).thenThrow( new AuthenticationException( "Authentication failed" ) );

        List<Response> sent = connect( clientManager, connectionRequest( VersionUtils.getMAJOR_API_VERSION() ) );

        assertEquals( 1, sent.size() );
        ErrorResponse error = sent.get( 0 ).getErrorResponse();
        assertEquals( REQUEST_ID, sent.get( 0 ).getId() );
        assertEquals( "Authentication failed", error.getMessage() );
        assertEquals( "28000", error.getDetails().getState() );
    }


    @Test
    void incompatibleVersionStillGetsAConnectionResponse() throws Exception {
        ClientManager clientManager = mock( ClientManager.class );

        List<Response> sent = connect( clientManager, connectionRequest( VersionUtils.getMAJOR_API_VERSION() + 1 ) );

        assertEquals( 1, sent.size() );
        Response reply = sent.get( 0 );
        assertEquals( REQUEST_ID, reply.getId() );
        assertTrue( reply.hasConnectionResponse() );
        assertFalse( reply.getConnectionResponse().getIsCompatible() );
        assertEquals( VersionUtils.getMAJOR_API_VERSION(), reply.getConnectionResponse().getMajorApiVersion() );
        verify( clientManager, never() ).registerConnection( any(), any() );
    }


    private static Request connectionRequest( int majorApiVersion ) {
        return Request.newBuilder()
                .setId( REQUEST_ID )
                .setConnectionRequest( ConnectionRequest.newBuilder()
                        .setMajorApiVersion( majorApiVersion )
                        .setMinorApiVersion( VersionUtils.getMINOR_API_VERSION() )
                        .setUsername( "pa" )
                        .setPassword( "" ) )
                .build();
    }


    private static List<Response> connect( ClientManager clientManager, Request request ) throws IOException {
        BlockingQueue<Optional<ReceivedFrame>> frames = new LinkedBlockingQueue<>();
        frames.add( Optional.of( new ReceivedFrame( request.toByteArray(), System.nanoTime() ) ) );
        frames.add( Optional.empty() ); // the client goes away after the reply

        RecordingTransport transport = new RecordingTransport();
        PIRequestReader reader = mock( PIRequestReader.class );
        when( reader.addConnection( transport, 1 ) ).thenReturn( frames );

        PIService.acceptConnection( transport, 1, clientManager, reader );

        assertTrue( transport.closed );
        return transport.sent;
    }


    private static final class RecordingTransport implements Transport {

        private final List<Response> sent = new ArrayList<>();
        private boolean closed = false;


        @Override
        public Optional<String> getPeer() {
            return Optional.of( "test" );
        }


        @Override
        public void sendMessage( byte[] msg ) throws IOException {
            sent.add( Response.parseFrom( msg ) );
        }


        @Override
        public Optional<ReceivedFrame> tryReceiveMessage() {
            return Optional.empty();
        }


        @Override
        public SelectableChannel getChannel() {
            return null;
        }


        @Override
        public void close() {
            closed = true;
        }

    }

}

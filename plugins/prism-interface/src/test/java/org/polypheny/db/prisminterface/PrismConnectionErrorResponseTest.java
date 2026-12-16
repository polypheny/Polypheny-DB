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

import java.util.List;
import org.junit.jupiter.api.Test;
import org.polypheny.db.iface.AuthenticationException;
import org.polypheny.prism.ErrorResponse;
import org.polypheny.prism.Response;

/**
 * Replies to a failed connection request must not reveal internal details before the client has authenticated.
 */
class PrismConnectionErrorResponseTest {

    private static final String MARKER = "internal-diagnostic-7f3c";


    @Test
    void unexpectedFailureGetsNeutralMessage() {
        List<Throwable> failures = List.of(
                new IllegalStateException( "setup broke at " + MARKER ),
                new RuntimeException( "outer", new IllegalArgumentException( MARKER ) ),
                new AssertionError( MARKER ),
                new NullPointerException() );
        for ( Throwable failure : failures ) {
            ErrorResponse error = connectionError( failure );
            assertEquals( PIService.UNEXPECTED_CONNECTION_FAILURE, error.getMessage(), failure.toString() );
            assertEquals( PIService.UNEXPECTED_CONNECTION_FAILURE, error.getDetails().getMessage(), failure.toString() );
            assertEquals( "XX000", error.getDetails().getState(), failure.toString() );
            assertFalse( error.toString().contains( MARKER ), failure.toString() );
            assertFalse( error.getDetails().hasErrorCode(), failure.toString() );
        }
    }


    @Test
    void authenticationFailureKeepsItsMessage() {
        ErrorResponse error = connectionError( new AuthenticationException( "Authentication failed" ) );
        assertEquals( "Authentication failed", error.getMessage() );
        assertEquals( "Authentication failed", error.getDetails().getMessage() );
        assertEquals( "28000", error.getDetails().getState() );
    }


    @Test
    void protocolFailureKeepsItsMessageAndState() {
        ErrorResponse error = connectionError( new PIServiceException( "Can only connect once per session", "08P01" ) );
        assertEquals( "Can only connect once per session", error.getMessage() );
        assertEquals( "08P01", error.getDetails().getState() );
    }


    private static ErrorResponse connectionError( Throwable failure ) {
        Response response = PIService.createConnectionErrorResponse( 42, failure );
        assertEquals( 42, response.getId() );
        assertTrue( response.getLast() );
        assertTrue( response.hasErrorResponse() );
        return response.getErrorResponse();
    }

}

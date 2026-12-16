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

package org.polypheny.db.webui.models.mapping;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.exceptions.MappingValidationException;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.webui.models.requests.MappingRequest.DocumentUpdateRequest;

class MappingValueConverterTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void roundTripsScalarsWithoutExposingBackendSerialization() throws Exception {
        for ( String json : List.of( "\"\"", "\"null\"", "\"CRM\\n\\\"\"", "0", "false", "null", "42.5", "2147483648", "9223372036854775808" ) ) {
            var node = mapper.readTree( json );
            var value = MappingValueConverter.toPolyValue( node, "value" );
            assertEquals( node, MappingValueConverter.toJsonValue( value ), json );
        }
    }

    @Test
    void preservesTheDifferenceBetweenOmittedAndExplicitNullValues() throws Exception {
        assertNull( MappingValueConverter.toPolyValue( null, "value" ) );
        assertNull( MappingValueConverter.toPolyValue( MissingNode.getInstance(), "value" ) );
        assertNull( MappingValueConverter.toJsonValue( null ) );
        assertEquals( PolyNull.NULL, MappingValueConverter.toPolyValue( mapper.readTree( "null" ), "value" ) );
        assertTrue( MappingValueConverter.toJsonValue( PolyNull.NULL ).isNull() );
        for ( String member : List.of( "", ",\"defaultValue\":null" ) ) {
            var request = mapper.readValue( """
                    {"adapterId":1,"mappingId":2,"expectedRevision":"revision","mappingName":"Customers","logicalCollectionName":"customers",
                     "documentRules":{"mode":"SELECTED_FIELDS","fields":[{"type":"DOCUMENT_COPY_FIELD","sourcePath":["source"],"targetPath":["target"]%s}]}}
                    """.formatted( member ), DocumentUpdateRequest.class );
            var rules = request.toCommand().documentRules();
            var value = rules.fields().get( 0 ).defaultValue();
            if ( member.isEmpty() ) {
                assertNull( value );
            } else {
                assertEquals( PolyNull.NULL, value );
            }
            var response = mapper.valueToTree( MappingModel.DocumentRules.from( rules ) );
            assertEquals( !member.isEmpty(), response.at( "/fields/0" ).has( "defaultValue" ) );
        }
    }

    @Test
    void reportsMalformedValuesAtTheirRequestField() throws Exception {
        String key = "rules.1.defaultValue";
        for ( var node : List.of( mapper.readTree( "{}" ), mapper.readTree( "[]" ), DoubleNode.valueOf( Double.NaN ), DoubleNode.valueOf( Double.POSITIVE_INFINITY ) ) ) {
            var failure = assertThrows( MappingValidationException.class, () -> MappingValueConverter.toPolyValue( node, key ) );
            assertTrue( failure.fieldErrors.containsKey( key ) );
        }
    }

    @Test
    void relationalNumberNormalizationRemainsInTheNativeCommand() throws Exception {
        for ( String json : List.of( "42", "42.0", "42.000" ) ) {
            var dto = new MappingModel.ConstantColumn( null, "amount", mapper.readTree( json ) );
            var command = dto.toCommand( "constants.0" );
            assertEquals( PolyType.INTEGER, command.type() );
            var restored = MappingModel.ConstantColumn.from( command ).toCommand( "constants.0" );
            assertEquals( command, restored );
        }
    }
}

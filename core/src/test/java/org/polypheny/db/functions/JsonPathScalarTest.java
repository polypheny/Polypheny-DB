package org.polypheny.db.functions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;

class JsonPathScalarTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }

    @Test
    void preserveScalarTypesAndPathMode() {
        PolyValue doc = PolyValue.fromJson( "{\"id\":\"00042\",\"text\":\"true\",\"amount\":23,\"flag\":true}" );
        assertEquals( "00042", lookup( doc, "strict $.id" ).pathReturned.asString().value );
        assertEquals( "true", lookup( doc, "lax $.text" ).pathReturned.asString().value );
        assertEquals( 23, lookup( doc, "lax $.amount" ).pathReturned.asNumber().intValue() );
        assertEquals( Boolean.TRUE, lookup( doc, "strict $.flag" ).pathReturned.asBoolean().value );
        assertNull( lookup( doc, "lax $.missing" ).exc );
        assertNotNull( lookup( doc, "strict $.missing" ).exc );
    }

    private PathContext lookup( PolyValue doc, String path ) {
        return Functions.jsonApiCommonSyntax( doc, PolyString.of( path ) );
    }
}

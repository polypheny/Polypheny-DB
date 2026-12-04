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

package org.polypheny.db.type;

import com.drew.lang.Charsets;
import io.activej.codegen.ClassGenerator;
import io.activej.codegen.ClassKey;
import io.activej.codegen.DefiningClassLoader;
import io.activej.serializer.BinaryInput;
import io.activej.serializer.BinaryOutput;
import io.activej.serializer.BinarySerializer;
import io.activej.serializer.CompatibilityLevel;
import io.activej.serializer.CorruptedDataException;
import io.activej.serializer.SerializerFactory;
import io.activej.serializer.def.SimpleSerializerDef;
import java.nio.charset.Charset;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.plugins.PolyPluginManager;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.util.Util;

public interface PolySerializable {


    DefiningClassLoader CLASS_LOADER = DefiningClassLoader.create( PolyPluginManager.getMainClassLoader() == null ? PolySerializable.class.getClassLoader() : PolyPluginManager.getMainClassLoader() );

    // activej serializer requires this charset
    Charset SERIALIZAION_CHARSET = Charsets.ISO_8859_1;

    static <C extends Class<T>, T> BinarySerializer<T> buildSerializer( C clazz ) {
        Supplier<ClassGenerator<BinarySerializer<T>>> generator = () -> SerializerFactory.builder()
                .with( AtomicLong.class, ctx -> new AtomicLongSerializer() ).build().toClassGenerator( clazz );
        if ( clazz.getClassLoader() != PolySerializable.class.getClassLoader() ) {
            // The long-lived core loader must not retain plugin classes as cache keys.
            return generator.get().generateClassAndCreateInstance( CLASS_LOADER );
        }
        ClassKey<BinarySerializer<T>> key = ClassKey.of( BinarySerializer.class, PolySerializable.class, clazz );
        return CLASS_LOADER.ensureClassAndCreateInstance( key, generator );
    }

    int BUFFER_SIZE = RuntimeConfig.SERIALIZATION_BUFFER_SIZE.getInteger();
    Charset CHARSET = Util.getDefaultCharset();


    <T extends PolySerializable> BinarySerializer<T> getSerializer();

    default String serialize() {
        return serialize( getSerializer(), this );
    }

    static <T> String serialize( BinarySerializer<T> serializer, T item ) {
        int capacity = item instanceof PolyValue value ? value.serializationBufferSize( serializer ) : BUFFER_SIZE;
        byte[] buffer = new byte[capacity];
        int i = serializer.encode( buffer, 0, item );
        return new String( buffer, 0, i, SERIALIZAION_CHARSET );
    }


    static <T extends PolySerializable> T deserialize( String serialized, Class<T> clazz ) {
        try {
            return PolySerializable.deserialize( serialized.getBytes( SERIALIZAION_CHARSET ), clazz );
        } catch ( Throwable throwable ) {
            throw new GenericRuntimeException( throwable.getMessage() );
        }
    }

    static <T extends PolySerializable> T deserialize( String serialized, BinarySerializer<T> serializer ) {
        try {
            return serializer.decode( serialized.getBytes( SERIALIZAION_CHARSET ), 0 );
        } catch ( Throwable throwable ) {
            throw new GenericRuntimeException( throwable.getMessage() );
        }
    }

    static <T extends PolySerializable> T deserialize( byte[] serialized, Class<T> clazz ) {
        return clazz.cast( buildSerializer( clazz ).decode( serialized, 0 ) );
    }


    PolySerializable copy();

    class AtomicLongSerializer extends SimpleSerializerDef<AtomicLong> {

        @Override
        protected BinarySerializer<AtomicLong> createSerializer( int version, CompatibilityLevel compatibilityLevel ) {
            return new BinarySerializer<>() {
                @Override
                public void encode( BinaryOutput out, AtomicLong item ) {
                    out.writeVarLong( item.get() );
                }


                @Override
                public AtomicLong decode( BinaryInput in ) throws CorruptedDataException {
                    return new AtomicLong( in.readVarLong() );
                }
            };
        }

    }

}

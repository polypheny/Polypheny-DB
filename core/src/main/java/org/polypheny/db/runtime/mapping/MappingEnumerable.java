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

package org.polypheny.db.runtime.mapping;

import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.polypheny.db.type.entity.PolyValue;

/**
 * Retains a lazily evaluated mapping projection until its enumerator advances.
 */
public final class MappingEnumerable extends AbstractEnumerable<PolyValue[]> {

    private final Enumerable<PolyValue[]> source;


    public MappingEnumerable( Enumerable<PolyValue[]> source ) {
        this.source = source;
    }


    @Override
    public Enumerator<PolyValue[]> enumerator() {
        var delegate = source.enumerator();
        return new Enumerator<>() {
            private PolyValue[] cachedRow;
            private boolean calculated;


            @Override
            public PolyValue[] current() {
                if ( !calculated ) {
                    cachedRow = delegate.current();
                    calculated = true;
                }
                return cachedRow;
            }


            @Override
            public boolean moveNext() {
                clearCurrent();
                return delegate.moveNext();
            }


            @Override
            public void reset() {
                clearCurrent();
                delegate.reset();
            }


            @Override
            public void close() {
                clearCurrent();
                delegate.close();
            }


            private void clearCurrent() {
                cachedRow = null;
                calculated = false;
            }
        };
    }

}

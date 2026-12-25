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

package org.polypheny.db.catalog.entity.mapping.rules;

import java.util.List;
import org.polypheny.db.type.entity.PolyValue;

/**
 * Reads shared fields without making callers depend on individual rule implementations.
 * Absent fields return null, an empty path, or false. Rule eligibility is validated by callers.
 */
public final class RuleFieldsAccessor {

    private RuleFieldsAccessor() {
    }


    public static List<String> getTargetPath( MappingRule rule ) {
        if ( rule instanceof DocumentFieldMappingRule field ) {
            return field.targetPath();
        }
        if ( rule instanceof RelToDocumentColumnMappingRule column ) {
            return column.targetPath();
        }
        return List.of();
    }


    public static Long getTargetLogicalColumnId( MappingRule rule ) {
        return rule instanceof RelColumnMappingRule column ? column.targetLogicalColumnId() : null;
    }


    public static PolyValue getDefaultValue( MappingRule rule ) {
        if ( rule instanceof RelCopyColumnMappingRule copy ) {
            return copy.defaultValue();
        }
        if ( rule instanceof RelConvertColumnMappingRule convert ) {
            return convert.defaultValue();
        }
        if ( rule instanceof DocumentCopyFieldMappingRule copy ) {
            return copy.defaultValue();
        }
        if ( rule instanceof DocumentConvertFieldMappingRule convert ) {
            return convert.defaultValue();
        }
        if ( rule instanceof RelToDocumentConvertColumnMappingRule convert ) {
            return convert.defaultValue();
        }
        if ( rule instanceof RelToDocumentCopyColumnMappingRule copy ) {
            return copy.defaultValue();
        }
        return null;
    }


    public static boolean isErrorAsDefault( MappingRule rule ) {
        if ( rule instanceof RelCopyColumnMappingRule copy ) {
            return copy.errorAsDefault();
        }
        if ( rule instanceof RelConvertColumnMappingRule convert ) {
            return convert.errorAsDefault();
        }
        if ( rule instanceof DocumentConvertFieldMappingRule convert ) {
            return convert.errorAsDefault();
        }
        if ( rule instanceof RelToDocumentConvertColumnMappingRule convert ) {
            return convert.errorAsDefault();
        }
        return false;
    }

}

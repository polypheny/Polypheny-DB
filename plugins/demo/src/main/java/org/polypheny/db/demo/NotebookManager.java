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

package org.polypheny.db.demo;

import lombok.extern.slf4j.Slf4j;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;

@Slf4j
public class NotebookManager {
    private final static String CROSS_MODAL_NOTEBOOK = "cross_modal.ipynb";
    private final static String MODAL_NOTEBOOK = "modal.ipynb";

    public static void createNotebooks() {
        createNotebook( CROSS_MODAL_NOTEBOOK );
        createNotebook( MODAL_NOTEBOOK );
    }

    private static void createNotebook(String notebook) {
        File notebookFile = PolyphenyHomeDirManager.getInstance().registerNewFile( String.format( "data/jupyter/notebooks/%s", notebook ) );

        // Demo notebook lives in the root of the resource folder of the demo plugin.
        // We copy this to the jupyter directory in the .polypheny directory
        try ( InputStream inputStream = DemoPlugin.class.getResourceAsStream( String.format( "/%s", notebook ) ) ) {
            if (inputStream == null) {
                throw new FileNotFoundException( String.format( "Unable to find file /%s", notebook ) );
            }
            Files.copy(inputStream, notebookFile.toPath(), StandardCopyOption.REPLACE_EXISTING );
        }
        catch ( IOException E ) {
            log.error( E.getMessage() );
        }
    }
}

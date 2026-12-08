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
    private final static String MODAL_PATH = "data/jupyter/notebooks/modal";
    private final static String CROSS_MODAL_PATH = "data/jupyter/notebooks/cross_modal";
    private final static String CROSS_MODAL_JOIN_PATH = "data/jupyter/notebooks/cross_modal_joins";

    private final static String RELATIONAL_MODAL_NOTEBOOK = "relational.ipynb";
    private final static String DOCUMENT_MODAL_NOTEBOOK = "document.ipynb";
    private final static String GRAPH_MODAL_NOTEBOOK = "graph.ipynb";

    private final static String CROSS_MODAL_NOTEBOOK = "cross_modal.ipynb";

    private final static String CROSS_MODAL_JOINS_NOTEBOOK = "cross_modal_joins.ipynb";

    public static void createNotebooks() {
        PolyphenyHomeDirManager.getInstance().registerNewFolder( MODAL_PATH );
        PolyphenyHomeDirManager.getInstance().registerNewFolder( CROSS_MODAL_PATH );
        PolyphenyHomeDirManager.getInstance().registerNewFolder( CROSS_MODAL_JOIN_PATH );

        createNotebook( RELATIONAL_MODAL_NOTEBOOK, MODAL_PATH );
        createNotebook( DOCUMENT_MODAL_NOTEBOOK, MODAL_PATH);
        createNotebook( GRAPH_MODAL_NOTEBOOK, MODAL_PATH );
        createNotebook( CROSS_MODAL_NOTEBOOK, CROSS_MODAL_PATH );
        createNotebook( CROSS_MODAL_JOINS_NOTEBOOK, CROSS_MODAL_JOIN_PATH );
    }

    private static void createNotebook(String name, String destination) {

        File notebookFile = PolyphenyHomeDirManager.getInstance().registerNewFile( String.format( "%s/%s", destination, name ) );

        // Demo notebook lives in the root of the resource folder of the demo plugin.
        // We copy this to the jupyter directory in the .polypheny directory
        try ( InputStream inputStream = DemoPlugin.class.getResourceAsStream( String.format( "/%s", name ) ) ) {
            if (inputStream == null) {
                throw new FileNotFoundException( String.format( "Unable to find file /%s", name ) );
            }
            Files.copy(inputStream, notebookFile.toPath(), StandardCopyOption.REPLACE_EXISTING );
        }
        catch ( IOException E ) {
            log.error( E.getMessage() );
        }
    }
}

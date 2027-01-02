/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.amber.operator.metadata;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Properties;

/**
 * An operator's version: a SHA-256 of its package's source, computed at build time by
 * project/OperatorVersions.scala into operator-versions.properties on the classpath.
 * Needs no git at runtime.
 */
public class OPVersion {
    private static final String UNKNOWN = "N/A";
    private static final Properties VERSIONS = load();

    private static Properties load() {
        Properties versions = new Properties();
        try (InputStream in = OPVersion.class.getResourceAsStream("operator-versions.properties")) {
            if (in != null) {
                versions.load(new InputStreamReader(in, StandardCharsets.UTF_8));
            }
        } catch (IOException e) {
            // Unreadable resource: every lookup answers UNKNOWN, as for a missing one.
        }
        return versions;
    }

    /** The version of the operator package {@code packageName}, or "N/A" if there is none. */
    public static String getVersion(String packageName) {
        if (packageName == null) {
            return UNKNOWN;
        }
        return VERSIONS.getProperty(packageName, UNKNOWN);
    }
}

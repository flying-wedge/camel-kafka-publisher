/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.example.camelkafka.unit;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Prevents configuration drift between the application profiles and the
 * documented environment surface.
 */
@DisplayName("Unit Tests - configuration documentation")
class ConfigurationDocumentationTest {

    private static final Pattern ENVIRONMENT_VARIABLE =
            Pattern.compile("\\$\\{([A-Z][A-Z0-9_]+)");

    @Test
    @DisplayName("Every environment variable in a profile is documented in .env.example")
    void environmentVariablesAreDocumented() throws IOException {
        Set<String> variables = new TreeSet<>();
        try (Stream<Path> profiles = Files.list(Path.of("src/main/resources"))) {
            profiles.filter(path -> path.getFileName().toString().matches("application.*\\.yml"))
                    .forEach(path -> collect(path, variables));
        }

        String documented = Files.readString(Path.of(".env.example"));
        List<String> missing = variables.stream()
                .filter(variable -> !Pattern.compile("(?m)^\\s*#?\\s*" + variable + "=")
                        .matcher(documented).find())
                .toList();

        assertThat(missing)
                .as("undocumented environment variables in .env.example")
                .isEmpty();
    }

    private static void collect(Path profile, Set<String> variables) {
        try {
            Matcher matcher = ENVIRONMENT_VARIABLE.matcher(Files.readString(profile));
            while (matcher.find()) {
                variables.add(matcher.group(1));
            }
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }
}

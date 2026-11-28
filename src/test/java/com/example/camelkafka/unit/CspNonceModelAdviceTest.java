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

import com.example.camelkafka.controller.CspNonceModelAdvice;
import com.example.camelkafka.observability.CspNonceFilter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - CspNonceModelAdvice")
class CspNonceModelAdviceTest {

    private final CspNonceModelAdvice advice = new CspNonceModelAdvice();

    @Test
    @DisplayName("Exposes the request nonce to the view model")
    void exposesNonce() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setAttribute(CspNonceFilter.NONCE_ATTRIBUTE, "nonce-value");

        assertThat(advice.cspNonce(request)).isEqualTo("nonce-value");
    }

    @Test
    @DisplayName("Falls back to an empty nonce when the filter did not run")
    void fallsBackWhenMissing() {
        assertThat(advice.cspNonce(new MockHttpServletRequest())).isEmpty();
    }
}

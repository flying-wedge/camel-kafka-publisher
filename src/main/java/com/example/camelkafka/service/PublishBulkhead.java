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

package com.example.camelkafka.service;

import com.example.camelkafka.config.PublishingProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Bounds the number of concurrent synchronous Kafka publications.
 *
 * <p>The semaphore protects the request thread pool and the Kafka client from
 * being overwhelmed during a broker slowdown. Callers fail fast when no permit
 * is available instead of queueing behind a 120-second delivery timeout.</p>
 */
@Component
public class PublishBulkhead {

    private static final Logger LOG = LoggerFactory.getLogger(PublishBulkhead.class);

    private final Semaphore permits;
    private final long waitMs;

    /**
     * Creates the bulkhead.
     *
     * @param properties concurrency limit and permit wait time
     */
    public PublishBulkhead(PublishingProperties properties) {
        this.permits = new Semaphore(properties.getMaxConcurrentPublishes(), true);
        this.waitMs = properties.getBulkheadWaitMs();
    }

    /**
     * Attempts to acquire a publish permit.
     *
     * @return {@code true} when the caller may publish and must release the permit
     */
    public boolean tryAcquire() {
        try {
            boolean acquired = waitMs > 0
                    ? permits.tryAcquire(waitMs, TimeUnit.MILLISECONDS)
                    : permits.tryAcquire();
            if (!acquired) {
                LOG.debug("publish_bulkhead_rejected availablePermits={}", permits.availablePermits());
            }
            return acquired;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * Releases a publish permit.
     */
    public void release() {
        permits.release();
    }

    /**
     * Returns the number of available permits.
     *
     * @return available permits
     */
    public int availablePermits() {
        return permits.availablePermits();
    }
}

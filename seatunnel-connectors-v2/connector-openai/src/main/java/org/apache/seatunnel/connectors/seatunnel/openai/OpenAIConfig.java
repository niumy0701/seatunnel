/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.openai;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;

import lombok.Getter;

/** Strongly-typed view of the source options with cross-option validation. */
@Getter
class OpenAIConfig {
    private final String apiKey;
    private final OpenAIResource resource;
    private final String purpose;
    private final int pageSize;
    private final String order;
    private final int maxRecords;
    private final int timeout;
    private final int retries;
    private final String baseUrl;
    private final CatalogTable table;

    OpenAIConfig(ReadonlyConfig config) {
        this.apiKey = config.get(OpenAISourceOptions.API_KEY);
        if (apiKey == null || apiKey.trim().isEmpty()) {
            throw new IllegalArgumentException("api_key is required for the OpenAI source");
        }
        String resourceName = config.get(OpenAISourceOptions.RESOURCE);
        if (resourceName == null) {
            throw new IllegalArgumentException(
                    "resource is required: one of "
                            + String.join(", ", OpenAISourceOptions.RESOURCE_NAMES));
        }
        this.resource = OpenAIResource.of(resourceName);
        this.purpose = config.get(OpenAISourceOptions.PURPOSE);
        if (purpose != null && resource != OpenAIResource.FILES) {
            throw new IllegalArgumentException(
                    "purpose is only accepted for resource = files, not " + resource.getName());
        }
        Integer pageSizeValue = config.get(OpenAISourceOptions.PAGE_SIZE);
        this.pageSize = clamp(pageSizeValue == null ? 100 : pageSizeValue, 1, 100);
        String orderValue = config.get(OpenAISourceOptions.ORDER);
        if (orderValue == null || !OpenAISourceOptions.ORDERS.contains(orderValue)) {
            throw new IllegalArgumentException(
                    "order must be one of "
                            + String.join(", ", OpenAISourceOptions.ORDERS)
                            + ", got: "
                            + orderValue);
        }
        this.order = orderValue;
        this.maxRecords =
                config.getOptional(OpenAISourceOptions.MAX_RECORDS).isPresent()
                        ? range(
                                config.get(OpenAISourceOptions.MAX_RECORDS),
                                1,
                                Integer.MAX_VALUE,
                                "max_records")
                        : Integer.MAX_VALUE;
        Integer timeoutValue = config.get(OpenAISourceOptions.TIMEOUT);
        this.timeout = clamp(timeoutValue == null ? 10000 : timeoutValue, 100, 120000);
        Integer retriesValue = config.get(OpenAISourceOptions.RETRIES);
        this.retries = clamp(retriesValue == null ? 3 : retriesValue, 0, 10);
        this.baseUrl = trimTrailingSlash(config.get(OpenAISourceOptions.BASE_URL));
        if (baseUrl == null || baseUrl.isEmpty()) {
            throw new IllegalArgumentException("base_url must not be empty");
        }
        this.table = resource.fixedCatalogTable();
    }

    private static int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }

    private static int range(int value, int min, int max, String name) {
        if (value < min || value > max) {
            throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
        }
        return value;
    }

    private static String trimTrailingSlash(String url) {
        if (url == null) {
            return null;
        }
        String trimmed = url.trim();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }
}

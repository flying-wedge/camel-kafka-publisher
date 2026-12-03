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

package com.example.camelkafka.controller;

import com.example.camelkafka.api.MdcKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.ErrorResponse;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Provides RFC 7807 Problem Details for request failures that are not already
 * represented by a domain response.
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    /** Problem detail property carrying field validation errors. */
    public static final String PROPERTY_ERRORS = "errors";

    /** Problem detail property carrying the correlation identifier on a 500. */
    public static final String PROPERTY_CORRELATION_ID = "correlationId";

    private static final Logger LOG = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    /** Fixed client-safe details for common statuses. */
    private static final Map<Integer, String> SAFE_STATUS_DETAILS = Map.ofEntries(
            Map.entry(400, "Bad request"),
            Map.entry(401, "Unauthorized"),
            Map.entry(403, "Forbidden"),
            Map.entry(404, "Resource not found"),
            Map.entry(405, "Method not allowed"),
            Map.entry(409, "Conflict"),
            Map.entry(413, "Payload too large"),
            Map.entry(415, "Unsupported media type"),
            Map.entry(429, "Too many requests"),
            Map.entry(503, "Service unavailable"));

    /**
     * Creates the exception handler.
     */
    public GlobalExceptionHandler() {
        // Spring instantiates this advice.
    }

    /**
     * Handles bean-validation failures.
     *
     * @param ex validation exception
     * @return 400 Problem Details with field errors
     */
    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ProblemDetail> handleValidation(MethodArgumentNotValidException ex) {
        Map<String, String> errors = new LinkedHashMap<>();
        for (FieldError fieldError : ex.getBindingResult().getFieldErrors()) {
            errors.put(fieldError.getField(), fieldError.getDefaultMessage());
        }

        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST,
                "Request validation failed");
        problem.setTitle("Validation failed");
        problem.setProperty(PROPERTY_ERRORS, errors);
        return ResponseEntity.badRequest().body(problem);
    }

    /**
     * Handles malformed or unreadable request bodies.
     *
     * @param ex parse exception
     * @return 400 Problem Details
     */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ProblemDetail> handleUnreadableBody(HttpMessageNotReadableException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST,
                "Request body is missing or malformed");
        problem.setTitle("Invalid request body");
        return ResponseEntity.badRequest().body(problem);
    }

    /**
     * Handles values that cannot be converted to the expected parameter type.
     *
     * @param ex type mismatch exception
     * @return 400 Problem Details naming the offending parameter
     */
    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<ProblemDetail> handleTypeMismatch(MethodArgumentTypeMismatchException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST,
                "Parameter '" + ex.getName() + "' has an invalid value");
        problem.setTitle("Invalid request parameter");
        return ResponseEntity.badRequest().body(problem);
    }

    /**
     * Handles an unsupported HTTP method without falling back to a 500.
     *
     * @param ex method-not-supported exception
     * @return 405 Problem Details
     */
    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    public ResponseEntity<ProblemDetail> handleMethodNotSupported(HttpRequestMethodNotSupportedException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.METHOD_NOT_ALLOWED,
                "HTTP method " + ex.getMethod() + " is not supported for this resource");
        problem.setTitle("Method not allowed");
        return ResponseEntity.status(HttpStatus.METHOD_NOT_ALLOWED).body(problem);
    }

    /**
     * Handles an unsupported request content type.
     *
     * @param ex media-type exception
     * @return 415 Problem Details
     */
    @ExceptionHandler(HttpMediaTypeNotSupportedException.class)
    public ResponseEntity<ProblemDetail> handleUnsupportedMediaType(HttpMediaTypeNotSupportedException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.UNSUPPORTED_MEDIA_TYPE,
                "Content type " + ex.getContentType() + " is not supported");
        problem.setTitle("Unsupported media type");
        return ResponseEntity.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE).body(problem);
    }

    /**
     * Keeps missing static resources and paths on HTTP 404.
     *
     * @param ex missing-resource exception
     * @return 404 Problem Details
     */
    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ProblemDetail> handleMissingResource(NoResourceFoundException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND,
                "Resource not found");
        problem.setTitle("Not found");
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(problem);
    }

    /**
     * Preserves the status of a {@link ResponseStatusException}.
     *
     * @param ex response status exception
     * @return Problem Details with the original status
     */
    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<ProblemDetail> handleResponseStatus(ResponseStatusException ex) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(ex.getStatusCode(),
                safeStatusDetail(ex.getStatusCode()));
        problem.setTitle(ex.getStatusCode().toString());
        return ResponseEntity.status(ex.getStatusCode()).body(problem);
    }

    private static String safeStatusDetail(HttpStatusCode status) {
        // Never echo framework-supplied reasons: they can contain internal
        // paths or diagnostic text. Map known statuses to fixed, safe text.
        return SAFE_STATUS_DETAILS.getOrDefault(status.value(), "Request failed");
    }

    /**
     * Returns sanitized Problem Details for unexpected failures.
     *
     * <p>Framework {@code ErrorResponse} bodies are deliberately not returned
     * verbatim because they can carry internal exception details: their status
     * is preserved but the body is rebuilt from a generic message.
     * {@link ResponseStatusException} also uses a fixed status-specific
     * message; its supplied reason is never echoed.</p>
     *
     * @param ex unexpected exception
     * @return sanitized Problem Details with a preserved framework status where available
     */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<ProblemDetail> handleUnexpected(Exception ex) {
        if (ex instanceof ResponseStatusException responseStatus) {
            return handleResponseStatus(responseStatus);
        }

        String correlationId = MDC.get(MdcKeys.CORRELATION_ID);
        LOG.error("request_failed correlationId={} type={} reason={}",
                correlationId, ex.getClass().getName(), ex.getMessage(), ex);

        HttpStatusCode status = ex instanceof ErrorResponse errorResponse
                ? errorResponse.getStatusCode() : HttpStatus.INTERNAL_SERVER_ERROR;
        boolean serverError = status.value() == HttpStatus.INTERNAL_SERVER_ERROR.value();
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status,
                serverError ? "Unexpected server error" : "Request failed");
        problem.setTitle(serverError ? "Internal server error" : "Request failed");
        if (correlationId != null && !correlationId.isBlank()) {
            problem.setProperty(PROPERTY_CORRELATION_ID, correlationId);
        }
        return ResponseEntity.status(status).body(problem);
    }
}

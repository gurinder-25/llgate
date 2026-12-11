package com.gurinder.llgate.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gurinder.llgate.service.RunTimedOutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.bind.support.WebExchangeBindException;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebInputException;

import java.util.Map;

@RestControllerAdvice
public class ErrorHandler {
    private static final Logger log = LoggerFactory.getLogger("llgate");
    private static final ObjectMapper JSON = new ObjectMapper();

    @ExceptionHandler(RunTimedOutException.class)
    ResponseEntity<Map<String, Object>> timedOut(RunTimedOutException e) {
        return ResponseEntity.status(HttpStatus.GATEWAY_TIMEOUT)
                .body(Map.of("error", e.getMessage(), "timedOut", true, "modelStopped", e.modelStopped()));
    }

    @ExceptionHandler(WebClientResponseException.class)
    ResponseEntity<Map<String, String>> ollamaError(WebClientResponseException e) {
        String body = e.getResponseBodyAsString();
        String msg = body.isBlank() ? e.getMessage() : body;
        try {
            var node = JSON.readTree(body);
            if (node.hasNonNull("error")) msg = node.get("error").asText();
        } catch (Exception ignored) { }
        return reply(e.getStatusCode().value(), "Ollama: " + msg);
    }

    @ExceptionHandler(WebClientRequestException.class)
    ResponseEntity<Map<String, String>> ollamaDown(WebClientRequestException e) {
        return reply(502, "Cannot reach Ollama. Is it running?");
    }

    @ExceptionHandler(WebExchangeBindException.class)
    ResponseEntity<Map<String, String>> badBody(WebExchangeBindException e) {
        String msg = e.getFieldErrors().stream()
                .map(f -> f.getField() + " " + f.getDefaultMessage())
                .reduce((a, b) -> a + ", " + b).orElse("Invalid request");
        return reply(400, msg);
    }

    @ExceptionHandler(ServerWebInputException.class)
    ResponseEntity<Map<String, String>> badInput(ServerWebInputException e) {
        return reply(400, String.valueOf(e.getReason()));
    }

    @ExceptionHandler(ResponseStatusException.class)
    ResponseEntity<Map<String, String>> statusError(ResponseStatusException e) {
        return reply(e.getStatusCode().value(), String.valueOf(e.getReason()));
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<Map<String, String>> unexpected(Exception e) {
        log.error("Unexpected error", e);
        return reply(500, "Internal error: " + e.getMessage());
    }

    private static ResponseEntity<Map<String, String>> reply(int status, String msg) {
        return ResponseEntity.status(status).body(Map.of("error", msg));
    }
}

package com.gurinder.llgate.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gurinder.llgate.log.RequestLog;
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
import org.springframework.web.server.ServerWebExchange;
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
    ResponseEntity<Map<String, String>> ollamaError(WebClientResponseException e, ServerWebExchange ex) {
        String body = e.getResponseBodyAsString();
        String msg = body.isBlank() ? e.getMessage() : body;
        try {
            var node = JSON.readTree(body);
            if (node.hasNonNull("error")) msg = node.get("error").asText();
        } catch (Exception ignored) { }
        return reply(ex, e.getStatusCode().value(), "Ollama: " + msg);
    }

    @ExceptionHandler(WebClientRequestException.class)
    ResponseEntity<Map<String, String>> ollamaDown(WebClientRequestException e, ServerWebExchange ex) {
        log(ex).put("cause", e.getMessage());
        return reply(ex, 502, "Cannot reach Ollama. Is it running?");
    }

    @ExceptionHandler(WebExchangeBindException.class)
    ResponseEntity<Map<String, String>> badBody(WebExchangeBindException e, ServerWebExchange ex) {
        String msg = e.getFieldErrors().stream()
                .map(f -> f.getField() + " " + f.getDefaultMessage())
                .reduce((a, b) -> a + ", " + b).orElse("Invalid request");
        return reply(ex, 400, msg);
    }

    @ExceptionHandler(ServerWebInputException.class)
    ResponseEntity<Map<String, String>> badInput(ServerWebInputException e, ServerWebExchange ex) {
        return reply(ex, 400, String.valueOf(e.getReason()));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ResponseEntity<Map<String, String>> badArg(IllegalArgumentException e, ServerWebExchange ex) {
        return reply(ex, 400, e.getMessage());
    }

    @ExceptionHandler(ResponseStatusException.class)
    ResponseEntity<Map<String, String>> statusError(ResponseStatusException e, ServerWebExchange ex) {
        return reply(ex, e.getStatusCode().value(), String.valueOf(e.getReason()));
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<Map<String, String>> unexpected(Exception e, ServerWebExchange ex) {
        log.error("[{}] Unexpected error", log(ex).id(), e);
        return reply(ex, 500, "Internal error: " + e.getMessage());
    }

    private static ResponseEntity<Map<String, String>> reply(ServerWebExchange ex, int status, String msg) {
        log(ex).put("error", msg);
        return ResponseEntity.status(status).body(Map.of("error", msg));
    }

    private static RequestLog log(ServerWebExchange ex) {
        RequestLog rl = ex.getAttribute(RequestLoggingFilter.REQUEST_LOG);
        return rl != null ? rl : new RequestLog("-");
    }
}

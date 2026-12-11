package com.gurinder.llgate.config;

import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

import java.time.Duration;

@Component
public class StartupCheck {
    private static final Logger log = LoggerFactory.getLogger("llgate");

    private final WebClient ollama;
    private final OllamaProperties props;
    private final Environment env;

    public StartupCheck(WebClient ollamaWebClient, OllamaProperties props, Environment env) {
        this.ollama = ollamaWebClient;
        this.props = props;
        this.env = env;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        log.info("LLGate is up on http://localhost:{}", env.getProperty("local.server.port"));
        ollama.get().uri("/api/version").retrieve().bodyToMono(JsonNode.class)
                .timeout(Duration.ofSeconds(3))
                .subscribe(
                        v -> log.info("Connected to Ollama {} at {}", v.path("version").asText(), props.baseUrl()),
                        e -> log.warn("Ollama is NOT reachable at {} ({}). Start it with: ollama serve",
                                props.baseUrl(), e.getMessage()));
    }
}

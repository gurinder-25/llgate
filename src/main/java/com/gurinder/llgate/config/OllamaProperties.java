package com.gurinder.llgate.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "llgate.ollama")
public record OllamaProperties(String baseUrl) {
    public OllamaProperties {
        if (baseUrl == null || baseUrl.isBlank()) baseUrl = "http://localhost:11434";
    }
}

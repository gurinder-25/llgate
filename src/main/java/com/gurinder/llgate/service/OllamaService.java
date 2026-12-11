package com.gurinder.llgate.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.gurinder.llgate.dto.ModelInfo;
import com.gurinder.llgate.dto.ModelList;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Service
public class OllamaService {
    private final WebClient ollama;

    public OllamaService(WebClient ollamaWebClient) {
        this.ollama = ollamaWebClient;
    }

    public Mono<ModelList> listModels() {
        return ollama.get().uri("/api/tags")
                .retrieve()
                .bodyToMono(JsonNode.class)
                .flatMapMany(root -> Flux.fromIterable(root.path("models")))
                .map(m -> new ModelInfo(m.path("name").asText()))
                .collectList()
                .map(ModelList::new);
    }
}

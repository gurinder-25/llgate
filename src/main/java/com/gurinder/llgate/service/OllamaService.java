package com.gurinder.llgate.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.gurinder.llgate.dto.ModelInfo;
import com.gurinder.llgate.dto.ModelList;
import com.gurinder.llgate.dto.RunRequest;
import com.gurinder.llgate.dto.RunResponse;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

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
                .flatMapSequential(m -> describe(m.path("name").asText()), 4)
                .collectList()
                .map(ModelList::new);
    }

    private Mono<ModelInfo> describe(String name) {
        return ollama.post().uri("/api/show")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("model", name))
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(show -> {
                    boolean thinking = false;
                    for (JsonNode c : show.path("capabilities")) {
                        if ("thinking".equals(c.asText())) thinking = true;
                    }
                    Long maxContext = null;
                    var fields = show.path("model_info").fields();
                    while (fields.hasNext()) {
                        var f = fields.next();
                        if (f.getKey().endsWith(".context_length") && f.getValue().canConvertToLong()) {
                            maxContext = f.getValue().asLong();
                        }
                    }
                    return new ModelInfo(name, thinking, maxContext);
                })
                .onErrorReturn(new ModelInfo(name, false, null));
    }

    public Mono<RunResponse> run(RunRequest req) {
        Map<String, Object> body = Map.of(
                "model", req.model(),
                "messages", List.of(Map.of("role", "user", "content", req.prompt())),
                "stream", false,
                "think", req.thinkingOn(),
                "options", Map.of("num_ctx", req.contextSize()));
        long start = System.currentTimeMillis();

        return ollama.post().uri("/api/chat")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(n -> {
                    JsonNode msg = n.path("message");
                    return new RunResponse(req.model(), text(msg, "content"), text(msg, "thinking"),
                            System.currentTimeMillis() - start);
                });
    }

    private static String text(JsonNode n, String field) {
        JsonNode v = n.get(field);
        return (v == null || v.isNull() || v.asText().isEmpty()) ? null : v.asText();
    }
}

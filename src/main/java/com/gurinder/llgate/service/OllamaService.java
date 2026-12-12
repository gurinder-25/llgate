package com.gurinder.llgate.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.gurinder.llgate.dto.ModelInfo;
import com.gurinder.llgate.dto.ModelList;
import com.gurinder.llgate.dto.RunRequest;
import com.gurinder.llgate.dto.RunResponse;
import com.gurinder.llgate.log.RequestLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;

@Service
public class OllamaService {
    private static final Logger log = LoggerFactory.getLogger(OllamaService.class);

    private final WebClient ollama;

    public OllamaService(WebClient ollamaWebClient) {
        this.ollama = ollamaWebClient;
    }

    public Mono<ModelList> listModels(RequestLog rl) {
        return ollama.get().uri("/api/tags")
                .retrieve()
                .bodyToMono(JsonNode.class)
                .flatMapMany(root -> Flux.fromIterable(root.path("models")))
                .flatMapSequential(m -> describe(m.path("name").asText(), rl), 4)
                .collectList()
                .map(ModelList::new)
                .doOnSuccess(l -> rl.put("models", l.availableModels().size()));
    }

    private Mono<JsonNode> show(String name) {
        return ollama.post().uri("/api/show")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("model", name))
                .retrieve()
                .bodyToMono(JsonNode.class);
    }

    private static boolean hasCapability(JsonNode show, String capability) {
        for (JsonNode c : show.path("capabilities")) {
            if (capability.equals(c.asText())) return true;
        }
        return false;
    }

    private Mono<ModelInfo> describe(String name, RequestLog rl) {
        return show(name)
                .map(show -> {
                    Long maxContext = null;
                    var fields = show.path("model_info").fields();
                    while (fields.hasNext()) {
                        var f = fields.next();
                        if (f.getKey().endsWith(".context_length") && f.getValue().canConvertToLong()) {
                            maxContext = f.getValue().asLong();
                        }
                    }
                    return new ModelInfo(name, hasCapability(show, "thinking"), hasCapability(show, "vision"), maxContext);
                })
                .onErrorResume(e -> {
                    rl.warn("no-details-for=" + name);
                    log.debug("[{}] /api/show failed for {}: {}", rl.id(), name, e.getMessage());
                    return Mono.just(new ModelInfo(name, false, false, null));
                });
    }

    public Mono<RunResponse> run(RunRequest req, RequestLog rl) {
        Map<String, Object> body = Map.of(
                "model", req.model(),
                "messages", List.of(Map.of("role", "user", "content", req.prompt())),
                "stream", false,
                "think", req.thinkingOn(),
                "options", Map.of("num_ctx", req.contextSize()));
        rl.put("model", req.model())
          .put("thinking", req.thinkingOn() ? "on" : "off")
          .put("context", req.contextSize())
          .put("timeout", req.timeout() + "s");
        log.debug("[{}] Prompt preview: \"{}\"", rl.id(), preview(req.prompt()));
        long start = System.currentTimeMillis();

        return ollama.post().uri("/api/chat")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .retrieve()
                .bodyToMono(JsonNode.class)

                .timeout(Duration.ofSeconds(req.timeout()))
                .map(n -> {
                    long ms = System.currentTimeMillis() - start;
                    JsonNode msg = n.path("message");
                    rl.put("tokens", n.path("eval_count").asLong());
                    if ("length".equals(text(n, "done_reason"))) {
                        rl.warn("CUT-OFF (context too small)");
                    }
                    log.debug("[{}] Answer preview: \"{}\"", rl.id(), preview(text(msg, "content")));
                    return new RunResponse(req.model(), text(msg, "content"), text(msg, "thinking"), ms);
                })
                .onErrorResume(TimeoutException.class, e -> stopModel(req.model(), rl)
                        .flatMap(stopped -> Mono.error(new RunTimedOutException(req.model(), req.timeout(), stopped))));
    }

    private Mono<Boolean> stopModel(String model, RequestLog rl) {
        Map<String, Object> unload = Map.of("model", model, "messages", List.of(), "keep_alive", 0);
        Mono<Void> sendUnload = ollama.post().uri("/api/chat")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(unload)
                .retrieve()
                .toBodilessEntity()
                .timeout(Duration.ofSeconds(10))
                .then()
                .onErrorResume(e -> {
                    log.debug("[{}] Unload request failed: {}", rl.id(), e.getMessage());
                    return Mono.empty();
                });

        Mono<Boolean> waitUntilGone = isLoaded(model)
                .flatMap(loaded -> loaded ? Mono.<Boolean>error(new IllegalStateException("still loaded"))
                                          : Mono.just(true))
                .retryWhen(Retry.fixedDelay(20, Duration.ofMillis(500)))
                .onErrorReturn(false);

        return sendUnload.then(waitUntilGone)
                .doOnNext(gone -> {
                    if (gone) rl.warn("TIMED-OUT → model stopped");
                    else rl.error("TIMED-OUT → model STILL LOADED");
                });
    }

    private Mono<Boolean> isLoaded(String model) {
        String wanted = model.contains(":") ? model : model + ":latest";
        return ollama.get().uri("/api/ps")
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(root -> {
                    for (JsonNode m : root.path("models")) {
                        if (wanted.equals(m.path("name").asText()) || wanted.equals(m.path("model").asText())) {
                            return true;
                        }
                    }
                    return false;
                });
    }

    private static String preview(String s) {
        if (s == null) return "";
        String one = s.replaceAll("\\s+", " ").trim();
        return one.length() > 120 ? one.substring(0, 120) + "…" : one;
    }

    private static String text(JsonNode n, String field) {
        JsonNode v = n.get(field);
        return (v == null || v.isNull() || v.asText().isEmpty()) ? null : v.asText();
    }
}

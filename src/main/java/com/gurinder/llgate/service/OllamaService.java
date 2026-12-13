package com.gurinder.llgate.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.gurinder.llgate.dto.ModelInfo;
import com.gurinder.llgate.dto.ModelList;
import com.gurinder.llgate.dto.RunRequest;
import com.gurinder.llgate.dto.RunResponse;
import com.gurinder.llgate.log.RequestLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class OllamaService {
    private static final Logger log = LoggerFactory.getLogger(OllamaService.class);
    private static final int MAX_IMAGE_BYTES = 10 * 1024 * 1024;

    private final WebClient ollama;
    private final String imageModel;

    public OllamaService(WebClient ollamaWebClient, @Value("${llgate.image-model:gemma3:4b}") String imageModel) {
        this.ollama = ollamaWebClient;
        this.imageModel = imageModel;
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
        logStart(req, rl);
        long start = System.currentTimeMillis();
        AtomicReference<String> running = new AtomicReference<>(req.model());

        return prepare(req, rl, running)
                .flatMap(p -> {
                    running.set(req.model());
                    return ollama.post().uri("/api/chat")
                            .contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(chatBody(req, p, false))
                            .retrieve()
                            .bodyToMono(JsonNode.class);
                })
                .timeout(Duration.ofSeconds(req.timeout()))
                .map(n -> {
                    finish(n, req, rl);
                    JsonNode msg = n.path("message");
                    return new RunResponse(req.model(), text(msg, "content"), text(msg, "thinking"),
                            System.currentTimeMillis() - start);
                })
                .onErrorResume(TimeoutException.class, e -> timedOut(running.get(), req, rl))
                .doOnCancel(() -> stopModel(running.get(), rl, "DISCONNECTED").subscribe());
    }

    public Mono<Flux<ServerSentEvent<Object>>> runStream(RunRequest req, RequestLog rl) {
        logStart(req, rl);
        rl.put("stream", "on");
        long start = System.currentTimeMillis();
        long deadline = start + req.timeout() * 1000L;
        AtomicReference<String> running = new AtomicReference<>(req.model());

        return prepare(req, rl, running)
                .timeout(Duration.ofSeconds(req.timeout()))
                .onErrorResume(TimeoutException.class, e -> timedOut(running.get(), req, rl))
                .map(p -> {
                    running.set(req.model());
                    return streamAnswer(req, p, rl, running, start, deadline);
                });
    }

    private Flux<ServerSentEvent<Object>> streamAnswer(RunRequest req, Prepared p, RequestLog rl,
                                                       AtomicReference<String> running, long start, long deadline) {
        return ollama.post().uri("/api/chat")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_NDJSON)
                .bodyValue(chatBody(req, p, true))
                .retrieve()
                .bodyToFlux(JsonNode.class)
                .timeout(Mono.delay(timeLeft(deadline)), n -> Mono.delay(timeLeft(deadline)))
                .concatMapIterable(n -> toEvents(n, req, rl, start))
                .onErrorResume(TimeoutException.class, e -> stopModel(running.get(), rl, "TIMED-OUT")
                        .map(stopped -> event("error", Map.of(
                                "error", new RunTimedOutException(running.get(), req.timeout(), stopped).getMessage(),
                                "timedOut", true,
                                "modelStopped", stopped))))
                .onErrorResume(e -> !(e instanceof TimeoutException), e -> {
                    rl.error("STREAM-FAILED");
                    rl.put("error", e.getMessage());
                    return Mono.just(event("error", Map.of("error", String.valueOf(e.getMessage()))));
                })
                .doOnCancel(() -> stopModel(running.get(), rl, "DISCONNECTED").subscribe());
    }

    private List<ServerSentEvent<Object>> toEvents(JsonNode n, RunRequest req, RequestLog rl, long start) {
        List<ServerSentEvent<Object>> events = new ArrayList<>();
        JsonNode msg = n.path("message");
        String thinking = text(msg, "thinking");
        String content = text(msg, "content");
        if (thinking != null) events.add(event("thinking", Map.of("text", thinking)));
        if (content != null) events.add(event("content", Map.of("text", content)));
        if (n.path("done").asBoolean(false)) {
            finish(n, req, rl);
            events.add(event("done", Map.of("model", req.model(), "ms", System.currentTimeMillis() - start)));
        }
        return events;
    }

    private static ServerSentEvent<Object> event(String name, Object data) {
        return ServerSentEvent.<Object>builder(data).event(name).build();
    }

    private static Duration timeLeft(long deadline) {
        return Duration.ofMillis(Math.max(0, deadline - System.currentTimeMillis()));
    }

    private void logStart(RunRequest req, RequestLog rl) {
        rl.put("model", req.model())
          .put("thinking", req.thinkingOn() ? "on" : "off")
          .put("context", req.contextSize())
          .put("timeout", req.timeout() + "s");
        log.debug("[{}] Prompt preview: \"{}\"", rl.id(), preview(req.prompt()));
    }

    private void finish(JsonNode n, RunRequest req, RequestLog rl) {
        rl.put("tokens", n.path("eval_count").asLong());
        if ("length".equals(text(n, "done_reason"))) {
            rl.warn("CUT-OFF (context too small)");
        }
    }

    private <T> Mono<T> timedOut(String model, RunRequest req, RequestLog rl) {
        return stopModel(model, rl, "TIMED-OUT")
                .flatMap(stopped -> Mono.error(new RunTimedOutException(model, req.timeout(), stopped)));
    }

    private record Prepared(String prompt, String image) {}

    private Mono<Prepared> prepare(RunRequest req, RequestLog rl, AtomicReference<String> running) {
        if (!req.hasImage()) return Mono.just(new Prepared(req.prompt(), null));
        return Mono.fromCallable(() -> cleanImage(req.image()))
                .flatMap(img -> show(req.model()).flatMap(show -> {
                    if (hasCapability(show, "vision")) {
                        rl.put("image", "direct");
                        return Mono.just(new Prepared(req.prompt(), img));
                    }
                    rl.put("image", "via-" + imageModel);
                    running.set(imageModel);
                    return describeImage(img, req.prompt(), rl)
                            .map(description -> new Prepared(
                                    "The user attached an image. Here is a description of it:\n\n"
                                            + description + "\n\n" + req.prompt(), null));
                }));
    }

    private Mono<String> describeImage(String image, String prompt, RequestLog rl) {
        String ask = "Describe this image in detail. Include any text, numbers, objects, colours and layout. "
                + "Focus on what is needed to answer this request: " + prompt;
        Map<String, Object> body = Map.of(
                "model", imageModel,
                "messages", List.of(Map.of("role", "user", "content", ask, "images", List.of(image))),
                "stream", false,
                "options", Map.of("num_ctx", 8192));
        return ollama.post().uri("/api/chat")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(n -> {
                    String description = text(n.path("message"), "content");
                    log.debug("[{}] Image description preview: \"{}\"", rl.id(), preview(description));
                    return description == null ? "" : description;
                });
    }

    private static Map<String, Object> chatBody(RunRequest req, Prepared p, boolean stream) {
        Map<String, Object> message = p.image() == null
                ? Map.of("role", "user", "content", p.prompt())
                : Map.of("role", "user", "content", p.prompt(), "images", List.of(p.image()));
        return Map.of(
                "model", req.model(),
                "messages", List.of(message),
                "stream", stream,
                "think", req.thinkingOn(),
                "options", Map.of("num_ctx", req.contextSize()));
    }

    private static String cleanImage(String image) {
        String data = image.contains("base64,") ? image.substring(image.indexOf("base64,") + 7) : image;
        data = data.replaceAll("\\s", "");
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(data);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("image is not valid base64");
        }
        if (bytes.length > MAX_IMAGE_BYTES) {
            throw new IllegalArgumentException("image is too big (max 10 MB)");
        }
        return data;
    }

    private Mono<Boolean> stopModel(String model, RequestLog rl, String reason) {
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
                    if (gone) rl.warn(reason + " → " + model + " stopped");
                    else rl.error(reason + " → " + model + " STILL LOADED");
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

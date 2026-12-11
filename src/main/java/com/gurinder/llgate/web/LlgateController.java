package com.gurinder.llgate.web;

import com.gurinder.llgate.dto.ModelList;
import com.gurinder.llgate.dto.RunRequest;
import com.gurinder.llgate.dto.RunResponse;
import com.gurinder.llgate.log.RequestLog;
import com.gurinder.llgate.service.OllamaService;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/api")
public class LlgateController {
    private final OllamaService ollama;

    public LlgateController(OllamaService ollama) {
        this.ollama = ollama;
    }

    @GetMapping("/models")
    public Mono<ModelList> models(@RequestAttribute(RequestLoggingFilter.REQUEST_LOG) RequestLog rl) {
        return ollama.listModels(rl);
    }

    @PostMapping("/run")
    public Mono<RunResponse> run(@Valid @RequestBody RunRequest req,
                                 @RequestAttribute(RequestLoggingFilter.REQUEST_LOG) RequestLog rl) {
        return ollama.run(req, rl);
    }
}

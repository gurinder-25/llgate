package com.gurinder.llgate.web;

import com.gurinder.llgate.log.RequestLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class RequestLoggingFilter implements WebFilter {
    public static final String REQUEST_LOG = "llgate.requestLog";
    private static final Logger log = LoggerFactory.getLogger("llgate");

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String id = UUID.randomUUID().toString().substring(0, 8);
        RequestLog rl = new RequestLog(id);
        String method = exchange.getRequest().getMethod().name();
        String path = exchange.getRequest().getURI().getPath();
        long start = System.currentTimeMillis();

        exchange.getAttributes().put(REQUEST_LOG, rl);
        exchange.getResponse().getHeaders().add("X-Request-Id", id);

        return chain.filter(exchange)
                .doFinally(signal -> {
                    var status = exchange.getResponse().getStatusCode();
                    if (status != null && status.is5xxServerError() && !rl.levelChosen()) rl.raise(RequestLog.Level.ERROR);
                    switch (signal) {
                        case CANCEL -> rl.put("note", "client disconnected");
                        case ON_ERROR -> rl.raise(RequestLog.Level.ERROR);
                        default -> { }
                    }
                    String code = status == null ? "???" : String.valueOf(status.value());
                    String line = "[" + id + "] " + rl.line(method, path, code, System.currentTimeMillis() - start);
                    switch (rl.level()) {
                        case ERROR -> log.error(line);
                        case WARN -> log.warn(line);
                        default -> log.info(line);
                    }
                });
    }
}

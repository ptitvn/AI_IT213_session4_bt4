package com.example.bt4.config;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/**
 * WebFilter o tang Spring WebFlux, dam bao MOI response co Content-Type
 * la text/event-stream deu duoc gan header "X-Accel-Buffering: no".
 *
 * Ly do: khi trien khai sau mot Nginx reverse proxy, mac dinh Nginx se
 * buffer toan bo response truoc khi flush ve client, khien SSE mat tinh
 * "real-time" (token bi don cuc chu khong chay tung chunk). Header nay
 * bao Nginx tat buffering rieng cho response nay.
 *
 * Dat filter o day (thay vi chi set trong Controller) de dam bao ap dung
 * dong bo cho TAT CA endpoint SSE trong tuong lai, khong phu thuoc vao
 * viec tung Controller co nho set header hay khong.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class SseBufferingWebFilter implements WebFilter {

    private static final String NGINX_BUFFERING_HEADER = "X-Accel-Buffering";

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        exchange.getResponse().beforeCommit(() -> {
            MediaType contentType = exchange.getResponse().getHeaders().getContentType();
            if (contentType != null && contentType.isCompatibleWith(MediaType.TEXT_EVENT_STREAM)) {
                exchange.getResponse().getHeaders().set(NGINX_BUFFERING_HEADER, "no");
                exchange.getResponse().getHeaders().set("Cache-Control", "no-cache");
            }
            return Mono.empty();
        });
        return chain.filter(exchange);
    }
}

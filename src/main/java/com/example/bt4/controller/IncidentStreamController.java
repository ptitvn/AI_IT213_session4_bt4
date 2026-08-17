package com.example.bt4.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.openai.OpenAiChatOptions;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Signal;

import java.time.Duration;
import java.time.Instant;

/**
 * IncidentStreamController
 * ------------------------
 * Cung cap API streaming (Server-Sent Events) cho phep giao dien theo doi
 * theo thoi gian thuc qua trinh AI phan tich mot su co logistics, thay vi
 * phai cho phan hoi day du (blocking) roi moi hien thi.
 *
 * Endpoint:  GET /api/v1/incident/stream
 * Query params:
 *   - rawMessage (bat buoc): noi dung tho mo ta su co can phan tich
 *   - temp       (tuy chon, mac dinh 0.5): temperature cua model, kiem soat
 *                do "sang tao"/ngau nhien cua ket qua. Su co cang nghiem
 *                trong -> nen dung temp thap de cau tra loi bam sat du
 *                lieu, it "bay bong".
 *   - maxTokens  (tuy chon, mac dinh 1000): gioi han so token toi da cho
 *                phan hoi, giup kiem soat chi phi va do dai output.
 *
 * Vi sao dung WebFlux thay vi Spring MVC:
 *   - ChatClient.stream() tra ve Flux<String>, moi phan tu la mot "chunk"
 *     token duoc model sinh ra ngay khi co, khong can cho toan bo cau tra
 *     loi hoan tat.
 *   - WebFlux xu ly Flux nay tren co che non-blocking I/O (Netty event
 *     loop), tan dung toi da tai nguyen so voi mo hinh 1 thread/1 request
 *     cua Servlet (MVC) khi giu ket noi mo lau de cho token ve (xem them
 *     phan phan tich trong README.md).
 */
@RestController
@RequestMapping("/api/v1/incident")
public class IncidentStreamController {

    private static final Logger log = LoggerFactory.getLogger(IncidentStreamController.class);

    private static final double MIN_TEMPERATURE = 0.0;
    private static final double MAX_TEMPERATURE = 1.0;
    private static final int MIN_MAX_TOKENS = 1;
    private static final int HARD_CAP_MAX_TOKENS = 4096;

    private final ChatClient chatClient;

    public IncidentStreamController(ChatClient chatClient) {
        this.chatClient = chatClient;
    }

    /**
     * Streaming endpoint, tra ve Flux<String> duoi dang SSE
     * (Content-Type: text/event-stream).
     *
     * Moi phan tu Flux se duoc Spring WebFlux tu dong dong goi thanh mot
     * SSE event ("data: <chunk>\n\n") va flush ngay xuong client, khong
     * doi Flux hoan tat.
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<Flux<String>> streamIncidentAnalysis(
            @RequestParam String rawMessage,
            @RequestParam(name = "temp", defaultValue = "0.5") Double temp,
            @RequestParam(name = "maxTokens", defaultValue = "1000") Integer maxTokens) {

        double safeTemp = clampTemperature(temp);
        int safeMaxTokens = clampMaxTokens(maxTokens);

        log.info("[Incident-Stream] Nhan request moi | rawMessage='{}' | temp={} | maxTokens={}",
                truncate(rawMessage), safeTemp, safeMaxTokens);

        // Override dong ChatOptions cap request: temperature va maxTokens
        // duoc client dieu chinh linh hoat theo muc do nghiem trong cua
        // su co, ma khong can thay doi cau hinh mac dinh (application.yml)
        // hay khoi tao lai ChatClient.
        OpenAiChatOptions dynamicOptions = OpenAiChatOptions.builder()
                .temperature(safeTemp)
                .maxTokens(safeMaxTokens)
                .build();

        Instant start = Instant.now();

        Flux<String> tokenStream = chatClient.prompt()
                .user(rawMessage)
                .options(dynamicOptions)
                .stream()
                .content()
                .doOnSubscribe(sub -> log.info("[Incident-Stream] Bat dau stream toi client luc {}", Instant.now()))
                .doOnNext(chunk -> log.debug("[Incident-Stream] chunk='{}'", chunk))
                .doOnComplete(() -> log.info("[Incident-Stream] Stream hoan tat sau {} ms",
                        Duration.between(start, Instant.now()).toMillis()))
                .doOnError(err -> log.error("[Incident-Stream] Loi trong luc stream: {}", err.getMessage(), err))
                .doOnEach(this::logSignalIfError);

        HttpHeaders headers = new HttpHeaders();
        // Chan reverse proxy (Nginx) buffer response -> giu tinh real-time cua SSE
        headers.add("X-Accel-Buffering", "no");
        headers.add(HttpHeaders.CACHE_CONTROL, "no-cache");
        headers.add(HttpHeaders.CONNECTION, "keep-alive");

        return ResponseEntity.ok()
                .headers(headers)
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .body(tokenStream);
    }

    private void logSignalIfError(Signal<String> signal) {
        if (signal.isOnError() && signal.getThrowable() != null) {
            log.error("[Incident-Stream] Signal loi: {}", signal.getThrowable().getMessage());
        }
    }

    private double clampTemperature(Double temp) {
        if (temp == null) {
            return 0.5;
        }
        return Math.min(Math.max(temp, MIN_TEMPERATURE), MAX_TEMPERATURE);
    }

    private int clampMaxTokens(Integer maxTokens) {
        if (maxTokens == null || maxTokens < MIN_MAX_TOKENS) {
            return 1000;
        }
        return Math.min(maxTokens, HARD_CAP_MAX_TOKENS);
    }

    private String truncate(String s) {
        if (s == null) {
            return "";
        }
        return s.length() > 80 ? s.substring(0, 80) + "..." : s;
    }
}

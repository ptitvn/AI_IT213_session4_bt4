package com.example.bt4.exception;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ServerWebInputException;

import java.util.Map;

/**
 * Luu y: day la project WebFlux THUAN (khong co jakarta.servlet tren
 * classpath), nen KHONG duoc dung cac exception thuoc Spring MVC nhu
 * MissingServletRequestParameterException. Khi thieu request param bat
 * buoc (vi du "rawMessage"), WebFlux nem ServerWebInputException - day la
 * exception duy nhat can bat cho truong hop nay.
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(ServerWebInputException.class)
    public ResponseEntity<Map<String, Object>> handleBadRequest(Exception ex) {
        log.warn("[Incident-Stream] Request khong hop le: {}", ex.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(Map.of(
                        "error", "INVALID_REQUEST",
                        "message", "Thieu hoac sai tham so bat buoc, vi du: rawMessage",
                        "detail", ex.getMessage()
                ));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, Object>> handleGeneric(Exception ex) {
        log.error("[Incident-Stream] Loi khong xac dinh", ex);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of(
                        "error", "INTERNAL_ERROR",
                        "message", "Da xay ra loi trong qua trinh xu ly stream",
                        "detail", ex.getMessage()
                ));
    }
}
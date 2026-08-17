package com.example.bt4.config;

import org.springframework.ai.chat.client.ChatClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Cau hinh ChatClient dung chung cho toan bo ung dung.
 *
 * ChatClient.Builder duoc Spring AI auto-configure san dua tren
 * spring-ai-openai-spring-boot-starter (doc api-key, base-url, model...
 * tu application.yml). Tai day chi can build() ra mot ChatClient instance
 * "mac dinh"; cac tham so dong nhu temperature/maxTokens se duoc override
 * o tung request thong qua OpenAiChatOptions trong Controller.
 */
@Configuration
public class ChatClientConfig {

    @Bean
    public ChatClient chatClient(ChatClient.Builder builder) {
        return builder
                .defaultSystem("""
                        Ban la tro ly AI phan tich su co (incident analysis) cho bo phan
                        Logistics. Hay phan tich nguyen nhan, muc do nghiem trong va de xuat
                        huong xu ly ngan gon, ro rang, uu tien tinh chinh xac.
                        """)
                .build();
    }
}

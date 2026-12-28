package com.myraft.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.web.client.RestTemplate;

@Configuration
public class RestTemplateConfig {

    @Bean
    @Primary
    public RestTemplate restTemplate(
            ObjectMapper objectMapper,
            @Value("${raft.rpc.connect-timeout-ms:1000}") int rpcConnectTimeoutMs,
            @Value("${raft.rpc.read-timeout-ms:10000}") int rpcReadTimeoutMs) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(rpcConnectTimeoutMs);
        factory.setReadTimeout(rpcReadTimeoutMs);
        RestTemplate restTemplate = new RestTemplate(factory);
        // DTO репликации содержат полиморфные команды: конвертер должен использовать
        // тот же ObjectMapper, в котором зарегистрированы subtype-модули приложения.
        for (HttpMessageConverter<?> converter : restTemplate.getMessageConverters()) {
            if (converter instanceof MappingJackson2HttpMessageConverter jackson) {
                jackson.setObjectMapper(objectMapper);
            }
        }
        return restTemplate;
    }

    /**
     * Отдельный клиент для forward-а: запрос лидера может ждать apply дольше,
     * чем heartbeat/RPC-таймаут основного {@link #restTemplate(ObjectMapper, int, int)}.
     */
    @Bean
    public RestTemplate clientForwardingRestTemplate(
            ObjectMapper objectMapper,
            @Value("${raft.client.apply-timeout-ms:15000}") long applyTimeoutMs,
            @Value("${raft.rpc.connect-timeout-ms:1000}") int rpcConnectTimeoutMs) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(rpcConnectTimeoutMs);
        factory.setReadTimeout((int) Math.min(Integer.MAX_VALUE, applyTimeoutMs + 5000));
        RestTemplate restTemplate = new RestTemplate(factory);
        for (HttpMessageConverter<?> converter : restTemplate.getMessageConverters()) {
            if (converter instanceof MappingJackson2HttpMessageConverter jackson) {
                jackson.setObjectMapper(objectMapper);
            }
        }
        return restTemplate;
    }
}

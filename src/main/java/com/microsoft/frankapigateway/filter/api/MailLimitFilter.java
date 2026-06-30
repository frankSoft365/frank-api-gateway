package com.microsoft.frankapigateway.filter.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.frankapisdk.commen.BaseApiResponse;
import com.microsoft.frankapisdk.commen.ErrorCode;
import com.microsoft.frankapisdk.constant.SignatureRequestHeadersConstant;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpRequestDecorator;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentHashMap;

import static com.microsoft.frankapigateway.constant.RequestHeaderFieldConstant.REQUEST_ID;

@Slf4j
@Component
public class MailLimitFilter implements GlobalFilter, Ordered {
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private final ConcurrentHashMap<String, Long> limitMap = new ConcurrentHashMap<>();
    private static final long LIMIT_WINDOW = 60 * 1000;

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        // 获取request
        ServerHttpRequest request = exchange.getRequest();
        // 获取该请求的id
        String requestId = request.getHeaders().getFirst(REQUEST_ID);
        // 校验路径 只拦截 /api/sendMail
        // 从requestBody拿到目标邮箱路径
        // 从请求头拿到accessKey作为调用者标识
        // 拼接目标邮箱路径与accessKey作为limitMap的key
        // 当前时间作为key的value
        // 判断如果不存在key，允许访问接口，把key和当前时间存入作为访问的时间印记
        // 如果存在key,拿出value（上一次访问时间）,如果小于1分钟，打回
        // 如果大于1分钟，更新value为当前时间，允许访问
        String path = request.getPath().value();
        if (!"/api/sendMail".equals(path)) {
            log.info("不是/api/sendMail");
            return chain.filter(exchange);
        }
        log.info("是/api/sendMail");
        String accessKey = request.getHeaders().getFirst(SignatureRequestHeadersConstant.ACCESS_KEY_ID);
        if (StringUtils.isBlank(accessKey)) {
            return handleError(exchange, ErrorCode.InvalidParameter, "accessKey is required", requestId);
        }
        return request.getBody()
                .reduce(DataBuffer::write)
                .map(dataBuffer -> {
                    byte[] bytes = new byte[dataBuffer.readableByteCount()];
                    dataBuffer.read(bytes);
                    DataBufferUtils.release(dataBuffer);
                    return bytes;
                })
                .flatMap(bodyBytes -> {
                    try {
                        String bodyStr = new String(bodyBytes, StandardCharsets.UTF_8);
                        com.fasterxml.jackson.databind.JsonNode jsonNode = objectMapper.readTree(bodyStr);
                        String targetEmail = jsonNode.has("toEmail") ? jsonNode.get("toEmail").asText() : "";

                        String limitKey = accessKey + ":" + targetEmail;
                        long currentTime = System.currentTimeMillis();

                        Long lastAccessTime = limitMap.get(limitKey);

                        if (lastAccessTime != null && (currentTime - lastAccessTime) < LIMIT_WINDOW) {
                            return handleError(exchange, ErrorCode.LimitExceeded, "请求过于频繁，请1分钟后再试", requestId);
                        }

                        limitMap.put(limitKey, currentTime);

                        DataBufferFactory bufferFactory = exchange.getResponse().bufferFactory();
                        ServerHttpRequest newRequest = new ServerHttpRequestDecorator(request) {
                            @Override
                            public Flux<DataBuffer> getBody() {
                                return Flux.just(bufferFactory.wrap(bodyBytes));
                            }
                        };

                        return chain.filter(exchange.mutate().request(newRequest).build());
                    } catch (JsonProcessingException e) {
                        log.error("Failed to parse request body", e);
                        return handleError(exchange, ErrorCode.InternalError, "Failed to parse request body", requestId);
                    }
                });
    }

    /**
     * 处理错误 拦截返回
     */
    private Mono<Void> handleError(ServerWebExchange exchange, ErrorCode errorCode, String message, String requestId) {
        log.info("被拦截了！");
        try {
            BaseApiResponse response = BaseApiResponse.error(errorCode, message, requestId);
            String jsonResponse = objectMapper.writeValueAsString(response);
            DataBufferFactory bufferFactory = exchange.getResponse().bufferFactory();
            DataBuffer dataBuffer = bufferFactory.wrap(jsonResponse.getBytes(StandardCharsets.UTF_8));

            exchange.getResponse().getHeaders().set(REQUEST_ID, requestId);
            exchange.getResponse().setStatusCode(org.springframework.http.HttpStatus.OK);
            exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
            exchange.getResponse().getHeaders().set(HttpHeaders.CONTENT_LENGTH, String.valueOf(dataBuffer.readableByteCount()));

            return exchange.getResponse().writeWith(Mono.just(dataBuffer));
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize response", e);
            exchange.getResponse().setStatusCode(org.springframework.http.HttpStatus.INTERNAL_SERVER_ERROR);
            return exchange.getResponse().setComplete();
        }
    }

    /**
     * 每隔一段时间清理过期key
     */
    @Scheduled(fixedDelay = 5 * 60 * 1000)
    public void clearExpiredKey() {
        // 查找哪些记录的时间距今超过LIMIT_WINDOW的key
        long now = System.currentTimeMillis();
        limitMap.entrySet().removeIf(entry -> now - entry.getValue() > LIMIT_WINDOW);
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 40;
    }
}

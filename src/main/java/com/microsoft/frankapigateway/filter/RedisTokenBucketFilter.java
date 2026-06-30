package com.microsoft.frankapigateway.filter;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.frankapisdk.commen.BaseApiResponse;
import com.microsoft.frankapisdk.commen.ErrorCode;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static com.microsoft.frankapigateway.constant.RequestHeaderFieldConstant.REQUEST_ID;

@Slf4j
@Component
public class RedisTokenBucketFilter implements GlobalFilter, Ordered {

    private final ReactiveStringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    private static final String LUA_SCRIPT = """
            local key = KEYS[1]
            local capacity = tonumber(ARGV[1])
            local rate = tonumber(ARGV[2])
            local now = tonumber(ARGV[3])
            local requested = tonumber(ARGV[4])
            
            local bucket = redis.call('hgetall', key)
            local last_tokens = capacity
            local last_time = now
            
            if #bucket > 0 then
                last_tokens = tonumber(bucket[2])
                last_time = tonumber(bucket[4])
            end
            
            local elapsed = now - last_time
            local new_tokens = math.min(capacity, last_tokens + elapsed * rate)
            
            if new_tokens >= requested then
                new_tokens = new_tokens - requested
                redis.call('hset', key, 'tokens', new_tokens, 'last_time', now)
                return 1
            else
                return 0
            end
            """;

    private static final long CAPACITY = 10;
    private static final long RATE = 1;
    private static final DefaultRedisScript<Long> REDIS_SCRIPT;

    static {
        REDIS_SCRIPT = new DefaultRedisScript<>(LUA_SCRIPT, Long.class);
        REDIS_SCRIPT.setResultType(Long.class);
    }

    public RedisTokenBucketFilter(ReactiveStringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        String requestId = request.getHeaders().getFirst(REQUEST_ID);
        String clientIp = getClientIp(request);
        String limitKey = "rate_limit:ip:" + clientIp;
        long now = System.currentTimeMillis() / 1000;

        return redisTemplate.execute(
                        REDIS_SCRIPT,
                        List.of(limitKey),
                        String.valueOf(CAPACITY),
                        String.valueOf(RATE),
                        String.valueOf(now),
                        "1"
                )
                .next()
                .flatMap(result -> {
                    if (result == null || result == 0L) {
                        // 被限流
                        return handleError(exchange, ErrorCode.LimitExceeded, "请求过于频繁", requestId);
                    }
                    // 放行
                    return chain.filter(exchange);
                })
                .onErrorResume(e -> {
                    log.error("Redis限流异常，临时放行", e);
                    return chain.filter(exchange);
                });
    }

    private String getClientIp(ServerHttpRequest request) {
        String ip = request.getHeaders().getFirst("X-Forwarded-For");
        if (ip != null && !ip.isEmpty()) {
            return ip.split(",")[0].trim();
        }
        ip = request.getHeaders().getFirst("X-Real-IP");
        if (ip != null && !ip.isEmpty()) {
            return ip;
        }
        return request.getRemoteAddress() != null
                ? request.getRemoteAddress().getAddress().getHostAddress()
                : "unknown";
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

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 20;
    }
}
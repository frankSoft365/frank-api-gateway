package com.microsoft.frankapigateway.filter;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.frankapisdk.commen.BaseApiResponse;
import com.microsoft.frankapisdk.commen.ErrorCode;
import com.microsoft.frankapisdk.constant.SignatureRequestHeadersConstant;
import com.microsoft.frankapisdk.service.SignatureVerifyService;
import com.microsoft.frankapisdk.service.model.dto.SignatureVerifyResponse;
import com.microsoft.frankapisdk.utils.CloudSignUtils;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.dubbo.config.annotation.DubboReference;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;

import static com.microsoft.frankapigateway.constant.RequestHeaderFieldConstant.*;

@Component
@Slf4j
public class SignatureVerifyFilter implements GlobalFilter, Ordered {
    @DubboReference
    private SignatureVerifyService signatureVerifyService;

    private static final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        log.info("进入SignatureVerifyFilter ");
        // 获取request
        ServerHttpRequest request = exchange.getRequest();
        // 获取该请求的id
        String requestId = request.getHeaders().getFirst(REQUEST_ID);
        // 从请求头中拿到组合签名的必要参数
        String signatureVersion = request.getHeaders().getFirst(SignatureRequestHeadersConstant.SIGNATURE_VERSION);
        String accessKeyId = request.getHeaders().getFirst(SignatureRequestHeadersConstant.ACCESS_KEY_ID);
        String clientSignature = request.getHeaders().getFirst(SignatureRequestHeadersConstant.SIGNATURE);
        String timestampStr = request.getHeaders().getFirst(SignatureRequestHeadersConstant.TIMESTAMP);
        String signatureMethod = request.getHeaders().getFirst(SignatureRequestHeadersConstant.SIGNATURE_METHOD);
        String businessData = request.getHeaders().getFirst(SignatureRequestHeadersConstant.BUSINESS_DATA);
        // 拿到请求方法
        String method = request.getMethod().name();
        // 拿到请求路径：/api/...
        String requestPath = request.getURI().getPath();

        // 参数不能为空
        if (StringUtils.isAnyBlank(signatureVersion, accessKeyId, clientSignature, timestampStr)) {
            return handleError(exchange, ErrorCode.InvalidParameter, "参数缺失", requestId);
        }
        // 校验签名版本
        if (!CloudSignUtils.SIGNATURE_GENERATE_VERSION.equals(signatureVersion)) {
            return handleError(exchange, ErrorCode.InvalidParameter, "不支持的签名版本：" + signatureVersion, requestId);
        }
        // 校验时间戳
        long timestamp;
        try {
            timestamp = Long.parseLong(timestampStr);
        } catch (NumberFormatException e) {
            log.warn("时间戳格式错误 - RequestId: {}, timestampStr: {}", requestId, timestampStr, e);
            return handleError(exchange, ErrorCode.InvalidParameter, "时间戳格式错误", requestId);
        }
        if (System.currentTimeMillis() - timestamp > CloudSignUtils.SIGN_EXPIRE_TIME) {
            return handleError(exchange, ErrorCode.InvalidParameter, "请求已过期（请在 5 分钟内发起）", requestId);
        }

        // 调用校验签名服务

        String testMode = request.getHeaders().getFirst(SignatureRequestHeadersConstant.TEST_MODE);

        SignatureVerifyResponse response = null;
        try {
            if ("true".equals(testMode)) {
                response = signatureVerifyService.verifySignatureTest(
                        accessKeyId,
                        method,
                        requestPath,
                        signatureVersion,
                        signatureMethod,
                        timestamp,
                        businessData,
                        clientSignature
                );
            } else {
                response = signatureVerifyService.verifySignature(
                        accessKeyId,
                        method,
                        requestPath,
                        signatureVersion,
                        signatureMethod,
                        timestamp,
                        businessData,
                        clientSignature
                );
            }
        } catch (Exception e) {
            log.error(e.getMessage());
            return handleError(exchange, ErrorCode.InternalError, "服务器内部错误", requestId);
        }
        if (!response.isSuccess()) {
            return handleError(exchange, ErrorCode.getByCode(response.getErrorCode()), response.getErrorMessage(), requestId);
        }
        Long userId = response.getUserId();
        Long interfaceId = response.getInterfaceId();
        // 将userId存入响应头
        exchange.getResponse().getHeaders().set(USER_ID, String.valueOf(userId));
        exchange.getResponse().getHeaders().set(INTERFACE_ID, String.valueOf(interfaceId));
        // 签名正确，继续传递请求
        log.info("离开 SignatureVerifyFilter ");
        return chain.filter(exchange);
    }

    /**
     * 处理错误 拦截返回
     */
    private Mono<Void> handleError(ServerWebExchange exchange, ErrorCode errorCode, String message, String requestId) {
        log.info("SignatureVerifyFilter-被拦截了！");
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
        return Ordered.HIGHEST_PRECEDENCE + 30;
    }
}

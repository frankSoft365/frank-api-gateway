package com.microsoft.frankapigateway.filter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.frankapisdk.service.InnerUserInterfaceInfoService;
import com.microsoft.frankapisdk.service.model.dto.ApiCallLoggingDTO;
import lombok.extern.slf4j.Slf4j;
import org.apache.dubbo.config.annotation.DubboReference;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.filter.factory.rewrite.ModifyResponseBodyGatewayFilterFactory;
import org.springframework.core.Ordered;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import static com.microsoft.frankapigateway.constant.RequestHeaderFieldConstant.*;

@Component
@Slf4j
public class ApiCallLogFilter implements GlobalFilter, Ordered {

    @DubboReference
    private InnerUserInterfaceInfoService innerUserInterfaceInfoService;

    private final ModifyResponseBodyGatewayFilterFactory modifyResponseBodyFactory;
    private final ObjectMapper objectMapper;

    public ApiCallLogFilter(ModifyResponseBodyGatewayFilterFactory modifyResponseBodyFactory,
                            ObjectMapper objectMapper) {
        this.modifyResponseBodyFactory = modifyResponseBodyFactory;
        this.objectMapper = objectMapper;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        log.info("进入ApiCallLogFilter");
        // 记录开始时间
        long startTime = System.currentTimeMillis();
        // 构造一个 modifyResponseBody 过滤器配置
        var config = modifyResponseBodyFactory.newConfig()
                .setRewriteFunction(String.class, String.class, (ex, originalBody) -> {
                    log.info("在ApiCallLogFilter中分析body");
                    if (originalBody == null) {
                        return Mono.empty();
                    }
                    String requestId = ex.getRequest().getHeaders().getFirst(REQUEST_ID);

                    try {
                        // 解析 JSON 响应体
                        JsonNode json = objectMapper.readTree(originalBody);

                        // 获取 response.error 属性判断是否失败
                        JsonNode errorNode = null;
                        // 失败原因
                        String errorMessage = null;
                        JsonNode responseNode = json.get("response");
                        if (responseNode != null) {
                            errorNode = responseNode.get("error");
                            if (errorNode != null) {
                                JsonNode errorMessageNode = errorNode.get("message");
                                errorMessage = errorMessageNode.asText();
                            }
                        }

                        // 获取请求信息
                        // 成功与否
                        boolean success = errorNode == null;
                        // 计算耗时（毫秒）
                        long costTime = System.currentTimeMillis() - startTime;
                        // 调用的接口
                        String path = ex.getRequest().getURI().getPath();
                        // 方法
                        String method = ex.getRequest().getMethod().name();
                        // 调用者
                        String userId = ex.getResponse().getHeaders().getFirst(USER_ID);
                        // 接口id
                        String interfaceId = ex.getResponse().getHeaders().getFirst(INTERFACE_ID);
                        // 调用ip
                        String clientIp = ex.getRequest().getRemoteAddress() != null
                                ? ex.getRequest().getRemoteAddress().getAddress().getHostAddress()
                                : "unknown";
                        if (userId != null && interfaceId != null) {
                            ApiCallLoggingDTO apiCallLoggingDTO = new ApiCallLoggingDTO(
                                    requestId,
                                    path,
                                    method,
                                    Long.parseLong(userId),
                                    clientIp,
                                    costTime,
                                    success ? 1 : 0,
                                    errorMessage
                            );
                            innerUserInterfaceInfoService.apiCallLogging(apiCallLoggingDTO);

                            if (success) {
                                log.info("API 调用成功 | requestId：{} | 接口：{} | 方法：{} | 调用IP：{} | 耗时：{}ms | 失败原因：{}",
                                        requestId, path, method, clientIp, costTime, errorMessage);

                                innerUserInterfaceInfoService.incrementCount(
                                        Long.parseLong(userId),
                                        Long.parseLong(interfaceId));
                            } else {
                                log.error("API 调用失败 | requestId：{} | 接口：{} | 方法：{} | 调用IP：{} | 耗时：{}ms | 失败原因：{}",
                                        requestId, path, method, clientIp, costTime, errorMessage);
                            }
                        } else {
                            log.warn("请求被前置过滤器拦截，无法记录完整日志 | requestId: {} | IP: {}", requestId, clientIp);
                        }
                    } catch (Exception e) {
                        log.warn("解析响应体失败 - RequestId: {}, 原始响应：{}",
                                requestId,
                                originalBody,
                                e);
                    }

                    // 原样返回给前端
                    return Mono.just(originalBody);
                });

        // 应用过滤器，继续执行后续逻辑
        log.info("离开ApiCallLogFilter");
        return modifyResponseBodyFactory.apply(config).filter(exchange, chain);
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 10;
    }
}

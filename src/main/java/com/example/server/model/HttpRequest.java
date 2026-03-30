package com.example.server.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * HTTP 请求封装
 * 
 * 包含 HTTP 请求的所有关键信息
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class HttpRequest {
    
    /**
     * HTTP 方法 (GET, POST, PUT, DELETE 等)
     */
    private String method;
    
    /**
     * 请求 URI（路径 + 查询参数）
     */
    private String uri;
    
    /**
     * 请求路径（不包含查询参数）
     */
    private String path;
    
    /**
     * 查询参数字符串
     */
    private String queryString;
    
    /**
     * 请求头
     */
    private HttpHeaders headers;
    
    /**
     * 请求体（JSON 或其他格式）
     */
    private byte[] body;
    
    /**
     * 客户端地址
     */
    private String remoteAddress;
}

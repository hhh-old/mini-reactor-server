package com.example.server.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * HTTP 响应封装
 * 
 * 包含 HTTP 响应的所有关键信息
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class HttpResponse {
    
    /**
     * HTTP 状态码
     */
    private int statusCode;
    
    /**
     * 响应头
     */
    private HttpHeaders headers;
    
    /**
     * 响应体
     */
    private byte[] body;
    
    /**
     * 创建成功响应 (200 OK)
     */
    public static HttpResponse ok(byte[] body) {
        return HttpResponse.builder()
                .statusCode(200)
                .body(body)
                .build();
    }
    
    /**
     * 创建成功响应 (JSON)
     */
    public static HttpResponse okJson(String json) {
        HttpResponse response = HttpResponse.builder()
                .statusCode(200)
                .body(json.getBytes())
                .build();
        
        HttpHeaders headers = new HttpHeaders();
        headers.add("Content-Type", "application/json");
        response.setHeaders(headers);
        
        return response;
    }
    
    /**
     * 创建错误响应
     */
    public static HttpResponse error(int statusCode, String message) {
        return HttpResponse.builder()
                .statusCode(statusCode)
                .body(message.getBytes())
                .build();
    }
    
    /**
     * 创建 404 响应
     */
    public static HttpResponse notFound() {
        return HttpResponse.error(404, "Not Found");
    }
    
    /**
     * 创建 500 响应
     */
    public static HttpResponse internalError(String message) {
        return HttpResponse.error(500, message);
    }
}

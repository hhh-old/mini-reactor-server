package com.example.server.model;

import lombok.Data;

/**
 * 订单模型
 */
@Data
public class Order {
    
    private String id;
    private String userId;
    private String product;
    private String status;
    
    /**
     * 转换为 JSON 字符串
     */
    public String toJson() {
        return String.format(
            "{\"id\":\"%s\",\"userId\":\"%s\",\"product\":\"%s\",\"status\":\"%s\"}",
            id, userId, product, status
        );
    }
}

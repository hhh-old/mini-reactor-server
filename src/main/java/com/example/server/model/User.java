package com.example.server.model;

import lombok.Data;

/**
 * 用户模型
 */
@Data
public class User {
    
    private String id;
    private String username;
    private String email;
    
    /**
     * 转换为 JSON 字符串
     */
    public String toJson() {
        return String.format(
            "{\"id\":\"%s\",\"username\":\"%s\",\"email\":\"%s\"}",
            id, username, email
        );
    }
}

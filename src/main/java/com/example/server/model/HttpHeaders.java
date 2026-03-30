package com.example.server.model;

import lombok.Data;

import java.util.HashMap;
import java.util.Map;

/**
 * HTTP 请求头
 */
@Data
public class HttpHeaders {
    
    private final Map<String, String> headerMap = new HashMap<>();
    
    public void add(String name, String value) {
        headerMap.put(name.toLowerCase(), value);
    }
    
    public String get(String name) {
        return headerMap.get(name.toLowerCase());
    }
    
    public boolean contains(String name) {
        return headerMap.containsKey(name.toLowerCase());
    }
    
    public Map<String, String> getAll() {
        return new HashMap<>(headerMap);
    }
}

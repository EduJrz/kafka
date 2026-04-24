package com.example.kafka.model;

public class PayloadEventModel {
    private String method;
    private String path;
    private String authorization;
    private Object body;

    public PayloadEventModel() {}

    public PayloadEventModel(String method, String path, String authorization, Object body) {
        this.method = method;
        this.path = path;
        this.authorization = authorization;
        this.body = body;
    }

    public String getMethod() {
        return method;
    }

    public void setMethod(String method) {
        this.method = method;
    }

    public String getPath() {
        return path;
    }

    public void setPath(String path) {
        this.path = path;
    }

    public String getAuthorization() {
        return authorization;
    }

    public void setAuthorization(String authorization) {
        this.authorization = authorization;
    }

    public Object getBody() {
        return body;
    }

    public void setBody(Object body) {
        this.body = body;
    }
}

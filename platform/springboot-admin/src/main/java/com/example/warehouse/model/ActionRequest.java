package com.example.warehouse.model;

public class ActionRequest {
    private String bizDt;
    private String mode;
    private String source;

    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }

    public String getBizDt() { return bizDt; }
    public void setBizDt(String bizDt) { this.bizDt = bizDt; }
    public String getMode() { return mode; }
    public void setMode(String mode) { this.mode = mode; }
}

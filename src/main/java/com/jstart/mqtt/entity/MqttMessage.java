package com.jstart.mqtt.entity;

public class MqttMessage {

    private boolean mutable = true;
    private byte[] payload;
    private int qos = 1;
    private boolean retained = false;
    private boolean dup = false;
    private int messageId;

    public static void validateQos(int qos) {
        if ((qos < 0) || (qos > 2)) {
            throw new IllegalArgumentException();
        }
    }
    public MqttMessage() {
        setPayload(new byte[]{});
    }

    public void setPayload(byte[] payload) {
        checkMutable();
        if (payload == null) {
            throw new NullPointerException();
        }
        this.payload = payload.clone();
    }

    protected void checkMutable() throws IllegalStateException {
        if (!mutable) {
            throw new IllegalStateException();
        }
    }
    public void setQos(int qos) {
        checkMutable();
        validateQos(qos);
        this.qos = qos;
    }
    public void setRetained(boolean retained) {
        checkMutable();
        this.retained = retained;
    }
    public void clearPayload() {
        checkMutable();
        this.payload = new byte[] {};
    }
    public MqttMessage(byte[] payload) {
        setPayload(payload);
    }
    public byte[] getPayload() {
        return payload;
    }
    public boolean isRetained() {
        return retained;
    }
    public int getQos() {
        return qos;
    }
    public String toString() {
        return new String(payload);
    }
    protected void setMutable(boolean mutable) {
        this.mutable = mutable;
    }
    public void setDuplicate(boolean dup) {
        this.dup = dup;
    }
    public boolean isDuplicate() {
        return this.dup;
    }
    public void setId(int messageId) {
        this.messageId = messageId;
    }
    public int getId() {
        return this.messageId;
    }

    public boolean getRetained() {
        return retained;
    }
}

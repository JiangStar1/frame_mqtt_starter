package com.jstart.mqtt;

import com.jstart.mqtt.entity.MqttMessage;

public interface MqttDelMessage {
    void delMqttMessage(String topic, MqttMessage  message);
}

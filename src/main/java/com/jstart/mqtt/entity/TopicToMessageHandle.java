package com.jstart.mqtt.entity;

import com.jstart.mqtt.MqttDelMessage;
import com.jstart.mqtt.lenum.EMqttQos;

public class TopicToMessageHandle {
    /**
     * 处理器上的话题
     */
    private String handelTopic;

    /**
     * 处理器
     */
    private MqttDelMessage mqttDelMessage;

    /**
     * 订阅话题
     */
    private String subscribeTopic;

    /**
     * qps
     */
    private EMqttQos eMqttQos;

    /**
     *
     * @param handelTopic
     * @param mqttDelMessage
     * @param subscribeTopic
     */

    public TopicToMessageHandle(String handelTopic, MqttDelMessage mqttDelMessage, String subscribeTopic,EMqttQos eMqttQos) {
        this.handelTopic = handelTopic;
        this.mqttDelMessage = mqttDelMessage;
        this.subscribeTopic = subscribeTopic;
        this.eMqttQos = eMqttQos;
    }

    public String getHandelTopic() {
        return handelTopic;
    }

    public void setHandelTopic(String handelTopic) {
        this.handelTopic = handelTopic;
    }

    public MqttDelMessage getMqttDelMessage() {
        return mqttDelMessage;
    }

    public void setMqttDelMessage(MqttDelMessage mqttDelMessage) {
        this.mqttDelMessage = mqttDelMessage;
    }

    public String getSubscribeTopic() {
        return subscribeTopic;
    }

    public void setSubscribeTopic(String subscribeTopic) {
        this.subscribeTopic = subscribeTopic;
    }
    public EMqttQos getEMqttQos() {
        return eMqttQos;
    }
    public void setEMqttQos(EMqttQos eMqttQos) {
        this.eMqttQos = eMqttQos;
    }
}

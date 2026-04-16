package com.jstart.mqtt;

import com.jstart.mqtt.lenum.EMqttQos;
import com.jstart.mqtt.entity.MqttMessage;
import com.jstart.mqtt.entity.TopicToMessageHandle;

import java.util.List;

public interface MqttClient {

    /**
     * 连接mqtt服务器
     */
    boolean connect(String broker, String clientId, String userName, String password, int timeout,int keepAlive);

    /**
     * 对客户端clientId的处理
     */
    String delClientId(String clientId);

    /**
     * 订阅，并处理回调
     * @param topic
     * @param qos
     * @param mqttDelMessage
     */
    boolean subscribe(String topic, EMqttQos qos, MqttDelMessage mqttDelMessage);

    /**
     * 取消订阅
     * @param topic
     */
    boolean unsubscribe(String topic);

    /**
     * 发送消息
     * @param pushMessage
     * @param topic
     * @return
     */
    boolean publish(MqttMessage pushMessage, String topic);


    /**
     * 发送文本数据
     * @param message
     * @param qos
     * @param topic
     * @return
     */
    boolean publishStrUtf8(String message, EMqttQos qos,String topic);

    /**
     * 发送16进制文本
     * @param message
     * @param qos
     * @param topic
     * @return
     */
    boolean publishStrHex(String message, EMqttQos qos,String topic);


    /**
     * 回调处理，提前订阅
     * @param prefix
     * @param topicToMessageHandles
     */
    void setCallback(String prefix, List<TopicToMessageHandle> topicToMessageHandles);
}

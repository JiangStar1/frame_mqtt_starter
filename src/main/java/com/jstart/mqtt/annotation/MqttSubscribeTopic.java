package com.jstart.mqtt.annotation;

import com.jstart.mqtt.lenum.EMqttQos;
import org.springframework.stereotype.Component;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 只给类上添加注解
 * 用于扫包
 * 添加mqtt话题订阅
 */
@Target(ElementType.TYPE)
@Component
@Retention(RetentionPolicy.RUNTIME)
public @interface MqttSubscribeTopic {
    /**
     * 话题
     * @return
     */
    String value();

    /**
     * 订阅的qos
     * @return
     */
    EMqttQos qos() default EMqttQos.QOS_0;
}

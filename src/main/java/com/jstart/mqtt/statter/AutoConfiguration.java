package com.jstart.mqtt.statter;

import com.jstart.mqtt.MqttClient;
import com.jstart.mqtt.config.MqttConfig;

import com.jstart.mqtt.core.DefaultMqttClient;
import com.jstart.mqtt.core.RunMqttClient;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(MqttConfig.class)
public class AutoConfiguration {

    /**
     * 注册mqtt服务器
     * @param
     * @return
     */
    @Bean
    @ConditionalOnMissingBean(MqttClient.class)
    public MqttClient exampleService() {
        return new DefaultMqttClient();
    }

    /**
     * 自动运行mqtt
     */
    @Bean
    public RunMqttClient runMqttClient(MqttConfig properties,MqttClient mqttClient,ApplicationContext applicationContext){
        return new RunMqttClient(properties,mqttClient, applicationContext);
    }
}
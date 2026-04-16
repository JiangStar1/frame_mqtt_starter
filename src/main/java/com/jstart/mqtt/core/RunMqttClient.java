package com.jstart.mqtt.core;

import com.jstart.mqtt.MqttClient;
import com.jstart.mqtt.MqttDelMessage;
import com.jstart.mqtt.annotation.MqttSubscribeTopic;
import com.jstart.mqtt.config.MqttConfig;
import com.jstart.mqtt.entity.TopicToMessageHandle;
import com.jstart.mqtt.lenum.EMqttMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.ApplicationContext;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class RunMqttClient implements CommandLineRunner {
    public final MqttClient mqttClient;
    public final ApplicationContext applicationContext;
    public final MqttConfig mqttConfig;
    public RunMqttClient(MqttConfig properties,MqttClient mqttClient, ApplicationContext applicationContext) {
        this.mqttConfig = properties;
        this.mqttClient = mqttClient;
        this.applicationContext = applicationContext;
    }
    private static final Logger log = LoggerFactory.getLogger(RunMqttClient.class);
    private static final List<TopicToMessageHandle> list=new CopyOnWriteArrayList<>();

    @Override
    public void run(String... args) throws Exception {
        //对MqttSubscribeTopic注解进行扫包，获取注解信息和类信息
        String[] beanNames = applicationContext.getBeanNamesForType(Object.class);

        for (String beanName : beanNames) {
            Class<?> beanType = applicationContext.getType(beanName);
            if (beanType == null) continue;
            // 检查该 Bean 类是否被 @MqttSubscribeTopic 注解
            if (beanType.isAnnotationPresent(MqttSubscribeTopic.class)) {
                // 检查是否实现了 MqttDelMessage 接口
                if (MqttDelMessage.class.isAssignableFrom(beanType)) {
                    MqttDelMessage action = (MqttDelMessage) applicationContext.getBean(beanName);
                    //获取注解信息
                    MqttSubscribeTopic annotation = beanType.getAnnotation(MqttSubscribeTopic.class);
                    if(EMqttMode.ALL.equals(mqttConfig.getMode())){
                        list.add(new TopicToMessageHandle(annotation.value(), action, joinTopic(mqttConfig.getPrefix(), annotation.value()), annotation.qos()));
                    }else if(EMqttMode.GROUP.equals(mqttConfig.getMode())){
                        String subscribeTopic = joinTopic("$share/" + mqttConfig.getGroupName() + "/", joinTopic(mqttConfig.getPrefix(), annotation.value()));
                        list.add(new TopicToMessageHandle(annotation.value(), action, subscribeTopic, annotation.qos()));
                    } else if(EMqttMode.CLUSTER.equals(mqttConfig.getMode())){
                        String subscribeTopic = joinTopic("$queue/", joinTopic(mqttConfig.getPrefix(), annotation.value()));
                        list.add(new TopicToMessageHandle(annotation.value(), action, subscribeTopic, annotation.qos()));
                    }
                } else {
                    // 没有实现 MqttDelMessage 接口的类
                    log.error("{} no implement {} interface", beanType.getName(), MqttDelMessage.class.getName());
                }
            }
        }

        int count = 0;
        while (!mqttClient.connect(mqttConfig.getBroker(), mqttClient.delClientId(mqttConfig.getClientId()), mqttConfig.getUsername(), mqttConfig.getPassword(), mqttConfig.getTimeout(), mqttConfig.getKeepAlive())) {
            count++;
            log.error("connect mqtt error,count:{}", count);
            Thread.sleep(count*1000);
        }
        log.info("connect mqtt success,model:{}",mqttConfig.getMode());
        //是否自己处理回调
        mqttClient.setCallback(normalizePrefix(mqttConfig.getPrefix()), list);
    }

    private static String normalizePrefix(String prefix) {
        if (prefix == null) {
            return "";
        }
        String p = prefix.trim();
        if (p.isEmpty() || "/".equals(p)) {
            return "";
        }
        while (p.endsWith("//")) {
            p = p.substring(0, p.length() - 1);
        }
        return p.endsWith("/") ? p : (p + "/");
    }

    private static String joinTopic(String prefix, String topic) {
        String p = normalizePrefix(prefix);
        String t = topic == null ? "" : topic.trim();
        if (p.isEmpty()) {
            return t;
        }
        if (t.startsWith("/") && p.endsWith("/")) {
            return p.substring(0, p.length() - 1) + t;
        }
        return p + t;
    }
}

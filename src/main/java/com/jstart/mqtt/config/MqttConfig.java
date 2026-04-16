package com.jstart.mqtt.config;


import com.jstart.mqtt.lenum.EMqttMode;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "mqtt")
public class MqttConfig {
    /**
     * mqtt连接地址
     */
    private String broker;
    /**
     * mqtt用户名
     */
    private String username= "";
    /**
     * mqtt密码
     */
    private String password= "";

    /**
     * 统一前缀，已 / 结束
     */
    private String prefix="";

    /**
     * 组名
     */
    private String groupName="";

    /**
     * 模式
     */
    private EMqttMode mode=EMqttMode.ALL;


    /**
     * mqtt客户端id
     */
    private String clientId="";
    /**
     * mqtt连接超时时间
     */
    private int timeout=10;
    /**
     * mqtt心跳时间
     */
    private int keepAlive=20;

    public MqttConfig(String broker, String username, String password, String clientId, int timeout, int keepAlive) {
        this.broker = broker;
        this.username = username;
        this.password = password;
        this.clientId = clientId;
        this.timeout = timeout;
        this.keepAlive = keepAlive;
    }
    public MqttConfig() {
    }

    public String getBroker() {
        return broker;
    }

    public void setBroker(String broker) {
        this.broker = broker;
    }

    public String getUsername() {
        return username;
    }

    public void setUsername(String username) {
        this.username = username;
    }

    public String getPassword() {
        return password;
    }

    public void setPassword(String password) {
        this.password = password;
    }

    public String getClientId() {
        return clientId;
    }

    public void setClientId(String clientId) {
        this.clientId = clientId;
    }

    public int getTimeout() {
        return timeout;
    }

    public void setTimeout(int timeout) {
        this.timeout = timeout;
    }

    public int getKeepAlive() {
        return keepAlive;
    }

    public void setKeepAlive(int keepAlive) {
        this.keepAlive = keepAlive;
    }

    public String getPrefix() {
        return prefix;
    }
    public void setPrefix(String prefix) {
        this.prefix = prefix;
    }

    public String getGroupName() {
        return groupName;
    }

    public void setGroupName(String groupName) {
        this.groupName = groupName;
    }

    public EMqttMode getMode() {
        return mode;
    }

    public void setMode(EMqttMode mode) {
        this.mode = mode;
    }
}

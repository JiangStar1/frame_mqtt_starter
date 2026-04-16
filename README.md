# frame_mqtt_starter

基于 Spring Boot 和 Netty 的 MQTT 客户端自动配置启动器，提供简洁的注解驱动方式来订阅和处理 MQTT 消息。

## 特性

- 🚀 **自动配置**：基于 Spring Boot AutoConfiguration，开箱即用
- 📝 **注解驱动**：使用 `@MqttSubscribeTopic` 注解快速订阅主题
- 🔄 **多种模式**：支持 ALL、GROUP（共享订阅）、CLUSTER（集群唯一）三种模式
- 💪 **基于 Netty**：使用 Netty MQTT 编解码器，高性能可靠
- 🎯 **灵活 QoS**：支持 QoS 0/1/2 三个等级
- 🔧 **可配置**：通过 application.yml/properties 灵活配置

## 环境要求

- Java 17+
- Spring Boot 3.x
- Maven 3.6+

## 安装

### Maven

在你的 Spring Boot 项目的 `pom.xml` 中添加依赖：
```xml
<dependency>
    <groupId>com.jstart</groupId>
    <artifactId>frame_mqtt_starter</artifactId>
    <version>0.0.1-SNAPSHOT</version>
</dependency>
```
### 添加 Netty 依赖

由于 Netty 依赖设置为 optional，你需要在项目中显式添加：
```xml
<dependency>
    <groupId>io.netty</groupId> 
    <artifactId>netty-codec-mqtt</artifactId>
</dependency>
<dependency>
  <groupId>io.netty</groupId> 
  <artifactId>netty-transport</artifactId> 
</dependency> 
<dependency> 
  <groupId>io.netty</groupId> 
  <artifactId>netty-handler</artifactId> 
</dependency>
```

## 配置

在 `application.yml` 或 `application.properties` 中配置 MQTT 连接信息：

### application.yml 示例
```yml
mqtt: 
  broker: tcp://localhost:1883 # MQTT 服务器地址（必填） 
  username: admin # 用户名（可选） password: password # 密码（可选） 
  client-id: my-client-${random.value} # 客户端 ID（可选，建议使用随机值避免冲突） 
  timeout: 10 # 连接超时时间（秒，默认 10） 
  keep-alive: 20 # 心跳间隔（秒，默认 20） 
  prefix: /myapp/ # 主题前缀（可选，会自动添加 / 后缀）
  mode: ALL # 订阅模式：ALL/GROUP/CLUSTER（默认 ALL） 
  group-name: group1 # 组名（仅在 GROUP 模式下使用）
```
## 订阅模式说明
## 订阅模式说明

| 模式 | 说明 | 主题格式 | 使用场景 |
|------|------|----------|----------|
| `ALL` | 所有客户端都会收到消息 | `{prefix}{topic}` | 广播通知 |
| `GROUP` | 同组内负载均衡，只有一个客户端收到 | `$share/{group-name}/{prefix}{topic}` | 分布式任务处理 |
| `CLUSTER` | 集群内唯一消费，只有一个客户端收到 | `$queue/{prefix}{topic}` | 独占消费 |

## 快速开始

### 1. 创建消息处理器

实现 `MqttDelMessage` 接口，并使用 `@MqttSubscribeTopic` 注解标记要订阅的主题：

```java
import com.jstart.mqtt.MqttDelMessage;
import com.jstart.mqtt.annotation.MqttSubscribeTopic;
import com.jstart.mqtt.entity.MqttMessage;
import org.springframework.stereotype.Component;
@Component
@MqttSubscribeTopic(value = "sensor/temperature", qos = EMqttQos.QOS_1)
public class TemperatureHandler implements MqttDelMessage {
@Override
public void delMqttMessage(String topic, MqttMessage message) {
    String payload = new String(message.getPayload());
    System.out.println("收到温度数据 - 主题: " + topic + ", 数据: " + payload);
    // 处理你的业务逻辑
  }
}
```

### 3. 发送消息

注入 `MqttClient` 来发送消息
```java
import com.jstart.mqtt.MqttClient; import com.jstart.mqtt.entity.MqttMessage; import com.jstart.mqtt.lenum.EMqttQos; import org.springframework.beans.factory.annotation.Autowired; import org.springframework.stereotype.Service;
@Service public class MessagePublisher {
@Autowired
private MqttClient mqttClient;

/**
 * 发送字节数组消息
 */
public void sendBytes() {
    MqttMessage message = new MqttMessage();
    message.setPayload("Hello MQTT".getBytes());
    message.setQos(EMqttQos.QOS_1.getValue());
    
    boolean success = mqttClient.publish(message, "test/topic");
    System.out.println("发送结果: " + success);
}

/**
 * 发送 UTF-8 文本消息
 */
public void sendText() {
    boolean success = mqttClient.publishStrUtf8(
        "你好，世界！", 
        EMqttQos.QOS_1, 
        "chat/message"
    );
    System.out.println("发送结果: " + success);
}

/**
 * 发送十六进制字符串消息
 */
public void sendHex() {
    boolean success = mqttClient.publishStrHex(
        "48656C6C6F",  // "Hello" 的十六进制
        EMqttQos.QOS_0, 
        "hex/data"
    );
    System.out.println("发送结果: " + success);
}
}
```
## API 参考

### MqttClient 接口

| 方法 | 说明 | 参数 | 返回值 |
|------|------|------|--------|
| `connect()` | 连接 MQTT 服务器 | broker, clientId, userName, password, timeout, keepAlive | boolean |
| `subscribe()` | 订阅主题并设置回调 | topic, qos, mqttDelMessage | boolean |
| `unsubscribe()` | 取消订阅 | topic | boolean |
| `publish()` | 发送消息 | MqttMessage, topic | boolean |
| `publishStrUtf8()` | 发送 UTF-8 文本 | message, qos, topic | boolean |
| `publishStrHex()` | 发送十六进制文本 | message, qos, topic | boolean |
| `setCallback()` | 设置回调处理器 | prefix, topicToMessageHandles | void |

### @MqttSubscribeTopic 注解

| 属性 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `value` | String | - | 要订阅的主题（必填） |
| `qos` | EMqttQos | QOS_0 | 服务质量等级 |

### EMqttQos 枚举

| 值 | 说明 |
|----|------|
| `QOS_0` | 最多一次，不保证送达 |
| `QOS_1` | 至少一次，保证送达但可能重复 |
| `QOS_2` | 恰好一次，保证送达且不重复 |

### MqttMessage 类

| 方法 | 说明 |
|------|------|
| `setPayload(byte[])` | 设置消息负载 |
| `getPayload()` | 获取消息负载 |
| `setQos(int)` | 设置 QoS 等级 (0-2) |
| `getQos()` | 获取 QoS 等级 |
| `setRetained(boolean)` | 设置保留标志 |
| `isRetained()` | 是否保留消息 |

## 高级用法

### 动态订阅主题
```java
import com.jstart.mqtt.MqttClient;
import com.jstart.mqtt.MqttDelMessage;
import com.jstart.mqtt.entity.MqttMessage;
import com.jstart.mqtt.lenum.EMqttQos;
import org.springframework.beans.factory.annotation.Autowired; import org.springframework.stereotype.Service;
@Service public class DynamicSubscriber {
@Autowired
private MqttClient mqttClient;

public void subscribeDynamicTopic(String topic) {
    mqttClient.subscribe(topic, EMqttQos.QOS_1, new MqttDelMessage() {
        @Override
        public void delMqttMessage(String topic, MqttMessage message) {
            System.out.println("动态订阅收到消息: " + new String(message.getPayload()));
        }
    });
}

public void unsubscribeTopic(String topic) {
    mqttClient.unsubscribe(topic);
}
}
```
### 自定义客户端 ID 处理

如果需要自定义客户端 ID 的处理逻辑，可以扩展默认的客户端实现。

### 主题前缀管理

配置 `prefix` 后，所有订阅的主题都会自动添加前缀：
```yml
mqtt: 
  prefix: /production/
```
```java
// 实际订阅的主题将是: /production/sensor/data
@MqttSubscribeTopic(value = "sensor/data")
```

## 示例项目

完整的示例请参考：[示例代码链接]

## 常见问题

### 1. 连接失败

- 检查 MQTT 服务器地址和端口是否正确
- 确认用户名和密码是否正确
- 检查网络连接和防火墙设置

### 2. 消息未收到

- 确认主题名称是否正确（注意前缀）
- 检查 QoS 设置是否匹配
- 确认订阅模式是否符合预期

### 3. 客户端 ID 冲突

- 使用 `${random.value}` 生成随机客户端 ID
- 或在不同实例中使用不同的客户端 ID

### 4. GROUP 模式不生效

- 确保设置了 `group-name`
- 确认 MQTT 服务器支持共享订阅（$share）

## 技术栈

- **Spring Boot**: 3.2.0
- **Netty**: 由 Spring Boot BOM 管理
- **SLF4J**: 日志门面
- **Java**: 17+

## 许可证

本项目采用 MIT 许可证。

## 贡献

欢迎提交 Issue 和 Pull Request！

## 联系方式

如有问题或建议，请通过以下方式联系：
- GitHub Issues
- Email: jstartcarrot@gmail.com

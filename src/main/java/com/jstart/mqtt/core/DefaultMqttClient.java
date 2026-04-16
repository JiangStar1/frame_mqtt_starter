package com.jstart.mqtt.core;

import com.jstart.mqtt.MqttClient;
import com.jstart.mqtt.MqttDelMessage;
import com.jstart.mqtt.lenum.EMqttQos;
import com.jstart.mqtt.entity.MqttMessage;
import com.jstart.mqtt.entity.TopicToMessageHandle;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.mqtt.*;
import io.netty.util.ReferenceCountUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;


public class DefaultMqttClient implements MqttClient, DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(DefaultMqttClient.class);

    private volatile String clientId;
    private volatile String username;
    private volatile String password;
    private volatile String broker;
    private volatile int timeoutSeconds;
    private volatile int keepAliveSeconds;

    private volatile Channel channel;
    private volatile Bootstrap bootstrap;
    private volatile EventLoopGroup eventLoopGroup;
    private volatile ScheduledFuture<?> pingTask;

    private final AtomicInteger packetIdGenerator = new AtomicInteger(1);
    private final AtomicBoolean reconnecting = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private final ConcurrentMap<Integer, CompletableFuture<MqttConnAckMessage>> pendingConnAck = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, CompletableFuture<MqttSubAckMessage>> pendingSubAck = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, CompletableFuture<MqttUnsubAckMessage>> pendingUnsubAck = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, CompletableFuture<io.netty.handler.codec.mqtt.MqttMessage>> pendingPubAck = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, CompletableFuture<io.netty.handler.codec.mqtt.MqttMessage>> pendingPubComp = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, InboundQos2Publish> inboundQos2PublishCache = new ConcurrentHashMap<>();

    private volatile String callbackPrefix = "";
    private volatile List<TopicToMessageHandle> callbackTopicHandlers = List.of();
    private final CopyOnWriteArrayList<DirectSubscription> directSubscriptions = new CopyOnWriteArrayList<>();

    /**
     * 连接 mqtt 服务端（MQTT 3.1.1 / TCP），connect 会阻塞直到收到 CONNACK 或超时。
     */
    @Override
    public boolean connect(String broker, String clientId, String userName, String password, int timeout, int keepAlive) {
        this.broker = broker;
        this.clientId = clientId;
        this.username = userName;
        this.password = password;
        this.timeoutSeconds = Math.max(timeout, 1);
        this.keepAliveSeconds = Math.max(keepAlive, 1);
        this.closed.set(false);

        List<URI> brokerUris = normalizeBrokerUris(broker);
        if (brokerUris.isEmpty()) {
            log.error("mqtt broker is empty");
            return false;
        }

        ensureBootstrap();

        for (URI uri : brokerUris) {
            if (!Objects.equals(uri.getScheme(), "tcp")) {
                log.warn("skip unsupported mqtt broker scheme: {}", uri);
                continue;
            }
            boolean ok = connectSingleBroker(uri);
            if (ok) {
                return true;
            }
        }
        return false;
    }

    @Override
    public String delClientId(String clientId) {
        return clientId + "_" + UUID.randomUUID();
    }

    private void tryReconnectAsync() {
        if (closed.get()) {
            return;
        }
        if (!reconnecting.compareAndSet(false, true)) {
            return;
        }
        Thread t = new Thread(() -> {
            int count = 0;
            while (!closed.get() && !isConnected()) {
                count++;
                try {
                    boolean ok = connect(broker, clientId, username, password, timeoutSeconds, keepAliveSeconds);
                    if (ok) {
                        count = 0;
                        if (!callbackTopicHandlers.isEmpty()) {
                            subscribeCallbackTopics(callbackTopicHandlers);
                        }
                        if (!directSubscriptions.isEmpty()) {
                            directSubscriptions.forEach(s -> subscribeInternal(s.topicFilter(), s.qos()));
                        }
                        break;
                    }
                } catch (Exception e) {
                    log.error("MQTT reconnect exception, attempt={}, cause={}", count, e.getMessage());
                }
                try {
                    Thread.sleep(Math.min(count, 30) * 1000L);
                } catch (InterruptedException ignored) {
                }
            }
            reconnecting.set(false);
        }, "mqtt-reconnect-" + safeThreadName(clientId));
        t.setDaemon(true);
        t.start();
    }

    /**
     * 判断发布的主题是否匹配订阅的过滤器
     *
     * @param topic  发布的主题（不能含 + 或 #）
     * @param filter 订阅的过滤器（可含 + 或 #）
     * @return 是否匹配
     */
    private static boolean matches(String topic, String filter) {
        if (topic == null || filter == null) {
            return false;
        }

        // 发布的主题不能包含通配符
        if (topic.contains("+") || topic.contains("#")) {
            return false; // 非法发布主题
        }

        String[] topicLevels = topic.split("/", -1); // 保留空段
        String[] filterLevels = filter.split("/", -1);

        int topicIndex = 0;
        int filterIndex = 0;

        while (filterIndex < filterLevels.length) {
            String f = filterLevels[filterIndex];

            if ("#".equals(f)) {
                // # 必须在最后，匹配剩余所有层级
                return true;
            } else if ("+".equals(f)) {
                // + 匹配任意单层
                if (topicIndex >= topicLevels.length) {
                    return false; // 层级数不匹配
                }
                topicIndex++;
                filterIndex++;
            } else {
                // 普通字符串，必须完全相等
                if (topicIndex >= topicLevels.length || !f.equals(topicLevels[topicIndex])) {
                    return false;
                }
                topicIndex++;
                filterIndex++;
            }
        }

        // 过滤器结束，topic 也必须结束（层级数一致）
        return topicIndex == topicLevels.length;
    }

    /**
     * 发送UTF-8编码的消息
     * @param message
     * @param qos
     * @param topic
     * @return
     */
    @Override
    public boolean publishStrUtf8(String message, EMqttQos qos,String topic){
        MqttMessage mqttMessage = new MqttMessage();
        mqttMessage.setPayload(message.getBytes(StandardCharsets.UTF_8));
        mqttMessage.setQos(qos.getValue());
        return publish(mqttMessage, topic);
    }

    /**
     * 发送16进制消息
     * @param message
     * @param qos
     * @param topic
     * @return
     */
    @Override
    public boolean publishStrHex(String message, EMqttQos qos,String topic){
        message = message.replace(" ", "");
        int len = message.length();
        if (len % 2 != 0)
            return false;
        byte[] bufD = new byte[len / 2];
        byte[] tmpBuf = message.getBytes();
        int i = 0, j = 0;
        for (i = 0; i < len; i++) {
            if (tmpBuf[i] >= 0x30 && tmpBuf[i] <= 0x39)
                tmpBuf[i] -= 0x30;
            else if (tmpBuf[i] >= 0x41 && tmpBuf[i] <= 0x46)
                tmpBuf[i] -= 0x37;
            else if (tmpBuf[i] >= 0x61 && tmpBuf[i] <= 0x66)
                tmpBuf[i] -= 0x57;
            else
                tmpBuf[i] = 0xF;
        }
        for (i = 0, j = 0; i < len; i += 2, j++) {
            bufD[j] = (byte) ((tmpBuf[i] << 4) | tmpBuf[i + 1]);
        }
        MqttMessage mqttMessage = new MqttMessage();
        mqttMessage.setPayload(bufD);
        mqttMessage.setQos(qos.getValue());
        return publish(mqttMessage, topic);
    }

    /**
     * 发送MqttMessage
     * @param pushMessage
     * @param topic
     * @return
     */
    @Override
    public synchronized boolean publish(MqttMessage pushMessage,String topic) {
        if (!isConnected()) {
            return false;
        }

        MqttQoS qos = toNettyQos(pushMessage.getQos());
        int packetId = qos == MqttQoS.AT_MOST_ONCE ? 0 : nextPacketId();

        ByteBuf payload = Unpooled.wrappedBuffer(pushMessage.getPayload());
        MqttPublishMessage publishMessage = MqttMessageBuilders.publish()
                .topicName(topic)
                .qos(qos)
                .retained(pushMessage.getRetained())
                .messageId(packetId)
                .payload(payload)
                .build();

        Channel ch = this.channel;
        if (ch == null || !ch.isActive()) {
            ReferenceCountUtil.release(publishMessage);
            return false;
        }

        try {
            if (qos == MqttQoS.AT_LEAST_ONCE) {
                pendingPubAck.put(packetId, new CompletableFuture<>());
            } else if (qos == MqttQoS.EXACTLY_ONCE) {
                pendingPubComp.put(packetId, new CompletableFuture<>());
            }
            ch.writeAndFlush(publishMessage);
            return true;
        } catch (Exception e) {
            log.error("publish error:", e);
            return false;
        }
    }

    @Override
    public void setCallback(String prefix,List<TopicToMessageHandle> topicToMessageHandles) {
        this.callbackPrefix = prefix == null ? "" : prefix;
        this.callbackTopicHandlers = topicToMessageHandles == null ? List.of() : List.copyOf(topicToMessageHandles);

        if (callbackTopicHandlers.isEmpty()) {
            return;
        }

        subscribeCallbackTopics(callbackTopicHandlers);
    }

    /**
     * 定阅，并处理回调
     * @param topic
     * @param qos
     * @param mqttDelMessage
     */
    @Override
    public boolean subscribe(String topic,EMqttQos qos,MqttDelMessage mqttDelMessage) {
        if (topic == null || topic.isBlank() || mqttDelMessage == null) {
            return false;
        }
        directSubscriptions.add(new DirectSubscription(topic, qos == null ? EMqttQos.QOS_0 : qos, mqttDelMessage));
        if (!isConnected()) {
            return true;
        }
        return subscribeInternal(topic, qos == null ? EMqttQos.QOS_0 : qos);
    }
    /**
     * 取消订阅
     */
    @Override
    public boolean unsubscribe(String topic) {
        if (topic == null || topic.isBlank()) {
            return false;
        }
        directSubscriptions.removeIf(s -> s.topicFilter().equals(topic));

        if (!isConnected()) {
            return true;
        }
        return unsubscribeInternal(topic);
    }

    private boolean connectSingleBroker(URI brokerUri) {
        closeChannelIfPresent();

        String host = brokerUri.getHost();
        int port = brokerUri.getPort() > 0 ? brokerUri.getPort() : 1883;
        if (host == null || host.isBlank()) {
            log.error("invalid mqtt broker uri: {}", brokerUri);
            return false;
        }

        Duration timeout = Duration.ofSeconds(timeoutSeconds);
        int connectPacketId = nextPacketId();
        CompletableFuture<MqttConnAckMessage> connAckFuture = new CompletableFuture<>();
        pendingConnAck.put(connectPacketId, connAckFuture);

        MqttConnectMessage connectMessage = buildConnectMessage();

        Bootstrap b = this.bootstrap;
        if (b == null) {
            return false;
        }

        ChannelFuture connectFuture;
        try {
            connectFuture = b.connect(host, port);
            boolean connected = connectFuture.awaitUninterruptibly(timeout.toMillis());
            if (!connected) {
                log.error("tcp connect timeout, broker={}", brokerUri);
                pendingConnAck.remove(connectPacketId);
                return false;
            }
        } catch (Exception e) {
            log.error("tcp connect failed, broker={}, cause={}", brokerUri, e.getMessage());
            pendingConnAck.remove(connectPacketId);
            return false;
        }

        if (!connectFuture.isSuccess()) {
            Throwable cause = connectFuture.cause();
            log.error("tcp connect failed, broker={}, cause={}", brokerUri, cause == null ? "unknown" : cause.getMessage());
            pendingConnAck.remove(connectPacketId);
            return false;
        }

        Channel ch = connectFuture.channel();
        this.channel = ch;
        ch.writeAndFlush(connectMessage);

        MqttConnAckMessage connAck;
        try {
            connAck = connAckFuture.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            pendingConnAck.remove(connectPacketId);
            log.error("wait CONNACK timeout, broker={}, cause={}", brokerUri, e.getMessage());
            closeChannelIfPresent();
            return false;
        }

        pendingConnAck.remove(connectPacketId);
        if (connAck.variableHeader().connectReturnCode() != MqttConnectReturnCode.CONNECTION_ACCEPTED) {
            log.error("mqtt connect rejected, broker={}, code={}", brokerUri, connAck.variableHeader().connectReturnCode());
            closeChannelIfPresent();
            return false;
        }

        log.info("mqtt connect success, broker={}, clientId={}", brokerUri, clientId);
        startPing();
        return true;
    }

    private void ensureBootstrap() {
        if (bootstrap != null && eventLoopGroup != null) {
            return;
        }
        synchronized (this) {
            if (bootstrap != null && eventLoopGroup != null) {
                return;
            }
            this.eventLoopGroup = new NioEventLoopGroup(1);
            this.bootstrap = new Bootstrap()
                    .group(eventLoopGroup)
                    .channel(NioSocketChannel.class)
                    .option(ChannelOption.TCP_NODELAY, true)
                    .handler(new ChannelInitializer<>() {
                        @Override
                        protected void initChannel(Channel ch) {
                            ChannelPipeline p = ch.pipeline();
                            p.addLast("mqttDecoder", new MqttDecoder());
                            p.addLast("mqttEncoder", MqttEncoder.INSTANCE);
                            p.addLast("mqttHandler", new NettyMqttHandler(DefaultMqttClient.this));
                        }
                    });
        }
    }

    private void startPing() {
        stopPing();
        Channel ch = this.channel;
        if (ch == null || !ch.isActive()) {
            return;
        }

        int intervalSeconds = Math.max(keepAliveSeconds / 2, 1);
        this.pingTask = ch.eventLoop().scheduleAtFixedRate(() -> {
            Channel c = this.channel;
            if (c == null || !c.isActive()) {
                return;
            }
            c.writeAndFlush(io.netty.handler.codec.mqtt.MqttMessage.PINGREQ);
        }, intervalSeconds, intervalSeconds, TimeUnit.SECONDS);
    }

    private void stopPing() {
        ScheduledFuture<?> task = this.pingTask;
        if (task != null) {
            task.cancel(false);
            this.pingTask = null;
        }
    }

    private void closeChannelIfPresent() {
        stopPing();
        Channel ch = this.channel;
        this.channel = null;
        if (ch != null) {
            try {
                ch.close();
            } catch (Exception ignored) {
            }
        }
    }

    private boolean isConnected() {
        Channel ch = this.channel;
        return ch != null && ch.isActive();
    }

    private MqttConnectMessage buildConnectMessage() {
        MqttMessageBuilders.ConnectBuilder builder = MqttMessageBuilders.connect()
                .protocolVersion(MqttVersion.MQTT_3_1_1)
                .clientId(clientId == null ? "" : clientId)
                .keepAlive(keepAliveSeconds)
                .cleanSession(true);

        if (username != null && !username.trim().isEmpty()) {
            builder.hasUser(true).username(username.trim());
        }
        if (password != null && !password.isEmpty()) {
            builder.hasPassword(true).password(password.getBytes(StandardCharsets.UTF_8));
        }
        return builder.build();
    }

    private boolean subscribeCallbackTopics(List<TopicToMessageHandle> handlers) {
        if (!isConnected()) {
            return true;
        }
        handlers.forEach(this::subscribeCallbackTopic);
        return true;
    }

    private void subscribeCallbackTopic(TopicToMessageHandle item) {
        if (item == null) {
            return;
        }
        subscribeInternal(item.getSubscribeTopic(), item.getEMqttQos());
        log.info("subscribe topic:{}", item.getSubscribeTopic());
    }

    private boolean subscribeInternal(String topicFilter, EMqttQos qos) {
        Channel ch = this.channel;
        if (ch == null || !ch.isActive()) {
            return false;
        }
        int packetId = nextPacketId();
        CompletableFuture<MqttSubAckMessage> future = new CompletableFuture<>();
        pendingSubAck.put(packetId, future);

        MqttSubscribeMessage msg = MqttMessageBuilders.subscribe()
                .messageId(packetId)
                .addSubscription(toNettyQos(qos.getValue()), topicFilter)
                .build();
        ch.writeAndFlush(msg);
        return true;
    }

    private boolean unsubscribeInternal(String topicFilter) {
        Channel ch = this.channel;
        if (ch == null || !ch.isActive()) {
            return false;
        }
        int packetId = nextPacketId();
        CompletableFuture<MqttUnsubAckMessage> future = new CompletableFuture<>();
        pendingUnsubAck.put(packetId, future);

        MqttUnsubscribeMessage msg = MqttMessageBuilders.unsubscribe()
                .messageId(packetId)
                .addTopicFilter(topicFilter)
                .build();
        ch.writeAndFlush(msg);
        return true;
    }

    private int nextPacketId() {
        int id = packetIdGenerator.getAndIncrement();
        if (id > 0xFFFF) {
            packetIdGenerator.compareAndSet(id + 1, 1);
            id = packetIdGenerator.getAndIncrement();
        }
        if (id == 0) {
            id = packetIdGenerator.getAndIncrement();
        }
        return id;
    }

    private static MqttQoS toNettyQos(int qos) {
        return switch (qos) {
            case 0 -> MqttQoS.AT_MOST_ONCE;
            case 1 -> MqttQoS.AT_LEAST_ONCE;
            case 2 -> MqttQoS.EXACTLY_ONCE;
            default -> MqttQoS.AT_MOST_ONCE;
        };
    }

    private static boolean isDup(MqttFixedHeader fixedHeader) {
        if (fixedHeader == null) {
            return false;
        }
        try {
            Object v = fixedHeader.getClass().getMethod("isDupFlag").invoke(fixedHeader);
            return v instanceof Boolean b && b;
        } catch (Exception ignored) {
        }
        try {
            Object v = fixedHeader.getClass().getMethod("isDup").invoke(fixedHeader);
            return v instanceof Boolean b && b;
        } catch (Exception ignored) {
        }
        return false;
    }

    private static io.netty.handler.codec.mqtt.MqttMessage buildPubAck(int packetId) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0);
        return MqttMessageFactory.newMessage(fixedHeader, MqttMessageIdVariableHeader.from(packetId), null);
    }

    private static io.netty.handler.codec.mqtt.MqttMessage buildPubRec(int packetId) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBREC, false, MqttQoS.AT_MOST_ONCE, false, 0);
        return MqttMessageFactory.newMessage(fixedHeader, MqttMessageIdVariableHeader.from(packetId), null);
    }

    private static io.netty.handler.codec.mqtt.MqttMessage buildPubRel(int packetId) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBREL, false, MqttQoS.AT_LEAST_ONCE, false, 0);
        return MqttMessageFactory.newMessage(fixedHeader, MqttMessageIdVariableHeader.from(packetId), null);
    }

    private static io.netty.handler.codec.mqtt.MqttMessage buildPubComp(int packetId) {
        MqttFixedHeader fixedHeader = new MqttFixedHeader(MqttMessageType.PUBCOMP, false, MqttQoS.AT_MOST_ONCE, false, 0);
        return MqttMessageFactory.newMessage(fixedHeader, MqttMessageIdVariableHeader.from(packetId), null);
    }

    private static String safeThreadName(String s) {
        if (s == null || s.isBlank()) {
            return "unknown";
        }
        return s.replaceAll("[^a-zA-Z0-9._-]", "_");
    }

    private static List<URI> normalizeBrokerUris(String broker) {
        if (broker == null || broker.trim().isEmpty()) {
            return List.of();
        }
        List<URI> uris = new ArrayList<>();
        Arrays.stream(broker.split(","))
                .map(String::trim)
                .filter(item -> !item.isEmpty())
                .map(item -> {
                    int commentIndex = item.indexOf('#');
                    if (commentIndex != -1) {
                        item = item.substring(0, commentIndex).trim();
                    }
                    return item;
                })
                .filter(item -> !item.isEmpty())
                .forEach(item -> {
                    String normalized = item.contains("://") ? item : "tcp://" + item;
                    try {
                        uris.add(URI.create(normalized));
                    } catch (Exception e) {
                        log.error("invalid mqtt broker uri: {}", item);
                    }
                });
        return uris;
    }

    private void handleInboundPublish(MqttPublishMessage publishMessage) {
        String topic = publishMessage.variableHeader().topicName();
        int packetId = publishMessage.variableHeader().packetId();
        MqttQoS qos = publishMessage.fixedHeader().qosLevel();
        boolean retained = publishMessage.fixedHeader().isRetain();
        boolean dup = isDup(publishMessage.fixedHeader());

        byte[] payloadBytes;
        ByteBuf payload = publishMessage.payload();
        payloadBytes = new byte[payload.readableBytes()];
        payload.getBytes(payload.readerIndex(), payloadBytes);

        if (qos == MqttQoS.EXACTLY_ONCE) {
            // QoS2：先缓存 PUBLISH，等待 PUBREL 再投递业务，避免重复投递（Exactly once 的关键语义）
            inboundQos2PublishCache.put(packetId, new InboundQos2Publish(topic, payloadBytes, retained, dup, qos.value()));
            Channel ch = this.channel;
            if (ch != null && ch.isActive()) {
                ch.writeAndFlush(buildPubRec(packetId));
            }
            return;
        }

        deliverToHandlers(topic, payloadBytes, qos.value(), retained, dup, packetId);

        Channel ch = this.channel;
        if (ch != null && ch.isActive() && qos == MqttQoS.AT_LEAST_ONCE) {
            ch.writeAndFlush(buildPubAck(packetId));
        }
    }

    private void handleInboundPubRel(io.netty.handler.codec.mqtt.MqttMessage pubRelMessage) {
        if (!(pubRelMessage.variableHeader() instanceof MqttMessageIdVariableHeader header)) {
            return;
        }
        int packetId = header.messageId();
        InboundQos2Publish cached = inboundQos2PublishCache.remove(packetId);
        if (cached != null) {
            // QoS2：收到 PUBREL 才真正投递业务，然后回 PUBCOMP 完成握手
            deliverToHandlers(cached.topic(), cached.payload(), cached.qos(), cached.retained(), cached.dup(), packetId);
        }
        Channel ch = this.channel;
        if (ch != null && ch.isActive()) {
            ch.writeAndFlush(buildPubComp(packetId));
        }
    }

    private void deliverToHandlers(String topic, byte[] payloadBytes, int qos, boolean retained, boolean dup, int packetId) {
        if (!callbackTopicHandlers.isEmpty()) {
            String prefix = callbackPrefix == null ? "" : callbackPrefix;
            String noPrefixTopic = topic;
            if (!prefix.isEmpty() && topic.startsWith(prefix)) {
                noPrefixTopic = topic.substring(prefix.length());
            }
            String finalNoPrefixTopic = noPrefixTopic;
            callbackTopicHandlers.parallelStream()
                    .filter(item -> matches(normalizeForMatch(finalNoPrefixTopic), normalizeForMatch(item.getHandelTopic())))
                    .forEach(item -> {
                        try {
                            item.getMqttDelMessage().delMqttMessage(finalNoPrefixTopic, toFrameworkMessage(payloadBytes, qos, retained, dup, packetId));
                        } catch (Exception e) {
                            log.error("delMqttMessage error:", e);
                        }
                    });
        }

        if (!directSubscriptions.isEmpty()) {
            directSubscriptions.forEach(s -> {
                if (!matches(normalizeForMatch(topic), normalizeForMatch(s.topicFilter()))) {
                    return;
                }
                try {
                    s.handler().delMqttMessage(topic, toFrameworkMessage(payloadBytes, qos, retained, dup, packetId));
                } catch (Exception e) {
                    log.error("direct subscription handler error:", e);
                }
            });
        }
    }

    private static MqttMessage toFrameworkMessage(byte[] payloadBytes, int qos, boolean retained, boolean dup, int packetId) {
        MqttMessage m = new MqttMessage();
        m.setPayload(payloadBytes);
        m.setQos(qos);
        m.setRetained(retained);
        m.setDuplicate(dup);
        m.setId(packetId);
        return m;
    }

    private static String normalizeForMatch(String topic) {
        if (topic == null) {
            return "";
        }
        String t = topic.trim();
        if (t.startsWith("/")) {
            return t.substring(1);
        }
        return t;
    }

    void handleInboundMessage(io.netty.handler.codec.mqtt.MqttMessage msg) {
        try {
            if (msg == null) {
                return;
            }
            MqttMessageType type = msg.fixedHeader().messageType();
            switch (type) {
                case CONNACK -> {
                    MqttConnAckMessage connAck = (MqttConnAckMessage) msg;
                    pendingConnAck.values().forEach(f -> f.complete(connAck));
                }
                case SUBACK -> {
                    MqttSubAckMessage subAck = (MqttSubAckMessage) msg;
                    CompletableFuture<MqttSubAckMessage> f = pendingSubAck.remove(subAck.variableHeader().messageId());
                    if (f != null) {
                        f.complete(subAck);
                    }
                }
                case UNSUBACK -> {
                    MqttUnsubAckMessage unsubAck = (MqttUnsubAckMessage) msg;
                    CompletableFuture<MqttUnsubAckMessage> f = pendingUnsubAck.remove(unsubAck.variableHeader().messageId());
                    if (f != null) {
                        f.complete(unsubAck);
                    }
                }
                case PUBLISH -> handleInboundPublish((MqttPublishMessage) msg);
                case PUBACK -> {
                    if (msg.variableHeader() instanceof MqttMessageIdVariableHeader header) {
                        CompletableFuture<io.netty.handler.codec.mqtt.MqttMessage> f = pendingPubAck.remove(header.messageId());
                        if (f != null) {
                            f.complete(msg);
                        }
                    }
                }
                case PUBREC -> {
                    MqttMessageIdVariableHeader header = (MqttMessageIdVariableHeader) msg.variableHeader();
                    int packetId = header.messageId();
                    Channel ch = this.channel;
                    if (ch != null && ch.isActive()) {
                        ch.writeAndFlush(buildPubRel(packetId));
                    }
                }
                case PUBREL -> handleInboundPubRel(msg);
                case PUBCOMP -> {
                    if (msg.variableHeader() instanceof MqttMessageIdVariableHeader header) {
                        CompletableFuture<io.netty.handler.codec.mqtt.MqttMessage> f = pendingPubComp.remove(header.messageId());
                        if (f != null) {
                            f.complete(msg);
                        }
                    }
                }
                case PINGRESP -> {
                }
                default -> {
                }
            }
        } finally {
            // Netty MQTT message（尤其是 PUBLISH）内部可能携带 ByteBuf，这里统一释放，避免内存泄漏
            ReferenceCountUtil.release(msg);
        }
    }

    void handleChannelInactive() {
        stopPing();
        tryReconnectAsync();
    }

    @Override
    public void destroy() {
        closed.set(true);
        closeChannelIfPresent();
        EventLoopGroup g = this.eventLoopGroup;
        this.eventLoopGroup = null;
        this.bootstrap = null;
        if (g != null) {
            g.shutdownGracefully();
        }
    }

    private record DirectSubscription(String topicFilter, EMqttQos qos, MqttDelMessage handler) {
    }

    private record InboundQos2Publish(String topic, byte[] payload, boolean retained, boolean dup, int qos) {
    }

    private static final class NettyMqttHandler extends SimpleChannelInboundHandler<io.netty.handler.codec.mqtt.MqttMessage> {
        private final DefaultMqttClient client;

        private NettyMqttHandler(DefaultMqttClient client) {
            super(false);
            this.client = client;
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, io.netty.handler.codec.mqtt.MqttMessage msg) {
            client.handleInboundMessage(msg);
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            client.handleChannelInactive();
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.error("mqtt channel exception: {}", cause.getMessage());
            ctx.close();
        }
    }

}

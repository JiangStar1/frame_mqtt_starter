package com.jstart.mqtt.lenum;

public enum EMqttQos {

    QOS_0(0),
    QOS_1(1),
    QOS_2(2);

    private final int value;

    private EMqttQos(int value){
        this.value = value;
    }
    public int getValue(){
        return value;
    }
}

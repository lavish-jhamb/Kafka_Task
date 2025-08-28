package com.example.Taxi_App.service;

import com.example.Taxi_App.model.VehicleSignal;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class SignalProducer {
    private final KafkaTemplate<String, VehicleSignal> template;
    private final String topic;

    public SignalProducer(KafkaTemplate<String, VehicleSignal> template,
                          @Value("${topics.input}") String topic) {
        this.template = template;
        this.topic = topic;
    }

    public void send(VehicleSignal s) {
        template.send(topic, s.vehicleId(), s);
    }
}

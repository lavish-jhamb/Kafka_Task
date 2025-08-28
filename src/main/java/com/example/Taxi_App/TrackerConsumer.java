package com.example.Taxi_App;

import com.example.Taxi_App.model.VehicleDistance;
import com.example.Taxi_App.model.VehicleSignal;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

@Component
public class TrackerConsumer {

    private static final Logger log = LoggerFactory.getLogger(TrackerConsumer.class);

    // per-partition state: last signal & distance per vehicle (only for vehicles of that partition)
    private final Map<String, VehicleSignal> lastByVehicle = new HashMap<>();
    private final Map<String, Double> distByVehicle = new HashMap<>();

    private final KafkaTemplate<String, VehicleDistance> out;
    private final String outputTopic;

    public TrackerConsumer(KafkaTemplate<String, VehicleDistance> out,
                           @Value("${topics.output}") String outputTopic) {
        this.out = out;
        this.outputTopic = outputTopic;
    }

    @KafkaListener(
            topics = "${topics.input}",
            groupId = "taxi-tracker",
            concurrency = "${spring.kafka.listener.concurrency:3}"
    )
    public void onSignal(ConsumerRecord<String, VehicleSignal> rec,
                         Acknowledgment ack,
                         @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                         @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {

        try {
            VehicleSignal s = rec.value();
            String id = s.vehicleId();

            VehicleSignal prev = lastByVehicle.get(id);
            if (prev != null && s.timestamp() >= prev.timestamp()) {
                double add = DistanceCalculator.km(prev, s);
                distByVehicle.merge(id, add, Double::sum);
            } else if (prev == null) {
                distByVehicle.putIfAbsent(id, 0.0);
            }
            lastByVehicle.put(id, s); // update last

            VehicleDistance result = new VehicleDistance(id, round(distByVehicle.get(id)));
            out.send(outputTopic, id, result);
            ack.acknowledge(); // at-least-once processing for this listener
        } catch (Exception e) {
            log.error("Processing failed; will retry (at-least-once semantics).", e);
            // do not ack -> record will be re-delivered
        }
    }

    private static double round(double v) { return Math.round(v * 1000.0) / 1000.0; }
}

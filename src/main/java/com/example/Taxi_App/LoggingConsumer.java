package com.example.Taxi_App;

import com.example.Taxi_App.model.VehicleDistance;
import com.example.Taxi_App.model.VehicleSignal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class LoggingConsumer {
    private static final Logger log = LoggerFactory.getLogger(LoggingConsumer.class);

    @KafkaListener(topics = "${topics.output}", groupId = "taxi-logger")
    public void onDistance(VehicleSignal d) {
        log.info("Vehicle {} total distance = {} km", d.vehicleId(), d.lat() * d.lon());
    }
}

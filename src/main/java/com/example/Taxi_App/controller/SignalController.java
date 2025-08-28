package com.example.Taxi_App.controller;

import com.example.Taxi_App.model.VehicleSignal;
import com.example.Taxi_App.service.SignalProducer;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/signals")
public class SignalController {

    private final SignalProducer producer;
    public SignalController(SignalProducer producer) { this.producer = producer; }

    @PostMapping
    public ResponseEntity<Void> post(@Valid @RequestBody VehicleSignal signal) {
        producer.send(signal);
        return ResponseEntity.accepted().build();
    }
}
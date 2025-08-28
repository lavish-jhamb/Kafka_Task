package com.example.Taxi_App.model;

import jakarta.validation.constraints.*;
import java.time.Instant;

public record VehicleSignal(
        @NotBlank String vehicleId,
        @DecimalMin(value = "-90.0") @DecimalMax(value = "90.0") double lat,
        @DecimalMin(value = "-180.0") @DecimalMax(value = "180.0") double lon,
        @Positive long timestamp // epoch millis (client clock)
) {
    public Instant asInstant() { return Instant.ofEpochMilli(timestamp); }
}

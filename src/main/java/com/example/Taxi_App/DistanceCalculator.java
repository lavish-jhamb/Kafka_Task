package com.example.Taxi_App;

import com.example.Taxi_App.model.VehicleSignal;

public class DistanceCalculator {
    // Haversine distance in kilometers
    public static double km(VehicleSignal a, VehicleSignal b) {
        double R = 6371.0088;
        double dLat = Math.toRadians(b.lat() - a.lat());
        double dLon = Math.toRadians(b.lon() - a.lon());
        double lat1 = Math.toRadians(a.lat());
        double lat2 = Math.toRadians(b.lat());
        double h = Math.sin(dLat/2)*Math.sin(dLat/2)
                + Math.cos(lat1)*Math.cos(lat2)*Math.sin(dLon/2)*Math.sin(dLon/2);
        return 2 * R * Math.asin(Math.sqrt(h));
    }
}

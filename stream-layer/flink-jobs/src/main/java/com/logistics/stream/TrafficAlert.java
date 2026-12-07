package com.logistics.stream;

import java.io.Serializable;
import java.time.Instant;

/**
 * Result model for Task 3: High-Traffic Alert.
 * 
 * Represents an alert triggered when:
 * - Traffic_Status = "Heavy"
 * - Shipment_Status = "In Transit"
 */
public class TrafficAlert implements Serializable {
    
    private static final long serialVersionUID = 1L;

    private String assetId;
    private String trafficStatus;
    private String shipmentStatus;
    private Double latitude;
    private Double longitude;
    private Double waitingTime;
    private long alertTimestamp;
    private String alertTime;
    private String severity;
    private int consecutiveAlerts;  // Track consecutive alerts for state management

    // Default constructor
    public TrafficAlert() {}

    // Full constructor from LogisticsEvent
    public TrafficAlert(LogisticsEvent event, int consecutiveAlerts) {
        this.assetId = event.getAssetId();
        this.trafficStatus = event.getTrafficStatus();
        this.shipmentStatus = event.getShipmentStatus();
        this.latitude = event.getLatitude();
        this.longitude = event.getLongitude();
        this.waitingTime = event.getWaitingTime();
        this.alertTimestamp = System.currentTimeMillis();
        this.alertTime = Instant.ofEpochMilli(alertTimestamp).toString();
        this.consecutiveAlerts = consecutiveAlerts;
        
        // Determine severity based on consecutive alerts and waiting time
        if (consecutiveAlerts >= 5 || (waitingTime != null && waitingTime > 45)) {
            this.severity = "CRITICAL";
        } else if (consecutiveAlerts >= 3 || (waitingTime != null && waitingTime > 30)) {
            this.severity = "HIGH";
        } else {
            this.severity = "MEDIUM";
        }
    }

    // Getters and Setters
    public String getAssetId() {
        return assetId;
    }

    public void setAssetId(String assetId) {
        this.assetId = assetId;
    }

    public String getTrafficStatus() {
        return trafficStatus;
    }

    public void setTrafficStatus(String trafficStatus) {
        this.trafficStatus = trafficStatus;
    }

    public String getShipmentStatus() {
        return shipmentStatus;
    }

    public void setShipmentStatus(String shipmentStatus) {
        this.shipmentStatus = shipmentStatus;
    }

    public Double getLatitude() {
        return latitude;
    }

    public void setLatitude(Double latitude) {
        this.latitude = latitude;
    }

    public Double getLongitude() {
        return longitude;
    }

    public void setLongitude(Double longitude) {
        this.longitude = longitude;
    }

    public Double getWaitingTime() {
        return waitingTime;
    }

    public void setWaitingTime(Double waitingTime) {
        this.waitingTime = waitingTime;
    }

    public long getAlertTimestamp() {
        return alertTimestamp;
    }

    public void setAlertTimestamp(long alertTimestamp) {
        this.alertTimestamp = alertTimestamp;
        this.alertTime = Instant.ofEpochMilli(alertTimestamp).toString();
    }

    public String getAlertTime() {
        return alertTime;
    }

    public String getSeverity() {
        return severity;
    }

    public void setSeverity(String severity) {
        this.severity = severity;
    }

    public int getConsecutiveAlerts() {
        return consecutiveAlerts;
    }

    public void setConsecutiveAlerts(int consecutiveAlerts) {
        this.consecutiveAlerts = consecutiveAlerts;
    }

    @Override
    public String toString() {
        String severityEmoji = "CRITICAL".equals(severity) ? "🚨🚨🚨" : 
                               "HIGH".equals(severity) ? "⚠️⚠️" : "⚠️";
        
        return String.format(
            "%n" +
            "╔══════════════════════════════════════════════════════════════╗%n" +
            "║  %s HIGH-TRAFFIC ALERT %s                            ║%n" +
            "╠══════════════════════════════════════════════════════════════╣%n" +
            "║  🚛 Asset ID: %-46s ║%n" +
            "║  🚦 Traffic Status: %-40s ║%n" +
            "║  📦 Shipment Status: %-39s ║%n" +
            "║  📍 Location: (%.4f, %.4f)                           %n" +
            "║  ⏱️  Waiting Time: %-41.2f ║%n" +
            "║  🔄 Consecutive Alerts: %-36d ║%n" +
            "║  ⚡ Severity: %-46s ║%n" +
            "║  🕐 Alert Time: %-44s ║%n" +
            "╚══════════════════════════════════════════════════════════════╝",
            severityEmoji, severityEmoji,
            assetId,
            trafficStatus,
            shipmentStatus,
            latitude != null ? latitude : 0.0,
            longitude != null ? longitude : 0.0,
            waitingTime != null ? waitingTime : 0.0,
            consecutiveAlerts,
            severity,
            alertTime
        );
    }
}

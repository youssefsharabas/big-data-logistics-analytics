package com.logistics.stream;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;

/**
 * Data model for Logistics Events received from Kafka.
 * 
 * Maps to the Smart Logistics Supply Chain Dataset fields.
 * Used as the input POJO for Flink stream processing.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class LogisticsEvent implements Serializable {
    
    private static final long serialVersionUID = 1L;

    // Primary identifiers
    @JsonProperty("Timestamp")
    private String timestamp;
    
    @JsonProperty("Asset_ID")
    private String assetId;

    // Location data
    @JsonProperty("Latitude")
    private Double latitude;
    
    @JsonProperty("Longitude")
    private Double longitude;

    // Operational metrics
    @JsonProperty("Inventory_Level")
    private Integer inventoryLevel;
    
    @JsonProperty("Shipment_Status")
    private String shipmentStatus;
    
    @JsonProperty("Temperature")
    private Double temperature;
    
    @JsonProperty("Humidity")
    private Double humidity;

    // Traffic and delay metrics (key for stream processing)
    @JsonProperty("Traffic_Status")
    private String trafficStatus;
    
    @JsonProperty("Waiting_Time")
    private Double waitingTime;
    
    @JsonProperty("Logistics_Delay_Reason")
    private String logisticsDelayReason;

    // Utilization metrics
    @JsonProperty("Asset_Utilization")
    private Double assetUtilization;
    
    @JsonProperty("Logistics_Delay")
    private Integer logisticsDelay;

    // Additional fields
    @JsonProperty("Fuel_Consumption")
    private Double fuelConsumption;
    
    @JsonProperty("Weather_Conditions")
    private String weatherConditions;
    
    @JsonProperty("Maintenance_Required")
    private String maintenanceRequired;

    // Event metadata (added by producer)
    @JsonProperty("event_time")
    private String eventTime;
    
    @JsonProperty("ingestion_time")
    private Long ingestionTime;

    // Default constructor for deserialization
    public LogisticsEvent() {}

    // Getters and Setters
    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    public String getAssetId() {
        return assetId;
    }

    public void setAssetId(String assetId) {
        this.assetId = assetId;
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

    public Integer getInventoryLevel() {
        return inventoryLevel;
    }

    public void setInventoryLevel(Integer inventoryLevel) {
        this.inventoryLevel = inventoryLevel;
    }

    public String getShipmentStatus() {
        return shipmentStatus;
    }

    public void setShipmentStatus(String shipmentStatus) {
        this.shipmentStatus = shipmentStatus;
    }

    public Double getTemperature() {
        return temperature;
    }

    public void setTemperature(Double temperature) {
        this.temperature = temperature;
    }

    public Double getHumidity() {
        return humidity;
    }

    public void setHumidity(Double humidity) {
        this.humidity = humidity;
    }

    public String getTrafficStatus() {
        return trafficStatus;
    }

    public void setTrafficStatus(String trafficStatus) {
        this.trafficStatus = trafficStatus;
    }

    public Double getWaitingTime() {
        return waitingTime;
    }

    public void setWaitingTime(Double waitingTime) {
        this.waitingTime = waitingTime;
    }

    public String getLogisticsDelayReason() {
        return logisticsDelayReason;
    }

    public void setLogisticsDelayReason(String logisticsDelayReason) {
        this.logisticsDelayReason = logisticsDelayReason;
    }

    public Double getAssetUtilization() {
        return assetUtilization;
    }

    public void setAssetUtilization(Double assetUtilization) {
        this.assetUtilization = assetUtilization;
    }

    public Integer getLogisticsDelay() {
        return logisticsDelay;
    }

    public void setLogisticsDelay(Integer logisticsDelay) {
        this.logisticsDelay = logisticsDelay;
    }

    public Double getFuelConsumption() {
        return fuelConsumption;
    }

    public void setFuelConsumption(Double fuelConsumption) {
        this.fuelConsumption = fuelConsumption;
    }

    public String getWeatherConditions() {
        return weatherConditions;
    }

    public void setWeatherConditions(String weatherConditions) {
        this.weatherConditions = weatherConditions;
    }

    public String getMaintenanceRequired() {
        return maintenanceRequired;
    }

    public void setMaintenanceRequired(String maintenanceRequired) {
        this.maintenanceRequired = maintenanceRequired;
    }

    public String getEventTime() {
        return eventTime;
    }

    public void setEventTime(String eventTime) {
        this.eventTime = eventTime;
    }

    public Long getIngestionTime() {
        return ingestionTime;
    }

    public void setIngestionTime(Long ingestionTime) {
        this.ingestionTime = ingestionTime;
    }

    /**
     * Check if this is a high-traffic alert condition.
     * Task 3: Traffic_Status = "Heavy" AND Shipment_Status = "In Transit"
     */
    public boolean isHighTrafficAlert() {
        return "Heavy".equalsIgnoreCase(trafficStatus) 
            && "In Transit".equalsIgnoreCase(shipmentStatus);
    }

    @Override
    public String toString() {
        return "LogisticsEvent{" +
                "assetId='" + assetId + '\'' +
                ", trafficStatus='" + trafficStatus + '\'' +
                ", shipmentStatus='" + shipmentStatus + '\'' +
                ", waitingTime=" + waitingTime +
                ", latitude=" + latitude +
                ", longitude=" + longitude +
                '}';
    }
}

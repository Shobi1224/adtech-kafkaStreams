package com.adtech.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;


public class AdEvent {

    private String eventType;
    private String campaignId;
    private double value;
    private long   timestamp;

    public AdEvent() {}

    @JsonCreator
    public AdEvent(
            @JsonProperty("eventType")  String eventType,
            @JsonProperty("campaignId") String campaignId,
            @JsonProperty("value")      double value,
            @JsonProperty("timestamp")  long   timestamp) {
        this.eventType  = eventType;
        this.campaignId = campaignId;
        this.value      = value;
        this.timestamp  = timestamp;
    }

    public String getEventType()  { return eventType;  }
    public String getCampaignId() { return campaignId; }
    public double getValue()      { return value;      }
    public long   getTimestamp()  { return timestamp;  }

    public void setEventType (String v) { this.eventType  = v; }
    public void setCampaignId(String v) { this.campaignId = v; }
    public void setValue     (double v) { this.value      = v; }
    public void setTimestamp (long   v) { this.timestamp  = v; }

    @Override
    public String toString() {
        return String.format("AdEvent{type=%s, campaign=%s, value=%.4f, ts=%d}",
                eventType, campaignId, value, timestamp);
    }
}

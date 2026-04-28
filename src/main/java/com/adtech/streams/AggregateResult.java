package com.adtech.streams;

public class AggregateResult {

    private long bids;
    private long clicks;
    private long wins;
    private double revenue;

    public AggregateResult() {
        this.bids = 0;
        this.clicks = 0;
        this.wins = 0;
        this.revenue = 0.0;
    }

    public AggregateResult incrementBids() {
        this.bids++;
        return this;
    }

    public AggregateResult incrementClicks() {
        this.clicks++;
        return this;
    }

    public AggregateResult incrementWins() {
        this.wins++;
        return this;
    }

    public AggregateResult addRevenue(double value) {
        this.revenue += value;
        return this;
    }

    public long getBids() { return bids; }
    public long getClicks() { return clicks; }
    public long getWins() { return wins; }
    public double getRevenue() { return revenue; }

    public void setBids(long bids) { this.bids = bids; }
    public void setClicks(long clicks) { this.clicks = clicks; }
    public void setWins(long wins) { this.wins = wins; }
    public void setRevenue(double revenue) { this.revenue = revenue; }

    @Override
    public String toString() {
        return "AggregateResult{" +
                "bids=" + bids +
                ", clicks=" + clicks +
                ", wins=" + wins +
                ", revenue=" + revenue +
                '}';
    }
}

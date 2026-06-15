package com.example.poc.resequencer;
public record OrderPayload(String orderId, String topicSource, long eventTimestamp, String data) {}

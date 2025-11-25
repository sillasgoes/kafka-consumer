package com.sillas.kafkaconsumer.record;
import java.math.BigDecimal;

public record OrderRecord(String id, String description, BigDecimal amount) {
}

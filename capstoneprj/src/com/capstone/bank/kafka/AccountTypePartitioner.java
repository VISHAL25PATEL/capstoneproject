package com.capstone.bank.kafka;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;

import java.util.Map;

public class AccountTypePartitioner implements Partitioner {

    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {

        String accountType = key.toString().toUpperCase();
        switch (accountType) {
            case "CA": return 0;
            case "SB": return 1;
            case "RD": return 2;
            case "LOAN": return 3;
            default: return 0;
        }
    }

    @Override
    public void close() {}

    @Override
    public void configure(Map<String, ?> configs) {}
}

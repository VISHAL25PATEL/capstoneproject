package com.capstone.bank.kafka;

import com.capstone.bank.model.Account;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;

import java.util.Map;

public class AccountDeserializer implements Deserializer<Account> {
    private ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public Account deserialize(String topic, byte[] data) {
        try {
            return objectMapper.readValue(data, Account.class);
        } catch (Exception e) {
            e.printStackTrace();
            return null;
        }
    }

    @Override
    public void close() {}
    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {}
}

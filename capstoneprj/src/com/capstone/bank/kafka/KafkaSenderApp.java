package com.capstone.bank.kafka;

import com.capstone.bank.model.Account;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.*;

import java.util.Properties;

public class KafkaSenderApp {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("partitioner.class", "com.capstone.bank.kafka.AccountTypePartitioner");

        Producer<String, String> producer = new KafkaProducer<>(props);
        ObjectMapper mapper = new ObjectMapper();

        Account acc = new Account(2001L, 5005L, "CA", "hebbal");
        String value = mapper.writeValueAsString(acc);

        producer.send(new ProducerRecord<>("account-topic", acc.getAccountType(), value));
        producer.close();

        System.out.println("Message sent successfully!");
    }
}

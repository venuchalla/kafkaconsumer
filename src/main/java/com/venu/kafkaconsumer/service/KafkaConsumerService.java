package com.venu.kafkaconsumer.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Service
public class KafkaConsumerService {

    private static final Logger logger =
            LoggerFactory.getLogger(KafkaConsumerService.class);

    @KafkaListener(
        topics = "${app.kafka.topic}",
        groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consume(ConsumerRecord<String, String> record) {

        logger.info("======================================");
        logger.info("Kafka message received");
        logger.info("Topic     : {}", record.topic());
        logger.info("Partition : {}", record.partition());
        logger.info("Offset    : {}", record.offset());
        logger.info("Key       : {}", record.key());
        logger.info("Message   : {}", record.value());
        logger.info("======================================");
    }
}
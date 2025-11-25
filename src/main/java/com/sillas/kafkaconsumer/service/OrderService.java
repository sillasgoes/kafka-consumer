package com.sillas.kafkaconsumer.service;

import com.sillas.kafkaconsumer.record.OrderRecord;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;


@Service
public class OrderService {
    /*
    Listener é usado para recepcionar as mensagens que forem enviadas ao Kafka na fila
    assim que "escutadas" por esse method é possível criar uma ação
     */

    private final Logger logger = LoggerFactory.getLogger(OrderService.class);

    @KafkaListener(topics = "order-processed", containerFactory = "kafkaListenerContainerFactory")
    public void orderListener(OrderRecord orderRecord) {
        logger.info("message of listener: {}", orderRecord);
        System.out.println(orderRecord);
    }
}

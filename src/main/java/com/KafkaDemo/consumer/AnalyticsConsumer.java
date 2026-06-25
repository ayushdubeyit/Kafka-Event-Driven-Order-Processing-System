package com.KafkaDemo.consumer;


import com.KafkaDemo.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class AnalyticsConsumer {


    @KafkaListener(
            topics = "order-events",
            groupId = "analytics-group"
    )
    public void handleOrderEvent(@Payload OrderEvent event ,
                                 @Header(KafkaHeaders.RECEIVED_PARTITION) int partition ,
                                 @Header(KafkaHeaders.OFFSET) long offset ,
                                 Acknowledgment acknowledgment
                                  )
    {

        try{
            log.info("[ANALYTIC] | Processing order | partition {} offset{} | " +
                     "orderId ={} | amount={}" ,
                    partition, offset,  event.getOrderId() , event.getProduct());
            acknowledgment.acknowledge();
        } catch (Exception e) {
            log.info("Failed to record analytics : {}" , event.getOrderId());
        }

    }
}

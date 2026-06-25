package com.KafkaDemo.producer;


import com.KafkaDemo.model.OrderEvent;
import org.springframework.kafka.support.SendResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String , OrderEvent> kafkaTemplate;
    private final String TOPIC = "order-events";


    public void SendOrderEvent(OrderEvent event){

        CompletableFuture<SendResult<String,OrderEvent>> future =
                kafkaTemplate.send(TOPIC , event.getUserId() , event);

        future.whenComplete((result , ex) ->
        {
            if(ex==null){
                log.info(
                        "Order Sent Successfully",
                        event.getOrderId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset()
                );
            } else {
                log.info(
                        "failed to send Order",
                        event.getOrderId() , ex.getStackTrace()
                );
            }
        });
     }




}

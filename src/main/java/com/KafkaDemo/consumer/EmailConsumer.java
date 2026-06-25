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
public class EmailConsumer {


  @KafkaListener(
          topics ="order-events",
          groupId = "email-group"

  )
    public void handleOrderEvent(@Payload OrderEvent event ,
                                 @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                                   @Header(KafkaHeaders.OFFSET) long offset ,
                                 Acknowledgment acknowledgment
                                                                          )
  {
      try{
          log.info("[EMAIL] Processing order | partition={} offset={} | " +
                          "orderId={} userId={} product={}",
                  partition, offset,
                  event.getOrderId(), event.getUserId(), event.getProduct());

          log.info("[EMAIL] ✓ Confirmation email sent to user: {}", event.getUserId());

          acknowledgment.acknowledge();
      } catch (Exception e){

          log.info("failed to process order : { }" , event.getOrderId() );

  }

    }



}

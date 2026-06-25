package com.KafkaDemo.controller;


import com.KafkaDemo.model.OrderEvent;
import com.KafkaDemo.producer.OrderProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@Slf4j
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {


    private final OrderProducer orderProducer;


    @PostMapping
    public ResponseEntity<String> placedOrder(@RequestBody OrderEvent event){
         if(event.getOrderId() == null){
             event.setOrderId(UUID.randomUUID().toString());
         }
         event.setStatus("PLACED");

         log.info("Order Recieved Request : orderId{} , userId{} , product{}",
                 event.getOrderId() , event.getUserId() , event.getProduct()
         );

         orderProducer.SendOrderEvent(event);

         return ResponseEntity.accepted().body("Order Recieved orderId= " + event.getOrderId());

    }


}

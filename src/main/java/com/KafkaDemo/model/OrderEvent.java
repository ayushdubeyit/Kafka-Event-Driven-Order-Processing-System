package com.KafkaDemo.model;


import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@NoArgsConstructor
@Data
@AllArgsConstructor
public class OrderEvent {


    private String userId;
    private String orderId;
    private String product;
    private double price;
    private String status;


}

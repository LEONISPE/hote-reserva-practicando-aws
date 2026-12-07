package com.phegondev.PhegonHotel.utils;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.util.Map;

@Service
public class AwsSqs {

    @Value("${aws.sqs.queue.url}")
    private String awsSqsUrl;

    private final SqsClient sqsClient = SqsClient.builder()
            .region(Region.US_EAST_2)
            .build();

    private final ObjectMapper objectMapper = new ObjectMapper();

    public void sendBookingEvent(Map<String,Object> bookingData){
try {


    String messageBody = objectMapper.writeValueAsString(bookingData);

    SendMessageRequest sendMessageRequest = SendMessageRequest.builder()
            .queueUrl(awsSqsUrl)
            .messageBody(messageBody).build();

    sqsClient.sendMessage(sendMessageRequest);
}catch (Exception e) {
    // Registramos el error sin tumbar la reserva que ya se guardó en MySQL
    System.err.println("Error enviando evento a SQS: " + e.getMessage());
}
    }

}

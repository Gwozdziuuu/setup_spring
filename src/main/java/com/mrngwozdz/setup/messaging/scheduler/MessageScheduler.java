package com.mrngwozdz.setup.messaging.scheduler;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mrngwozdz.setup.controller.model.request.CreateOrderRequest;
import com.mrngwozdz.setup.messaging.sender.MessageSender;
import com.mrngwozdz.setup.platform.result.ErrorCode;
import com.mrngwozdz.setup.platform.result.Failure;
import com.mrngwozdz.setup.platform.result.Success;
import com.mrngwozdz.setup.properties.RabbitMQProperties;
import io.vavr.control.Either;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Component
@RequiredArgsConstructor
public class MessageScheduler {

    private final MessageSender messageSender;
    private final RabbitMQProperties rabbitMQProperties;
    private final ObjectMapper objectMapper;
    private final AtomicInteger messageCounter = new AtomicInteger(0);

    @Scheduled(fixedRate = 5000)
    public void sendScheduledMessages() {
        int count = messageCounter.incrementAndGet();
        sendOrderMessage(new CreateOrderRequest(
                "ORD-" + String.format("%05d", count),
                "CUST-" + (count % 100),
                new BigDecimal("99.99").add(new BigDecimal(count)),
                "PROD-" + (count % 10)
        ));
    }

    private Either<Failure, Success<Boolean>> sendOrderMessage(CreateOrderRequest orderRequest) {
        String orderMessageJson;
        try {
            orderMessageJson = objectMapper.writeValueAsString(orderRequest);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize OrderRequest to JSON", e);
            return Either.left(Failure.of(ErrorCode.IO_ERROR, e.getMessage()));
        }
        log.info("→ Sending ORDER message (routing key: {}): {}",
                rabbitMQProperties.getOrder().getRoutingKey(), orderMessageJson);
        return messageSender.send(rabbitMQProperties.getOrder().getRoutingKey(), orderMessageJson)
                .peek(success -> log.info("✓ ORDER message sent"))
                .peekLeft(failure -> log.error("✗ Order message not sent: {}", failure.message()));

    }
}
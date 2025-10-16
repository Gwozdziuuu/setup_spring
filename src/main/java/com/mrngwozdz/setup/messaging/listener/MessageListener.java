package com.mrngwozdz.setup.messaging.listener;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mrngwozdz.setup.controller.model.request.CreateOrderRequest;
import com.mrngwozdz.setup.service.order.business.OrderBusiness;
import com.mrngwozdz.setup.platform.result.ErrorCode;
import com.mrngwozdz.setup.platform.result.Failure;
import com.mrngwozdz.setup.platform.result.Success;
import com.mrngwozdz.setup.properties.RabbitMQProperties;
import io.vavr.control.Either;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Component
@RequiredArgsConstructor
public class MessageListener {

    private final RabbitMQProperties rabbitMQProperties;
    private final OrderBusiness orderBusiness;
    private final ObjectMapper objectMapper;

    @RabbitListener(
            queues = "#{rabbitMQProperties.order.name}",
            containerFactory = "orderListenerContainerFactory"
    )
    @Transactional
    public void handleOrderMessage(String message) {
        log.info("╔══════════════════════════════════════════════════════════════════════════════");
        log.info("║ ORDER LISTENER - Message received from queue: {}", rabbitMQProperties.getOrder().getName());
        log.info("║ Routing Key: {}", rabbitMQProperties.getOrder().getRoutingKey());
        log.info("║ Message content: {}", message);
        log.info("╠══════════════════════════════════════════════════════════════════════════════");

        processOrderMessage(message)
                .getOrElseThrow(MessageProcessingException::new);

        log.info("║ ORDER LISTENER - Processing completed");
        log.info("╚══════════════════════════════════════════════════════════════════════════════");
    }

    private Either<Failure, Success<Boolean>> processOrderMessage(String message) {
        return parseOrder(message)
                .flatMap(orderBusiness::createOrder)
                    .peek(success -> log.info("║ [ORDER] Order processed successfully"))
                .map(order -> Success.of(true));
    }

    private Either<Failure, CreateOrderRequest> parseOrder(String message) {
        try {
            return Either.right(objectMapper.readValue(message, CreateOrderRequest.class));
        } catch (Exception e) {
            return Either.left(Failure.of(ErrorCode.VALIDATION, "Invalid JSON format: " + e.getMessage()));
        }
    }

    private static class MessageProcessingException extends RuntimeException {
        public MessageProcessingException(Failure failure) {
            super(failure.message());
        }
    }
}
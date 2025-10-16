package com.mrngwozdz.setup.messaging.sender;

import com.mrngwozdz.setup.platform.result.ErrorCode;
import com.mrngwozdz.setup.platform.result.Failure;
import com.mrngwozdz.setup.platform.result.Success;
import com.mrngwozdz.setup.properties.RabbitMQProperties;
import io.vavr.control.Either;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class MessageSender {

    private final RabbitTemplate rabbitTemplate;
    private final RabbitMQProperties rabbitMQProperties;

    public Either<Failure, Success<Boolean>> send(String routingKey, Object message) {
        log.debug("Sending message to exchange {} with routing key {}: {}", rabbitMQProperties.getExchangeName(), routingKey, message);
        try {
            rabbitTemplate.convertAndSend(rabbitMQProperties.getExchangeName(), routingKey, message);
        } catch (AmqpException ex) {
            return Either.left(Failure.of(ErrorCode.IO_ERROR, ex.getMessage()));
        }
        return Either.right(Success.of(true));
    }
}
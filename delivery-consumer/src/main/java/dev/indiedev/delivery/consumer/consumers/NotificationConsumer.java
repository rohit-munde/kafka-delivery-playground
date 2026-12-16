package dev.indiedev.delivery.consumer.consumers;

import dev.indiedev.delivery.consumer.dto.LocationEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class NotificationConsumer {
    private final ObjectMapper objectMapper;


    public NotificationConsumer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = "${kafka.topic.rider-locations}",
            groupId = "notification-group"
    )
    public void consumeFromKafka(String message) {
        LocationEvent locationEvent = objectMapper.readValue(message, LocationEvent.class);

        switch (locationEvent.eventType()) {
            case "ORDER_PICKED_UP" -> {
                System.out.println(
                        "NOTIFICATION | Your order has been picked up"
                );
                break;
            }
            case "LOCATION_UPDATED" -> {
                System.out.println(
                        "NOTIFICATION | Your order is on the way"
                );
                break;
            }
            case "ORDER_DELIVERED" -> {
                System.out.println(
                        "NOTIFICATION | Your order has been delivered"
                );
                break;
            }
            default -> {
                System.out.println("Unknown event type");
                break;
            }
        }
    }
}

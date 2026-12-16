package dev.indiedev.delivery.consumer.consumers;

import dev.indiedev.delivery.consumer.dto.LocationEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class TrackingRiderConsumer {

    private final ObjectMapper objectMapper;

    public TrackingRiderConsumer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = "${kafka.topic.rider-locations}",
            groupId = "tracking-group"
    )
    public void consumeFromKafka(String message) {
        LocationEvent locationEvent = objectMapper.readValue(message, LocationEvent.class);
    }

}

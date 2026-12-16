package dev.indiedev.delivery.consumer.consumers;

import dev.indiedev.delivery.consumer.dto.LocationEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class AnalyticsConsumer {

    private ObjectMapper objectMapper;

    private final Map<String, Integer> locationsCount = new ConcurrentHashMap<>();

    public AnalyticsConsumer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = "${kafka.topic.rider-locations}",
            groupId = "analytics-group"
    )
    public void consumeFromKafka(String message) {
        LocationEvent locationEvent = objectMapper.readValue(message, LocationEvent.class);

        if("LOCATION_UPDATED".equals(locationEvent.eventType())) {
            int count = locationsCount.merge(
                    locationEvent.orderId(),
                    1,
                    Integer::sum
            );

            System.out.println("Analytics" + locationEvent.orderId() + "| GPS Updates:" + count);
        }
    }
}

package dev.indiedev.delivery.producer.controller;

import dev.indiedev.delivery.producer.dto.LocationEvent;
import dev.indiedev.delivery.producer.service.LocationProducerService;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.*;

import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/api/v1/locations")
@CrossOrigin(origins = "http://localhost:4201/")
public class LocationController {

    private final LocationProducerService locationProducerService;

    public LocationController(LocationProducerService locationProducerService) {
        this.locationProducerService = locationProducerService;
    }

    @PostMapping
    public CompletableFuture<SendResult<String, String>> publish(@RequestBody LocationEvent event) {
        return this.locationProducerService.publishToKafka(event);
    }
}

package ru.yandex.practicum.order.feign;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

@FeignClient(
        name = "inventory-service",
        fallbackFactory = InventoryClientFallbackFactory.class
)
public interface InventoryClient {

    @PostMapping("/api/inventory/reserve")
    InventoryReserveResponse reserveStock(@RequestBody InventoryReserveRequest request);

    @PostMapping("/api/inventory/release")
    InventoryReserveResponse releaseStock(@RequestBody InventoryReserveRequest request);
}

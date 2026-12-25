package ru.yandex.practicum.order.feign;

public record InventoryReserveResponse(
        boolean reserved,
        Integer availableQuantity,
        String message
) {
}

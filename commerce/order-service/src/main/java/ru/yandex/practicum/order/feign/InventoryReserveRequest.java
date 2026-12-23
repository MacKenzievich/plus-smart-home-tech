package ru.yandex.practicum.order.feign;

public record InventoryReserveRequest(
        Long productId,
        Integer quantity
) {
}

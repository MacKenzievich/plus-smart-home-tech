package ru.yandex.practicum.order.feign;

import java.math.BigDecimal;

public record ProductResponse(
        Long id,
        String name,
        BigDecimal price,
        Boolean active
) {
}

package ru.yandex.practicum.order.feign;

import feign.FeignException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cloud.openfeign.FallbackFactory;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.order.exception.InventoryServiceUnavailableException;
import ru.yandex.practicum.order.exception.OrderProcessingException;

@Slf4j
@Component
public class InventoryClientFallbackFactory implements FallbackFactory<InventoryClient> {

    @Override
    public InventoryClient create(Throwable cause) {
        return new InventoryClient() {

            @Override
            public InventoryReserveResponse reserveStock(InventoryReserveRequest request) {
                if (cause instanceof FeignException.NotFound) {
                    throw new OrderProcessingException(
                            "Складская запись для товара id=" + request.productId() + " не найдена", cause);
                }
                if (cause instanceof FeignException.Conflict) {
                    throw new OrderProcessingException(
                            "Недостаточно товара на складе для id=" + request.productId(), cause);
                }

                log.warn("inventory-service недоступен при резервировании товара id={}",
                        request.productId(), cause);
                throw new InventoryServiceUnavailableException(request.productId(), cause);
            }

            @Override
            public InventoryReserveResponse releaseStock(InventoryReserveRequest request) {
                log.warn("inventory-service недоступен при снятии резерва товара id={}",
                        request.productId(), cause);
                throw new InventoryServiceUnavailableException(request.productId(), cause);
            }
        };
    }
}

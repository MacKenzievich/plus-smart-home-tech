package ru.yandex.practicum.order.service;

import feign.FeignException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import ru.yandex.practicum.order.dto.CreateOrderRequest;
import ru.yandex.practicum.order.dto.OrderDto;
import ru.yandex.practicum.order.dto.OrderItemDto;
import ru.yandex.practicum.order.dto.OrderItemRequest;
import ru.yandex.practicum.order.entity.Order;
import ru.yandex.practicum.order.entity.OrderItem;
import ru.yandex.practicum.order.entity.OrderStatus;
import ru.yandex.practicum.order.exception.InventoryServiceUnavailableException;
import ru.yandex.practicum.order.exception.NotFoundException;
import ru.yandex.practicum.order.exception.OrderProcessingException;
import ru.yandex.practicum.order.exception.ProductServiceUnavailableException;
import ru.yandex.practicum.order.feign.InventoryClient;
import ru.yandex.practicum.order.feign.InventoryReserveRequest;
import ru.yandex.practicum.order.feign.InventoryReserveResponse;
import ru.yandex.practicum.order.feign.ProductClient;
import ru.yandex.practicum.order.feign.ProductResponse;
import ru.yandex.practicum.order.repository.OrderRepository;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final ProductClient productClient;
    private final InventoryClient inventoryClient;
    private final TransactionTemplate transactionTemplate;

    public OrderDto createOrder(CreateOrderRequest request) {
        Map<Long, ProductResponse> productsById = new HashMap<>();
        boolean catalogDegraded = false;

        for (OrderItemRequest itemReq : request.items()) {
            Long productId = itemReq.productId();
            if (productsById.containsKey(productId)) {
                continue;
            }

            switch (fetchProduct(productId)) {
                case ServiceCallResult.Success<ProductResponse> s -> productsById.put(productId, s.value());
                case ServiceCallResult.Failure<ProductResponse> f -> throw new OrderProcessingException(f.message());
                case ServiceCallResult.Degraded<ProductResponse> ignored -> catalogDegraded = true;
            }

            if (catalogDegraded) {
                break;
            }
        }

        if (catalogDegraded) {
            Order degradedOrder = transactionTemplate.execute(status -> saveDegradedCatalogOrder(request));
            if (degradedOrder == null) {
                throw new OrderProcessingException("Не удалось сохранить заказ");
            }
            return toDto(degradedOrder);
        }

        Map<Long, Integer> totalQuantitiesByProduct = new LinkedHashMap<>();
        for (OrderItemRequest itemReq : request.items()) {
            totalQuantitiesByProduct.merge(itemReq.productId(), itemReq.quantity(), Integer::sum);
        }

        List<InventoryReserveRequest> reservedItems = new ArrayList<>();
        boolean inventoryDegraded = false;

        for (Map.Entry<Long, Integer> entry : totalQuantitiesByProduct.entrySet()) {
            InventoryReserveRequest reserveRequest = new InventoryReserveRequest(entry.getKey(), entry.getValue());

            switch (reserveStock(reserveRequest)) {
                case ServiceCallResult.Success<InventoryReserveResponse> ignored -> reservedItems.add(reserveRequest);
                case ServiceCallResult.Failure<InventoryReserveResponse> f -> {
                    compensateReservations(reservedItems);
                    throw new OrderProcessingException(f.message());
                }
                case ServiceCallResult.Degraded<InventoryReserveResponse> ignored -> inventoryDegraded = true;
            }

            if (inventoryDegraded) {
                break;
            }
        }

        try {
            OrderStatus targetStatus = inventoryDegraded ? OrderStatus.PENDING_CONFIRMATION : OrderStatus.CONFIRMED;
            String statusDetails = inventoryDegraded
                    ? "Склад временно недоступен, резервирование не подтверждено — заказ требует ручной проверки"
                    : null;

            Order savedOrder = transactionTemplate.execute(
                    status -> saveOrder(request, productsById, targetStatus, statusDetails));
            if (savedOrder == null) {
                throw new OrderProcessingException("Не удалось сохранить заказ");
            }
            return toDto(savedOrder);
        } catch (RuntimeException ex) {
            compensateReservations(reservedItems);
            if (ex instanceof OrderProcessingException) {
                throw ex;
            }
            throw new OrderProcessingException("Не удалось оформить заказ из-за внутренней ошибки обработки", ex);
        }
    }

    private ServiceCallResult<ProductResponse> fetchProduct(Long productId) {
        try {
            ProductResponse product = productClient.getProductById(productId);
            if (product == null) {
                return new ServiceCallResult.Failure<>("Товар с id=" + productId + " не найден");
            }
            if (!Boolean.TRUE.equals(product.active())) {
                return new ServiceCallResult.Failure<>("Товар с id=" + productId + " снят с продажи");
            }
            return new ServiceCallResult.Success<>(product);
        } catch (OrderProcessingException e) {
            return new ServiceCallResult.Failure<>(e.getMessage());
        } catch (FeignException.NotFound e) {
            return new ServiceCallResult.Failure<>("Товар с id=" + productId + " не найден");
        } catch (ProductServiceUnavailableException | FeignException e) {
            return new ServiceCallResult.Degraded<>("Каталог временно недоступен");
        }
    }

    private ServiceCallResult<InventoryReserveResponse> reserveStock(InventoryReserveRequest reserveRequest) {
        try {
            InventoryReserveResponse response = inventoryClient.reserveStock(reserveRequest);
            return new ServiceCallResult.Success<>(response);
        } catch (OrderProcessingException e) {
            return new ServiceCallResult.Failure<>(e.getMessage());
        } catch (FeignException.NotFound e) {
            return new ServiceCallResult.Failure<>(
                    "Складская запись для товара id=" + reserveRequest.productId() + " не найдена");
        } catch (FeignException.Conflict e) {
            return new ServiceCallResult.Failure<>(
                    "Недостаточно товара на складе для id=" + reserveRequest.productId());
        } catch (InventoryServiceUnavailableException | FeignException e) {
            return new ServiceCallResult.Degraded<>("Склад временно недоступен");
        }
    }

    private void compensateReservations(List<InventoryReserveRequest> reservedItems) {
        for (InventoryReserveRequest reserved : reservedItems) {
            try {
                inventoryClient.releaseStock(reserved);
                log.info("Компенсация: снят резерв для productId={}, quantity={}",
                        reserved.productId(), reserved.quantity());
            } catch (Exception releaseEx) {
                log.error("Не удалось снять резерв при компенсации для productId={}, quantity={}: {}",
                        reserved.productId(), reserved.quantity(), releaseEx.getMessage());
            }
        }
    }

    private Order saveDegradedCatalogOrder(CreateOrderRequest request) {
        Order order = Order.builder()
                .customerName(request.customerName())
                .customerEmail(request.customerEmail())
                .status(OrderStatus.PENDING_CONFIRMATION)
                .totalPrice(BigDecimal.ZERO)
                .statusDetails("Каталог временно недоступен — заказ требует ручной проверки")
                .createdAt(LocalDateTime.now())
                .build();

        for (OrderItemRequest itemReq : request.items()) {
            OrderItem item = OrderItem.builder()
                    .productId(itemReq.productId())
                    .productName("Товар #" + itemReq.productId() + " (ожидает проверки)")
                    .quantity(itemReq.quantity())
                    .price(BigDecimal.ZERO)
                    .build();
            order.addItem(item);
        }

        return orderRepository.save(order);
    }

    private Order saveOrder(CreateOrderRequest request,
                            Map<Long, ProductResponse> productsById,
                            OrderStatus status,
                            String statusDetails) {
        BigDecimal totalPrice = request.items().stream()
                .map(item -> {
                    ProductResponse product = productsById.get(item.productId());
                    return product.price().multiply(BigDecimal.valueOf(item.quantity()));
                })
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        Order order = Order.builder()
                .customerName(request.customerName())
                .customerEmail(request.customerEmail())
                .status(status)
                .totalPrice(totalPrice)
                .statusDetails(statusDetails)
                .createdAt(LocalDateTime.now())
                .build();

        for (OrderItemRequest itemReq : request.items()) {
            ProductResponse product = productsById.get(itemReq.productId());
            OrderItem item = OrderItem.builder()
                    .productId(product.id())
                    .productName(product.name())
                    .quantity(itemReq.quantity())
                    .price(product.price())
                    .build();
            order.addItem(item);
        }

        return orderRepository.save(order);
    }

    @Transactional(readOnly = true)
    public OrderDto getOrderById(Long id) {
        Order order = orderRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Заказ с id=" + id + " не найден"));
        return toDto(order);
    }

    @Transactional(readOnly = true)
    public List<OrderDto> getAllOrders() {
        return orderRepository.findAll().stream()
                .map(this::toDto)
                .toList();
    }

    @Transactional(readOnly = true)
    public List<OrderDto> getOrdersByEmail(String email) {
        return orderRepository.findAllByCustomerEmailIgnoreCase(email).stream()
                .map(this::toDto)
                .toList();
    }

    private OrderDto toDto(Order order) {
        List<OrderItemDto> itemDtos = order.getItems().stream()
                .map(item -> new OrderItemDto(
                        item.getId(),
                        item.getProductId(),
                        item.getProductName(),
                        item.getQuantity(),
                        item.getPrice()
                ))
                .toList();

        return new OrderDto(
                order.getId(),
                order.getCustomerName(),
                order.getCustomerEmail(),
                order.getStatus().name(),
                order.getTotalPrice(),
                order.getStatusDetails(),
                order.getCreatedAt(),
                itemDtos
        );
    }
}

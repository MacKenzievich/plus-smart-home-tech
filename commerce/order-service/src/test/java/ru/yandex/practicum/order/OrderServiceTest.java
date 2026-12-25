package ru.yandex.practicum.order;

import feign.FeignException;
import feign.Request;
import feign.RequestTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;
import ru.yandex.practicum.order.dto.CreateOrderRequest;
import ru.yandex.practicum.order.dto.OrderDto;
import ru.yandex.practicum.order.dto.OrderItemRequest;
import ru.yandex.practicum.order.entity.Order;
import ru.yandex.practicum.order.entity.OrderStatus;
import ru.yandex.practicum.order.exception.OrderProcessingException;
import ru.yandex.practicum.order.feign.InventoryClient;
import ru.yandex.practicum.order.feign.InventoryReserveRequest;
import ru.yandex.practicum.order.feign.InventoryReserveResponse;
import ru.yandex.practicum.order.feign.ProductClient;
import ru.yandex.practicum.order.feign.ProductResponse;
import ru.yandex.practicum.order.repository.OrderRepository;
import ru.yandex.practicum.order.service.OrderService;
import ru.yandex.practicum.order.exception.InventoryServiceUnavailableException;
import ru.yandex.practicum.order.exception.ProductServiceUnavailableException;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private ProductClient productClient;

    @Mock
    private InventoryClient inventoryClient;

    private OrderService orderService;

    @BeforeEach
    void setUp() {
        TransactionTemplate transactionTemplate = new TransactionTemplate() {
            @Override
            public <T> T execute(TransactionCallback<T> action) {
                return action.doInTransaction(mock(TransactionStatus.class));
            }
        };
        orderService = new OrderService(orderRepository, productClient, inventoryClient, transactionTemplate);
    }

    @Test
    void createOrder_success_savesConfirmedOrderWithProductSnapshot() {
        ProductResponse product = new ProductResponse(1L, "Умная лампа", new BigDecimal("1500.00"), true);
        when(productClient.getProductById(1L)).thenReturn(product);
        when(inventoryClient.reserveStock(any())).thenReturn(new InventoryReserveResponse(true, 8, "OK"));
        when(orderRepository.save(any(Order.class))).thenAnswer(inv -> {
            Order o = inv.getArgument(0);
            o.setId(10L);
            return o;
        });

        CreateOrderRequest request = new CreateOrderRequest(
                "Иван Петров",
                "ivan@example.com",
                List.of(new OrderItemRequest(1L, 2))
        );

        OrderDto result = orderService.createOrder(request);

        assertEquals(OrderStatus.CONFIRMED.name(), result.status());
        assertEquals(new BigDecimal("3000.00"), result.totalPrice());
        assertEquals(1, result.items().size());
        assertEquals("Умная лампа", result.items().get(0).productName());
        assertEquals(new BigDecimal("1500.00"), result.items().get(0).price());
        verify(inventoryClient).reserveStock(new InventoryReserveRequest(1L, 2));
        verify(inventoryClient, never()).releaseStock(any());
    }

    @Test
    void createOrder_duplicateProductIds_fetchesProductOnceAndReservesAggregatedQuantity() {
        ProductResponse product = new ProductResponse(1L, "Умная розетка", new BigDecimal("1000.00"), true);
        when(productClient.getProductById(1L)).thenReturn(product);
        when(inventoryClient.reserveStock(any())).thenReturn(new InventoryReserveResponse(true, 5, "OK"));
        when(orderRepository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        CreateOrderRequest request = new CreateOrderRequest(
                "Иван Петров",
                "ivan@example.com",
                List.of(
                        new OrderItemRequest(1L, 2),
                        new OrderItemRequest(1L, 1)
                )
        );

        OrderDto result = orderService.createOrder(request);

        verify(productClient, times(1)).getProductById(1L);
        verify(inventoryClient, times(1)).reserveStock(new InventoryReserveRequest(1L, 3));
        assertEquals(new BigDecimal("3000.00"), result.totalPrice());
        assertEquals(2, result.items().size());
    }

    @Test
    void createOrder_inactiveProduct_throwsOrderProcessingExceptionWithoutReserving() {
        ProductResponse inactiveProduct = new ProductResponse(1L, "Старый датчик", new BigDecimal("500.00"), false);
        when(productClient.getProductById(1L)).thenReturn(inactiveProduct);

        CreateOrderRequest request = new CreateOrderRequest(
                "Иван Петров",
                "ivan@example.com",
                List.of(new OrderItemRequest(1L, 1))
        );

        OrderProcessingException ex = assertThrows(OrderProcessingException.class,
                () -> orderService.createOrder(request));

        assertTrue(ex.getMessage().contains("снят с продажи"));
        verify(inventoryClient, never()).reserveStock(any());
        verify(orderRepository, never()).save(any());
    }

    @Test
    void createOrder_insufficientStock_throwsOrderProcessingExceptionWithoutSaving() {
        ProductResponse product = new ProductResponse(1L, "Умный замок", new BigDecimal("9000.00"), true);
        when(productClient.getProductById(1L)).thenReturn(product);
        when(inventoryClient.reserveStock(any())).thenThrow(feignException(409, "Conflict"));

        CreateOrderRequest request = new CreateOrderRequest(
                "Иван Петров",
                "ivan@example.com",
                List.of(new OrderItemRequest(1L, 5))
        );

        OrderProcessingException ex = assertThrows(OrderProcessingException.class,
                () -> orderService.createOrder(request));

        assertTrue(ex.getMessage().contains("Недостаточно товара"));
        verify(orderRepository, never()).save(any());
        verify(inventoryClient, never()).releaseStock(any());
    }

    @Test
    void createOrder_secondItemReserveFails_compensatesFirstReservation() {
        ProductResponse p1 = new ProductResponse(1L, "Товар 1", new BigDecimal("100.00"), true);
        ProductResponse p2 = new ProductResponse(2L, "Товар 2", new BigDecimal("200.00"), true);
        when(productClient.getProductById(1L)).thenReturn(p1);
        when(productClient.getProductById(2L)).thenReturn(p2);

        when(inventoryClient.reserveStock(new InventoryReserveRequest(1L, 2)))
                .thenReturn(new InventoryReserveResponse(true, 10, "OK"));
        when(inventoryClient.reserveStock(new InventoryReserveRequest(2L, 3)))
                .thenThrow(feignException(409, "Conflict"));

        CreateOrderRequest request = new CreateOrderRequest(
                "Иван Петров",
                "ivan@example.com",
                List.of(
                        new OrderItemRequest(1L, 2),
                        new OrderItemRequest(2L, 3)
                )
        );

        assertThrows(OrderProcessingException.class, () -> orderService.createOrder(request));

        ArgumentCaptor<InventoryReserveRequest> releaseCaptor = ArgumentCaptor.forClass(InventoryReserveRequest.class);
        verify(inventoryClient, times(1)).releaseStock(releaseCaptor.capture());
        assertEquals(new InventoryReserveRequest(1L, 2), releaseCaptor.getValue());
        verify(orderRepository, never()).save(any());
    }

    private FeignException feignException(int status, String reason) {
        Request request = Request.create(
                Request.HttpMethod.POST,
                "/api/inventory/reserve",
                Collections.emptyMap(),
                null,
                StandardCharsets.UTF_8,
                new RequestTemplate()
        );
        return FeignException.errorStatus("reserveStock",
                feign.Response.builder()
                        .status(status)
                        .reason(reason)
                        .request(request)
                        .headers(Collections.emptyMap())
                        .build());
    }

    @Test
    void createOrder_productServiceDegraded_savesPendingConfirmationWithPlaceholderItems() {
        when(productClient.getProductById(7L))
                .thenThrow(new ProductServiceUnavailableException(7L, new RuntimeException("Timeout")));
        when(orderRepository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        CreateOrderRequest request = new CreateOrderRequest(
                "Иван Петров",
                "ivan@example.com",
                List.of(new OrderItemRequest(7L, 2))
        );

        OrderDto result = orderService.createOrder(request);

        assertEquals(OrderStatus.PENDING_CONFIRMATION.name(), result.status());
        assertEquals(BigDecimal.ZERO, result.totalPrice());
        assertNotNull(result.statusDetails());
        assertEquals(1, result.items().size());
        assertEquals(7L, result.items().get(0).productId());
        assertEquals("Товар #7 (ожидает проверки)", result.items().get(0).productName());
        assertEquals(BigDecimal.ZERO, result.items().get(0).price());
        verify(inventoryClient, never()).reserveStock(any());
    }

    @Test
    void createOrder_inventoryServiceDegraded_savesPendingConfirmationWithProductData() {
        ProductResponse product = new ProductResponse(1L, "Умная лампа", new BigDecimal("1500.00"), true);
        when(productClient.getProductById(1L)).thenReturn(product);
        when(inventoryClient.reserveStock(any()))
                .thenThrow(new InventoryServiceUnavailableException(1L, new RuntimeException("Timeout")));
        when(orderRepository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        CreateOrderRequest request = new CreateOrderRequest(
                "Иван Петров",
                "ivan@example.com",
                List.of(new OrderItemRequest(1L, 2))
        );

        OrderDto result = orderService.createOrder(request);

        assertEquals(OrderStatus.PENDING_CONFIRMATION.name(), result.status());
        assertEquals(new BigDecimal("3000.00"), result.totalPrice());
        assertNotNull(result.statusDetails());
        assertEquals("Умная лампа", result.items().get(0).productName());
        assertEquals(new BigDecimal("1500.00"), result.items().get(0).price());
    }

}

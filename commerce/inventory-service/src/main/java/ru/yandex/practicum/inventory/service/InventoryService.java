package ru.yandex.practicum.inventory.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.inventory.dto.InventoryDto;
import ru.yandex.practicum.inventory.dto.ReserveRequest;
import ru.yandex.practicum.inventory.dto.ReserveResponse;
import ru.yandex.practicum.inventory.dto.UpdateInventoryRequest;
import ru.yandex.practicum.inventory.entity.InventoryItem;
import ru.yandex.practicum.inventory.exception.InsufficientStockException;
import ru.yandex.practicum.inventory.exception.NotFoundException;
import ru.yandex.practicum.inventory.repository.InventoryRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class InventoryService {

    private final InventoryRepository inventoryRepository;

    public List<InventoryDto> getAllInventory() {
        return inventoryRepository.findAll().stream()
                .map(this::toDto)
                .toList();
    }

    public InventoryDto getByProductId(Long productId) {
        InventoryItem item = findByProductIdOrThrow(productId);
        return toDto(item);
    }

    @Transactional
    public InventoryDto createInventory(UpdateInventoryRequest request) {
        if (inventoryRepository.existsByProductId(request.productId())) {
            throw new InsufficientStockException(
                    "Складская запись для товара productId=" + request.productId() + " уже существует");
        }

        InventoryItem item = InventoryItem.builder()
                .productId(request.productId())
                .quantity(request.quantity())
                .reservedQuantity(0)
                .build();

        return toDto(inventoryRepository.save(item));
    }

    @Transactional
    public InventoryDto updateInventory(UpdateInventoryRequest request) {
        InventoryItem item = findByProductIdOrThrow(request.productId());

        if (request.quantity() < item.getReservedQuantity()) {
            throw new IllegalArgumentException(
                    "Общее количество (" + request.quantity() + ") не может быть меньше зарезервированного ("
                            + item.getReservedQuantity() + ")");
        }

        item.setQuantity(request.quantity());
        return toDto(inventoryRepository.save(item));
    }

    @Transactional
    public ReserveResponse reserveStock(ReserveRequest request) {
        InventoryItem item = findByProductIdOrThrow(request.productId());
        int available = item.getAvailableQuantity();

        if (available < request.quantity()) {
            throw new InsufficientStockException(
                    "Недостаточно товара productId=" + request.productId()
                            + ": доступно " + available + ", запрошено " + request.quantity());
        }

        item.setReservedQuantity(item.getReservedQuantity() + request.quantity());
        InventoryItem saved = inventoryRepository.save(item);

        return new ReserveResponse(
                true,
                saved.getAvailableQuantity(),
                "Товар успешно зарезервирован"
        );
    }

    private InventoryItem findByProductIdOrThrow(Long productId) {
        return inventoryRepository.findByProductId(productId)
                .orElseThrow(() -> new NotFoundException(
                        "Складская запись для товара productId=" + productId + " не найдена"));
    }

    private InventoryDto toDto(InventoryItem item) {
        return new InventoryDto(
                item.getId(),
                item.getProductId(),
                item.getQuantity(),
                item.getReservedQuantity(),
                item.getAvailableQuantity()
        );
    }

    @Transactional
    public ReserveResponse releaseStock(ReserveRequest request) {
        InventoryItem item = findByProductIdOrThrow(request.productId());

        if (item.getReservedQuantity() < request.quantity()) {
            throw new IllegalArgumentException(
                    "Невозможно снять резерв для товара productId=" + request.productId()
                            + ": зарезервировано " + item.getReservedQuantity()
                            + ", запрошено к снятию " + request.quantity());
        }

        item.setReservedQuantity(item.getReservedQuantity() - request.quantity());
        InventoryItem saved = inventoryRepository.save(item);

        return new ReserveResponse(
                true,
                saved.getAvailableQuantity(),
                "Резерв товара успешно снят"
        );
    }
}

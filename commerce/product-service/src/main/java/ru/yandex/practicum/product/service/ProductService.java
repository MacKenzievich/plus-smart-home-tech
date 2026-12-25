package ru.yandex.practicum.product.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.product.dto.CreateProductRequest;
import ru.yandex.practicum.product.dto.ProductDto;
import ru.yandex.practicum.product.dto.UpdateProductRequest;
import ru.yandex.practicum.product.entity.Category;
import ru.yandex.practicum.product.entity.Product;
import ru.yandex.practicum.product.exception.NotFoundException;
import ru.yandex.practicum.product.repository.ProductRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class ProductService {

    private final ProductRepository productRepository;
    private final CategoryService categoryService;
    private final ProductMapper mapper;

    public List<ProductDto> getAllProducts() {
        return productRepository.findAllByActiveTrue().stream()
                .map(mapper::toProductDto)
                .toList();
    }

    public ProductDto getProductById(Long id) {
        Product product = productRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Товар с id=" + id + " не найден"));
        return mapper.toProductDto(product);
    }

    public List<ProductDto> getProductsByCategory(Long categoryId) {
        categoryService.findEntityById(categoryId);
        return productRepository.findAllByCategoryIdAndActiveTrue(categoryId).stream()
                .map(mapper::toProductDto)
                .toList();
    }

    public List<ProductDto> searchProducts(String query) {
        return productRepository.findAllByNameContainingIgnoreCaseAndActiveTrue(query).stream()
                .map(mapper::toProductDto)
                .toList();
    }

    @Transactional
    public ProductDto createProduct(CreateProductRequest request) {
        Category category = request.categoryId() != null
                ? categoryService.findEntityById(request.categoryId())
                : null;

        Product product = Product.builder()
                .name(request.name())
                .description(request.description())
                .price(request.price())
                .category(category)
                .imageUrl(request.imageUrl())
                .active(true)
                .build();

        return mapper.toProductDto(productRepository.save(product));
    }

    @Transactional
    public ProductDto updateProduct(Long id, UpdateProductRequest request) {
        Product product = productRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Товар с id=" + id + " не найден"));

        if (request.name() != null) {
            product.setName(request.name());
        }
        if (request.description() != null) {
            product.setDescription(request.description());
        }
        if (request.price() != null) {
            product.setPrice(request.price());
        }
        if (request.categoryId() != null) {
            Category category = categoryService.findEntityById(request.categoryId());
            product.setCategory(category);
        }
        if (request.imageUrl() != null) {
            product.setImageUrl(request.imageUrl());
        }
        if (request.active() != null) {
            product.setActive(request.active());
        }

        return mapper.toProductDto(productRepository.save(product));
    }
}

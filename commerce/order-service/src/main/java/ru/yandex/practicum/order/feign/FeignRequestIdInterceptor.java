package ru.yandex.practicum.order.feign;

import feign.RequestInterceptor;
import feign.RequestTemplate;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.util.UUID;

@Component
public class FeignRequestIdInterceptor implements RequestInterceptor {

    private static final String REQUEST_ID_HEADER = "X-Request-Id";
    private static final String SOURCE_SERVICE_HEADER = "X-Source-Service";

    @Override
    public void apply(RequestTemplate template) {
        template.header(SOURCE_SERVICE_HEADER, "order-service");

        String requestId = resolveRequestId();
        template.header(REQUEST_ID_HEADER, requestId);
    }

    private String resolveRequestId() {
        if (RequestContextHolder.getRequestAttributes() instanceof ServletRequestAttributes attributes) {
            HttpServletRequest request = attributes.getRequest();
            String incomingId = request.getHeader(REQUEST_ID_HEADER);
            if (StringUtils.hasText(incomingId)) {
                return incomingId;
            }
        }
        return UUID.randomUUID().toString();
    }
}

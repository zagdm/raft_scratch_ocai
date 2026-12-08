package com.myraft.api;

import com.myraft.api.dto.ValidationError;

import java.util.List;

/** Ошибка валидации клиентского запроса; контроллер отдаёт её как FastAPI 422. */
public class ClientValidationException extends RuntimeException {
    private final List<ValidationError> details;

    public ClientValidationException(List<ValidationError> details) {
        super("client request validation failed");
        this.details = List.copyOf(details);
    }

    public List<ValidationError> getDetails() {
        return details;
    }
}

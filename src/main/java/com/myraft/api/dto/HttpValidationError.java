package com.myraft.api.dto;

import java.util.List;

/** Ответ с ошибками валидации в форме FastAPI ({@code {"detail": [...]}}). */
public class HttpValidationError {
    private List<ValidationError> detail;

    public HttpValidationError() {
    }

    public HttpValidationError(List<ValidationError> detail) {
        this.detail = detail;
    }

    public List<ValidationError> getDetail() {
        return detail;
    }

    public void setDetail(List<ValidationError> detail) {
        this.detail = detail;
    }
}

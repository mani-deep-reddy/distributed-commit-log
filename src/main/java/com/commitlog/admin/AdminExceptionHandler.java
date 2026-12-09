package com.commitlog.admin;

import com.commitlog.coordination.CoordinationException;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * Maps coordination/metadata failures onto precise HTTP statuses so the admin API never leaks a
 * stack trace or a misleading 500 for caller mistakes.
 */
@RestControllerAdvice
public class AdminExceptionHandler {

    @ExceptionHandler(CoordinationException.UnknownTopic.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    public AdminViews.ApiError unknownTopic(CoordinationException.UnknownTopic e) {
        return new AdminViews.ApiError(e.getMessage());
    }

    @ExceptionHandler(CoordinationException.UnknownGroup.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    public AdminViews.ApiError unknownGroup(CoordinationException.UnknownGroup e) {
        return new AdminViews.ApiError(e.getMessage());
    }

    @ExceptionHandler(CoordinationException.TopicAlreadyExists.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    public AdminViews.ApiError topicAlreadyExists(CoordinationException.TopicAlreadyExists e) {
        return new AdminViews.ApiError(e.getMessage());
    }

    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    public AdminViews.ApiError invalidRequest(IllegalArgumentException e) {
        return new AdminViews.ApiError(e.getMessage());
    }
}

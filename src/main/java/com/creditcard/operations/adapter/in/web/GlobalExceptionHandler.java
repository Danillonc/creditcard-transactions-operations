package com.creditcard.operations.adapter.in.web;

import com.creditcard.operations.domain.exception.InvalidRankingQueryException;
import com.creditcard.operations.domain.exception.RankingStoreUnavailableException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.ConstraintViolationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import java.net.URI;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    private static final URI INVALID_QUERY_TYPE = URI.create("urn:problem-type:invalid-query-parameter");
    private static final URI STORE_UNAVAILABLE_TYPE = URI.create("urn:problem-type:ranking-store-unavailable");
    private static final URI INTERNAL_ERROR_TYPE = URI.create("urn:problem-type:internal-server-error");

    @ExceptionHandler({
            InvalidRankingQueryException.class,
            ConstraintViolationException.class,
            HandlerMethodValidationException.class,
            MethodArgumentTypeMismatchException.class
    })
    public ResponseEntity<ProblemDetail> handleBadRequest(Exception ex, HttpServletRequest request) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.BAD_REQUEST,
                "Invalid query parameter. 'limit' must be an integer between 1 and 1000."
        );
        problem.setType(INVALID_QUERY_TYPE);
        problem.setTitle("Invalid query parameter");
        problem.setInstance(URI.create(request.getRequestURI()));
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(problem);
    }

    @ExceptionHandler(RankingStoreUnavailableException.class)
    public ResponseEntity<ProblemDetail> handleStoreUnavailable(
            RankingStoreUnavailableException ex,
            HttpServletRequest request
    ) {
        log.warn("Materialized ranking store unavailable for path={}", request.getRequestURI());
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.SERVICE_UNAVAILABLE,
                "Materialized ranking store is temporarily unavailable. Please retry shortly."
        );
        problem.setType(STORE_UNAVAILABLE_TYPE);
        problem.setTitle("Ranking store unavailable");
        problem.setInstance(URI.create(request.getRequestURI()));
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(problem);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ProblemDetail> handleUnexpected(Exception ex, HttpServletRequest request) {
        log.error("Unexpected error while serving path={}", request.getRequestURI(), ex);
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.INTERNAL_SERVER_ERROR,
                "An unexpected error occurred while processing the request."
        );
        problem.setType(INTERNAL_ERROR_TYPE);
        problem.setTitle("Internal server error");
        problem.setInstance(URI.create(request.getRequestURI()));
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(problem);
    }
}

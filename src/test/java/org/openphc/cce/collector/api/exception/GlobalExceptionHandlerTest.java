package org.openphc.cce.collector.api.exception;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.openphc.cce.collector.api.dto.ApiError;
import org.openphc.cce.collector.api.dto.ApiResponse;
import org.openphc.cce.collector.api.dto.EventIngestionRequest;
import org.openphc.cce.collector.domain.model.enums.RejectionReason;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.mock.http.MockHttpInputMessage;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;

import tools.jackson.core.exc.JacksonIOException;

import java.io.ByteArrayInputStream;
import java.io.CharConversionException;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link GlobalExceptionHandler}.
 *
 * <p>Tests each exception handler in isolation (no Spring context).
 * Verifies HTTP status codes and response envelope structure.</p>
 */
class GlobalExceptionHandlerTest {

    private GlobalExceptionHandler handler;

    @BeforeEach
    void setUp() {
        handler = new GlobalExceptionHandler();
    }

    @Nested
    @DisplayName("CloudEventValidationException → 400")
    class CloudEventValidation {

        @Test
        @DisplayName("Returns 400 with VALIDATION_ERROR code")
        void returns400WithValidationError() {
            var ex = new CloudEventValidationException(
                    List.of("id is required", "source is required"));

            ResponseEntity<ApiError> response = handler.handleCloudEventValidation(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
            assertThat(response.getBody()).isNotNull();
            assertThat(response.getBody().error().code()).isEqualTo("VALIDATION_ERROR");
            assertThat(response.getBody().error().message()).contains("id is required");
            assertThat(response.getBody().error().message()).contains("source is required");
        }
    }

    @Nested
    @DisplayName("Malformed request → 4xx, not 500")
    class MalformedRequest {

        @Test
        @DisplayName("An unreadable body returns 400 MALFORMED_REQUEST without echoing the parser message")
        void unreadableBodyReturns400() {
            var ex = new HttpMessageNotReadableException("JSON parse error: Unexpected character ('n')",
                    new MockHttpInputMessage(new byte[0]));

            ResponseEntity<ApiError> response = handler.handleNotReadable(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
            assertThat(response.getBody()).isNotNull();
            assertThat(response.getBody().error().code()).isEqualTo("MALFORMED_REQUEST");
            assertThat(response.getBody().error().message()).doesNotContain("Unexpected character");
        }

        @Test
        @DisplayName("Malformed JSON read by the real converter still returns 400 MALFORMED_REQUEST")
        void malformedJsonFromTheConverterReturns400() {
            var ex = readWithTheRealConverter(new ByteArrayInputStream("{not json".getBytes(StandardCharsets.UTF_8)));

            ResponseEntity<ApiError> response = handler.handleNotReadable(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
            assertThat(response.getBody().error().code()).isEqualTo("MALFORMED_REQUEST");
        }

        @Test
        @DisplayName("A body stream that times out mid-body returns 408 REQUEST_BODY_INCOMPLETE, so the sender retries")
        void readTimeoutInsideJacksonReturns408() {
            // Jackson 3 wraps the stream's IOException in JacksonIOException; Spring reports it as "JSON parse error".
            var ex = readWithTheRealConverter(bodyThatTimesOutAfter("{\"specversion\":\"1.0\","));
            assertThat(ex.getMessage()).startsWith("JSON parse error");

            ResponseEntity<ApiError> response = handler.handleNotReadable(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.REQUEST_TIMEOUT);
            assertThat(response.getHeaders().getConnection()).containsExactly("close");
            assertThat(response.getBody()).isNotNull();
            assertThat(response.getBody().error().code()).isEqualTo("REQUEST_BODY_INCOMPLETE");
            assertThat(response.getBody().error().message()).doesNotContain("Read timed out");
        }

        @Test
        @DisplayName("A read timeout Spring wraps outside Jackson also returns 408")
        void readTimeoutOutsideJacksonReturns408() {
            var ex = new HttpMessageNotReadableException("I/O error while reading input message",
                    new SocketTimeoutException("Read timed out"), new MockHttpInputMessage(new byte[0]));

            ResponseEntity<ApiError> response = handler.handleNotReadable(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.REQUEST_TIMEOUT);
            assertThat(response.getBody().error().code()).isEqualTo("REQUEST_BODY_INCOMPLETE");
        }

        @Test
        @DisplayName("A bad character encoding is a content error: 400, not 408")
        void badCharacterEncodingReturns400() {
            var ex = new HttpMessageNotReadableException("JSON parse error: Invalid UTF-32 character",
                    JacksonIOException.construct(new CharConversionException("Invalid UTF-32 character")),
                    new MockHttpInputMessage(new byte[0]));

            ResponseEntity<ApiError> response = handler.handleNotReadable(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
            assertThat(response.getBody().error().code()).isEqualTo("MALFORMED_REQUEST");
        }

        @Test
        @DisplayName("An unsupported Content-Type returns 415 with the supported types in Accept")
        void unsupportedMediaTypeReturns415() {
            var ex = new HttpMediaTypeNotSupportedException(MediaType.TEXT_PLAIN,
                    List.of(MediaType.APPLICATION_JSON));

            ResponseEntity<ApiError> response = handler.handleMediaTypeNotSupported(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNSUPPORTED_MEDIA_TYPE);
            assertThat(response.getHeaders().getAccept()).containsExactly(MediaType.APPLICATION_JSON);
            assertThat(response.getBody()).isNotNull();
            assertThat(response.getBody().error().code()).isEqualTo("UNSUPPORTED_MEDIA_TYPE");
            assertThat(response.getBody().error().message()).contains("text/plain");
            assertThat(response.getBody().error().message()).contains("application/*+json");
        }

        @Test
        @DisplayName("Other Spring MVC client errors keep their own status (405 with Allow)")
        void springClientErrorKeepsItsStatus() {
            var ex = new HttpRequestMethodNotSupportedException("GET", List.of("POST"));

            ResponseEntity<ApiError> response = handler.handleGeneral(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
            assertThat(response.getHeaders().getAllow()).isNotEmpty();
            assertThat(response.getBody()).isNotNull();
            assertThat(response.getBody().error().code()).isEqualTo("METHOD_NOT_ALLOWED");
        }
    }

    @Nested
    @DisplayName("PayloadValidationException → 422")
    class FhirValidation {

        @Test
        @DisplayName("Returns 422 with PAYLOAD_VALIDATION_ERROR code")
        void returns422WithPayloadValidationError() {
            var ex = new PayloadValidationException(
                    List.of("Missing resourceType"), RejectionReason.INVALID_FHIR);

            ResponseEntity<ApiError> response = handler.handlePayloadValidation(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_CONTENT);
            assertThat(response.getBody()).isNotNull();
            assertThat(response.getBody().error().code()).isEqualTo("PAYLOAD_VALIDATION_ERROR");
            assertThat(response.getBody().error().message()).contains("Missing resourceType");
        }

        @Test
        @DisplayName("Returns 422 for unsupported content type")
        void returns422ForUnsupportedContentType() {
            var ex = new PayloadValidationException(
                    List.of("Unsupported content type: text/xml"),
                    RejectionReason.UNSUPPORTED_CONTENT_TYPE);

            ResponseEntity<ApiError> response = handler.handlePayloadValidation(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_CONTENT);
            assertThat(response.getBody().error().message())
                    .contains("Unsupported content type");
        }
    }

    @Nested
    @DisplayName("DuplicateEventException → 200")
    class DuplicateEvent {

        @Test
        @DisplayName("Returns 200 with duplicate status in ApiResponse envelope")
        void returns200WithDuplicateStatus() {
            UUID existingId = UUID.randomUUID();
            var ex = new DuplicateEventException(existingId, existingId);

            ResponseEntity<ApiResponse> response = handler.handleDuplicate(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(response.getBody()).isNotNull();
            assertThat(response.getBody().data().getEventId()).isEqualTo(existingId.toString());
            assertThat(response.getBody().data().getStatus()).isEqualTo("duplicate");
        }

        @Test
        @DisplayName("Response uses ApiResponse (success envelope), not ApiError")
        void usesSuccessEnvelope() {
            UUID existingId = UUID.randomUUID();
            var ex = new DuplicateEventException(existingId, existingId);

            ResponseEntity<ApiResponse> response = handler.handleDuplicate(ex);

            // Verify it's ApiResponse type (success), not ApiError
            assertThat(response.getBody()).isInstanceOf(ApiResponse.class);
        }
    }

    @Nested
    @DisplayName("KafkaPublishException → 500")
    class KafkaPublishFailure {

        @Test
        @DisplayName("Returns 500 with EVENT_PUBLISH_FAILURE code and generic message")
        void returns500WithEventPublishFailure() {
            var ex = new KafkaPublishException("cce.events.inbound", "Broker unavailable");

            ResponseEntity<ApiError> response = handler.handleKafkaPublish(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
            assertThat(response.getBody()).isNotNull();
            assertThat(response.getBody().error().code()).isEqualTo("EVENT_PUBLISH_FAILURE");
            assertThat(response.getBody().error().message())
                    .isEqualTo("Event could not be published. Please retry.");
            // Must NOT leak implementation details
            assertThat(response.getBody().error().message()).doesNotContain("Kafka");
            assertThat(response.getBody().error().message()).doesNotContain("Broker");
            assertThat(response.getBody().error().message()).doesNotContain("cce.events");
        }
    }

    @Nested
    @DisplayName("Unexpected Exception → 500")
    class UnexpectedException {

        @Test
        @DisplayName("Returns 500 with generic INTERNAL_ERROR message")
        void returns500WithGenericMessage() {
            var ex = new RuntimeException("Something unexpected broke");

            ResponseEntity<ApiError> response = handler.handleGeneral(ex);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
            assertThat(response.getBody()).isNotNull();
            assertThat(response.getBody().error().code()).isEqualTo("INTERNAL_ERROR");
            // Generic message — does NOT leak internal details
            assertThat(response.getBody().error().message())
                    .isEqualTo("An unexpected error occurred");
            assertThat(response.getBody().error().message())
                    .doesNotContain("Something unexpected broke");
        }
    }

    /** Reads the body with Spring's own Jackson 3 converter and returns the exception it raises. */
    private static HttpMessageNotReadableException readWithTheRealConverter(InputStream body) {
        var message = new MockHttpInputMessage(body);
        message.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        try {
            new JacksonJsonHttpMessageConverter().read(EventIngestionRequest.class, message);
        } catch (HttpMessageNotReadableException ex) {
            return ex;
        } catch (IOException ex) {
            throw new AssertionError("The converter let an IOException through", ex);
        }
        throw new AssertionError("The converter read the body without an error");
    }

    /** A body stream that sends the given start, then fails as a slow link does. */
    private static InputStream bodyThatTimesOutAfter(String start) {
        byte[] bytes = start.getBytes(StandardCharsets.UTF_8);
        return new InputStream() {
            private int next;

            @Override
            public int read() throws IOException {
                if (next < bytes.length) {
                    return bytes[next++];
                }
                throw new SocketTimeoutException("Read timed out");
            }
        };
    }
}

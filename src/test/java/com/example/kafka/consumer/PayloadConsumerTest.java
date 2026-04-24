package com.example.kafka.consumer;

import com.example.kafka.model.PayloadEventModel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.http.HttpHeaders;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PayloadConsumerTest {

    @Mock
    private WebClient.Builder webClientBuilder;

    @Mock
    private WebClient webClient;

    @Mock
    private WebClient.RequestBodyUriSpec requestBodyUriSpec;

    @Mock
    private WebClient.RequestBodySpec requestBodySpec;

    @Mock
    private WebClient.ResponseSpec responseSpec;

    private PayloadConsumer consumer;

    @BeforeEach
    void setUp() {
        when(webClientBuilder.build()).thenReturn(webClient);
        consumer = new PayloadConsumer(webClientBuilder);
    }

    /**
     * doReturn() en lugar de when().thenReturn() para evitar el problema de
     * type-capture con los generics de WebClient.RequestHeadersSpec<?>.
     */
    private void setupWebClientChain(ResponseEntity<Void> response) {
        when(webClient.method(any(HttpMethod.class))).thenReturn(requestBodyUriSpec);
        when(requestBodyUriSpec.uri(anyString())).thenReturn(requestBodySpec);
        doReturn(requestBodySpec).when(requestBodySpec).contentType(any());
        doReturn(requestBodySpec).when(requestBodySpec).header(anyString(), anyString());
        doReturn(requestBodySpec).when(requestBodySpec).bodyValue(any());
        when(requestBodySpec.retrieve()).thenReturn(responseSpec);
        when(responseSpec.toBodilessEntity()).thenReturn(Mono.just(response));
    }

    @Test
    void listenToPayloads_POST_exitoso() {
        PayloadEventModel event = new PayloadEventModel("POST", "http://localhost:8082/api/operations", null, Map.of("amount", 100));

        setupWebClientChain(ResponseEntity.status(HttpStatus.CREATED).build());
        assertDoesNotThrow(() -> consumer.listenToPayloads(event));
    }

    @Test
    void listenToPayloads_conAuthorizationHeader_loEnvia() {
        PayloadEventModel event = new PayloadEventModel("POST", "http://localhost:8082/api/operations", "Bearer token123", Map.of());

        setupWebClientChain(ResponseEntity.ok().build());

        assertDoesNotThrow(() -> consumer.listenToPayloads(event));
        verify(requestBodySpec, atLeastOnce()).header("Authorization", "Bearer token123");
    }

    @Test
    void listenToPayloads_microservicioInaccesible_lanzaRuntimeException() {
        PayloadEventModel event = new PayloadEventModel("POST", "http://localhost:8082/api/operations", null, Map.of());

        when(webClient.method(any(HttpMethod.class))).thenReturn(requestBodyUriSpec);
        when(requestBodyUriSpec.uri(anyString())).thenReturn(requestBodySpec);
        doReturn(requestBodySpec).when(requestBodySpec).contentType(any());
        doReturn(requestBodySpec).when(requestBodySpec).header(anyString(), anyString());
        doReturn(requestBodySpec).when(requestBodySpec).bodyValue(any());
        when(requestBodySpec.retrieve()).thenReturn(responseSpec);
        when(responseSpec.toBodilessEntity()).thenReturn(
                Mono.error(new WebClientRequestException(
                        new RuntimeException("Connection refused"),
                        HttpMethod.POST,
                        URI.create("http://localhost:8082/api/operations"),
                        HttpHeaders.EMPTY)));

        assertThrows(IllegalStateException.class, () -> consumer.listenToPayloads(event));
    }

    @Test
    void listenToPayloads_error5xx_lanzaRuntimeException() {
        PayloadEventModel event = new PayloadEventModel("POST", "http://localhost:8082/api/operations", null, Map.of());

        when(webClient.method(any(HttpMethod.class))).thenReturn(requestBodyUriSpec);
        when(requestBodyUriSpec.uri(anyString())).thenReturn(requestBodySpec);
        doReturn(requestBodySpec).when(requestBodySpec).contentType(any());
        doReturn(requestBodySpec).when(requestBodySpec).header(anyString(), anyString());
        doReturn(requestBodySpec).when(requestBodySpec).bodyValue(any());
        when(requestBodySpec.retrieve()).thenReturn(responseSpec);
        when(responseSpec.toBodilessEntity()).thenReturn(
                Mono.error(WebClientResponseException.create(500, "Internal Server Error", HttpHeaders.EMPTY, null, null)));

        assertThrows(IllegalStateException.class, () -> consumer.listenToPayloads(event));
    }

    @Test
    void listenToPayloads_error4xx_noLanzaExcepcion() {
        PayloadEventModel event = new PayloadEventModel("POST", "http://localhost:8082/api/operations", null, Map.of());

        when(webClient.method(any(HttpMethod.class))).thenReturn(requestBodyUriSpec);
        when(requestBodyUriSpec.uri(anyString())).thenReturn(requestBodySpec);
        doReturn(requestBodySpec).when(requestBodySpec).contentType(any());
        doReturn(requestBodySpec).when(requestBodySpec).header(anyString(), anyString());
        doReturn(requestBodySpec).when(requestBodySpec).bodyValue(any());
        when(requestBodySpec.retrieve()).thenReturn(responseSpec);
        when(responseSpec.toBodilessEntity()).thenReturn(
                Mono.error(WebClientResponseException.create(422, "Unprocessable Entity", HttpHeaders.EMPTY, null, null)));

        // 4xx se descarta sin lanzar excepción (no reintento)
        assertDoesNotThrow(() -> consumer.listenToPayloads(event));
    }

    @Test
    void listenToPayloads_sinBodyEnPayload_funcionaCorrectamente() {
        PayloadEventModel event = new PayloadEventModel("DELETE", "http://localhost:8082/api/accounts/1", null, null);

        setupWebClientChain(ResponseEntity.noContent().build());
        assertDoesNotThrow(() -> consumer.listenToPayloads(event));
    }
}

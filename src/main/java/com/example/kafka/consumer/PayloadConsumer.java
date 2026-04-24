package com.example.kafka.consumer;

import com.example.kafka.model.PayloadEventModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;

@Service
public class PayloadConsumer {

    private static final Logger log = LoggerFactory.getLogger(PayloadConsumer.class);

    private final WebClient webClient;

    public PayloadConsumer(WebClient.Builder webClientBuilder) {
        this.webClient = webClientBuilder.build();
    }

    @org.springframework.kafka.annotation.RetryableTopic(attempts = "10", backoff = @org.springframework.retry.annotation.Backoff(delay = 10000, multiplier = 2.0, maxDelay = 300000), autoCreateTopics = "true")
    @KafkaListener(topics = "banking.payloads.events", groupId = "payloads-group")
    public void listenToPayloads(PayloadEventModel event) {
        try {
            String methodString = (event.getMethod() != null) ? event.getMethod().toUpperCase() : "POST";
            String targetPath = event.getPath();
            HttpMethod httpMethod = HttpMethod.valueOf(methodString);

            log.info(" -> Reenviando Peticion HTTP a: {} {}", httpMethod, targetPath);

            // Preparar petición
            WebClient.RequestBodySpec requestSpec = webClient.method(httpMethod)
                    .uri(targetPath)
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("X-Source", "gateway");

            // Inyectar JWT si existe
            if (event.getAuthorization() != null && !event.getAuthorization().isBlank()) {
                requestSpec.header("Authorization", event.getAuthorization());
            }

            // Manejar body: inyectarlo as-is (como Json Object) o con string vacío
            WebClient.RequestHeadersSpec<?> headersSpec = (event.getBody() != null)
                    ? requestSpec.bodyValue(event.getBody())
                    : requestSpec.bodyValue("");

            // Disparar de forma síncrona (.block()) para que Kafka SÍ sepa si hay un error.
            org.springframework.http.ResponseEntity<Void> response = headersSpec
                    .retrieve()
                    .toBodilessEntity()
                    .block(); // Hilo bloqueado hasta que el microservicio conteste o rechace

            if (response != null) {
                log.info(" -> RESPUESTA DEL MICROSERVICIO: {}", response.getStatusCode());
            } else {
                log.info(" -> RESPUESTA DEL MICROSERVICIO: (vacía/null)");
            }

        } catch (org.springframework.web.reactive.function.client.WebClientRequestException e) {
            throw new IllegalStateException("Microservicio inaccesible, delegando a RetryTopics.", e);
        } catch (org.springframework.web.reactive.function.client.WebClientResponseException e) {
            if (e.getStatusCode().is5xxServerError()) {
                throw new IllegalStateException("Microservicio falló (500), delegando a RetryTopics.", e);
            }
            log.warn("Mensaje descartado permanentemente por error 4xx: {}", e.getStatusCode());
        } catch (Exception e) {
            log.error("Fallo grave de procesamiento: {}", e.getMessage(), e);
        }
    }
}
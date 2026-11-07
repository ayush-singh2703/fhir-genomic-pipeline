package genomicpipeline.orderservice.config;

import ca.uhn.fhir.context.FhirContext;
import ca.uhn.fhir.rest.client.api.IGenericClient;
import ca.uhn.fhir.rest.client.api.ServerValidationModeEnum;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class FhirClientConfig {

    @Bean
    public FhirContext fhirContext(
            @Value("${hapi.fhir.connect-timeout-ms}") int connectTimeoutMs,
            @Value("${hapi.fhir.socket-timeout-ms}") int socketTimeoutMs) {
        // FhirContext is expensive to create, so it is built once and reused
        FhirContext fhirContext = FhirContext.forR4();
        // Same timeouts in all three systems, so they never become a hidden variable
        fhirContext.getRestfulClientFactory().setConnectTimeout(connectTimeoutMs);
        fhirContext.getRestfulClientFactory().setSocketTimeout(socketTimeoutMs);
        // Skip HAPI's extra GET /metadata call before the first request
        fhirContext.getRestfulClientFactory().setServerValidationMode(ServerValidationModeEnum.NEVER);
        return fhirContext;
    }

    @Bean
    public IGenericClient hapiFhirGenericClient(
            FhirContext fhirContext,
            @Value("${hapi.fhir.base-url}") String baseUrl) {
        return fhirContext.newRestfulGenericClient(baseUrl);
    }
}

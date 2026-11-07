package genomicpipeline.orderservice.messaging;

import org.springframework.stereotype.Component;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * JSON for Kafka event payloads. Events travel as plain JSON strings so every
 * service (and the Python experiment runner) can read them without shared classes.
 */
@Component
public class EventJson {

    private final JsonMapper jsonMapper = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    public String write(Object value) {
        return jsonMapper.writeValueAsString(value);
    }

    public <T> T read(String json, Class<T> type) {
        return jsonMapper.readValue(json, type);
    }
}

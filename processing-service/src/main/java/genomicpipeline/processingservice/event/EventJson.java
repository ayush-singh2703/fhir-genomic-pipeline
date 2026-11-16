package genomicpipeline.processingservice.event;

import org.springframework.stereotype.Component;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** JSON for Kafka event payloads (plain JSON strings, no shared classes). */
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

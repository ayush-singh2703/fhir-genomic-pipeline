package genomicpipeline.mocklab.fault;

import genomicpipeline.mocklab.event.EventJson;
import genomicpipeline.mocklab.event.LabEvents;
import genomicpipeline.mocklab.event.LabEvents.ControlCommand;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Crashes this Mock Lab instance on a CRASH command for target
 * "mock-lab-service" (see the Processing Service for the full design).
 */
@Slf4j
@Component
public class FaultControlListener {

    private static final String SERVICE_NAME = "mock-lab-service";
    private static final int CRASH_EXIT_CODE = 1;

    private final EventJson eventJson;
    private final long startedAtMs = System.currentTimeMillis();

    public FaultControlListener(EventJson eventJson) {
        this.eventJson = eventJson;
    }

    @KafkaListener(id = "mockLabFaultControl",
            topics = LabEvents.FAULT_CONTROL,
            groupId = LabEvents.GROUP_CONTROL,
            containerFactory = "controlListenerContainerFactory",
            properties = {"auto.offset.reset=latest"})
    public void onCommand(String payload, Acknowledgment acknowledgment) {
        // Commit first: a crash must not leave the command to be re-delivered
        acknowledgment.acknowledge();

        ControlCommand command;
        try {
            command = eventJson.read(payload, ControlCommand.class);
        } catch (Exception e) {
            log.warn("Ignoring unreadable control command: {}", payload);
            return;
        }
        if (!SERVICE_NAME.equals(command.target()) || command.issuedAtMs() < startedAtMs) {
            return;
        }
        if ("CRASH".equals(command.action())) {
            log.error("FAULT INJECTION: crashing now (CRASH command)");
            Runtime.getRuntime().halt(CRASH_EXIT_CODE);
        } else {
            log.warn("Unknown control action {}", command.action());
        }
    }
}

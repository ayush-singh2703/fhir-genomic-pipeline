package genomicpipeline.processingservice.fault;

import genomicpipeline.processingservice.event.EventJson;
import genomicpipeline.processingservice.event.Events.ControlCommand;
import genomicpipeline.processingservice.event.Topics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Receives fault-injection commands from the experiment runner via Kafka, so
 * the runner does not need network access to individual containers or Pods.
 * The topic has one partition, so exactly one replica handles each command.
 *
 * Actions for target "processing-service":
 *   CRASH                 - crash immediately
 *   CRASH_AFTER_DB_WRITE  - crash after the next order's database write
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class FaultControlListener {

    private static final String SERVICE_NAME = "processing-service";

    private final EventJson eventJson;
    private final FaultInjector faultInjector;

    @KafkaListener(id = "processingFaultControl",
            topics = Topics.FAULT_CONTROL,
            groupId = Topics.GROUP_CONTROL,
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
        if (!SERVICE_NAME.equals(command.target()) || faultInjector.isStale(command.issuedAtMs())) {
            return;
        }
        switch (command.action()) {
            case "CRASH" -> faultInjector.crashNow("CRASH command");
            case "CRASH_AFTER_DB_WRITE" -> faultInjector.armCrashAfterDatabaseWrite();
            default -> log.warn("Unknown control action {}", command.action());
        }
    }
}

package io.github.telemetry.server.scheduler;

import io.github.telemetry.common.ControlMessage;
import io.github.telemetry.server.data.ClientInstanceInfo;
import io.github.telemetry.server.interfaces.ClientInstanceInfoMapper;
import lombok.extern.slf4j.Slf4j;
import net.openhft.chronicle.queue.ExcerptTailer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Component
public class ControlQueuePollScheduler {

    @Autowired
    @Qualifier("clientRegistryMap")
    private ConcurrentHashMap<String, ClientInstanceInfo> registry;

    @Autowired
    private ExcerptTailer controlTailer;

    @Autowired
    private ObjectProvider<ControlMessage> controlMessageProvider;

    @Autowired
    private ClientInstanceInfoMapper clientInstanceInfoMapper;

    @Scheduled(fixedDelay = 500)
    public void pollControlQueue() {
        if (controlTailer == null || registry == null) {
            return;
        }
        ControlMessage msg = controlMessageProvider.getObject();
        while (controlTailer.readBytes(msg)) {
            if (msg.getType() == ControlMessage.Type.HEARTBEAT) {
                registry.put(msg.getAppName() + ":" + msg.getInstanceId(), clientInstanceInfoMapper.map(msg));
            }
        }
    }
}

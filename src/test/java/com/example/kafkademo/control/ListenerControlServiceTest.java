package com.example.kafkademo.control;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

class ListenerControlServiceTest {

    private final KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
    private final MessageListenerContainer container = mock(MessageListenerContainer.class);
    private final ListenerControlService service = new ListenerControlService(registry);

    ListenerControlServiceTest() {
        when(registry.getListenerContainer("a")).thenReturn(container);
    }

    @Test
    void beforeTheRegistryRunsOnlyTheStartupStateIsRecorded() {
        when(registry.isRunning()).thenReturn(false);

        service.setState("a", ListenerStatus.STARTED);
        service.setState("a", ListenerStatus.STOPPED);

        verify(container).setAutoStartup(true);
        verify(container).setAutoStartup(false);
        verify(container, never()).start();
        verify(container, never()).stop();
    }

    @Test
    void afterTheRegistryRunsAStoppedListenerIsStartedAndRemembered() {
        when(registry.isRunning()).thenReturn(true);
        when(container.isRunning()).thenReturn(false);

        service.setState("a", ListenerStatus.STARTED);

        verify(container).setAutoStartup(true);
        verify(container).start();
    }

    @Test
    void afterTheRegistryRunsARunningListenerIsStoppedAndRemembered() {
        when(registry.isRunning()).thenReturn(true);
        when(container.isRunning()).thenReturn(true);

        service.setState("a", ListenerStatus.STOPPED);

        verify(container).setAutoStartup(false);
        verify(container).stop();
    }

    @Test
    void liveStateIsIdempotent() {
        when(registry.isRunning()).thenReturn(true);
        when(container.isRunning()).thenReturn(true);
        service.setState("a", ListenerStatus.STARTED);
        verify(container, never()).start();

        when(container.isRunning()).thenReturn(false);
        service.setState("a", ListenerStatus.STOPPED);
        verify(container, never()).stop();
    }

    @Test
    void unknownListenerIsSkippedWithoutFailingBeforeAndAfterTheRegistryRuns() {
        when(registry.isRunning()).thenReturn(false);
        service.setState("renamed-away", ListenerStatus.STOPPED);

        when(registry.isRunning()).thenReturn(true);
        service.setState("renamed-away", ListenerStatus.STARTED);
    }
}

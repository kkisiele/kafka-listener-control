package com.example.kafkademo.control;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

class ListenerControlServiceTest {

    private final KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
    private final ListenerControlService service = new ListenerControlService(registry);

    @Test
    void startupStateSetsAutoStartupOfAKnownListener() {
        MessageListenerContainer container = mock(MessageListenerContainer.class);
        when(registry.getListenerContainer("a")).thenReturn(container);

        service.setStartupState("a", ListenerStatus.STOPPED);

        verify(container).setAutoStartup(false);
    }

    @Test
    void startupStateSkipsAnUnknownListenerWithoutFailing() {
        service.setStartupState("renamed-away", ListenerStatus.STOPPED); // registry returns null: must not throw
    }
}

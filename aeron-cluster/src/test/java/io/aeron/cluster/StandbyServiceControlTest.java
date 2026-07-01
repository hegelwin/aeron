/*
 * Copyright 2014-2025 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.aeron.cluster;

import io.aeron.Aeron;
import io.aeron.ConcurrentPublication;
import io.aeron.Subscription;
import io.aeron.cluster.client.ClusterException;
import io.aeron.cluster.codecs.MessageHeaderEncoder;
import io.aeron.cluster.codecs.ServiceAckEncoder;
import io.aeron.logbuffer.ControlledFragmentHandler;
import io.aeron.logbuffer.Header;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static io.aeron.logbuffer.ControlledFragmentHandler.Action.ABORT;
import static io.aeron.logbuffer.FrameDescriptor.UNFRAGMENTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class StandbyServiceControlTest
{
    private final Aeron aeron = mock(Aeron.class);
    private final ConcurrentPublication publication = mock(ConcurrentPublication.class);
    private final Subscription subscription = mock(Subscription.class);

    @Test
    void shouldClosePublicationWhenSubscriptionCreationFails()
    {
        final ClusterException expected = new ClusterException("subscription failed");
        when(aeron.addPublication("aeron:udp?endpoint=localhost:10001", 101)).thenReturn(publication);
        when(aeron.addSubscription("aeron:udp?endpoint=localhost:10001", 102)).thenThrow(expected);

        final ClusterException actual = assertThrows(
            ClusterException.class,
            () -> new StandbyServiceControl(aeron, "aeron:udp?endpoint=localhost:10001", 101, 102));

        assertSame(expected, actual);
        verify(publication).close();
    }

    @Test
    void shouldAbortFurtherFragmentsAfterHandlerFailure()
    {
        when(aeron.addPublication("aeron:udp?endpoint=localhost:10001", 101)).thenReturn(publication);
        when(aeron.addSubscription("aeron:udp?endpoint=localhost:10001", 102)).thenReturn(subscription);

        final RuntimeException expected = new RuntimeException("store failed");
        final AtomicInteger handlerCalls = new AtomicInteger();
        final UnsafeBuffer buffer = serviceAckBuffer();
        final int length = MessageHeaderEncoder.ENCODED_LENGTH + ServiceAckEncoder.BLOCK_LENGTH;
        final Header header = mock(Header.class);
        when(header.flags()).thenReturn(UNFRAGMENTED);
        when(subscription.controlledPoll(any(ControlledFragmentHandler.class), anyInt()))
            .thenAnswer((invocation) ->
            {
                final ControlledFragmentHandler fragmentHandler = invocation.getArgument(0);
                assertEquals(ABORT, fragmentHandler.onFragment(buffer, 0, length, header));
                assertEquals(ABORT, fragmentHandler.onFragment(buffer, 0, length, header));
                return 0;
            });

        final StandbyServiceControl control = new StandbyServiceControl(
            aeron, "aeron:udp?endpoint=localhost:10001", 101, 102);

        final RuntimeException actual = assertThrows(
            RuntimeException.class,
            () -> control.pollServiceAcks((logPosition, timestamp, ackId, recordingId, serviceId) ->
            {
                handlerCalls.incrementAndGet();
                throw expected;
            }));

        assertSame(expected, actual);
        assertEquals(1, handlerCalls.get());
    }

    private static UnsafeBuffer serviceAckBuffer()
    {
        final UnsafeBuffer buffer = new UnsafeBuffer(new byte[128]);
        final MessageHeaderEncoder messageHeaderEncoder = new MessageHeaderEncoder();
        final ServiceAckEncoder serviceAckEncoder = new ServiceAckEncoder();
        serviceAckEncoder
            .wrapAndApplyHeader(buffer, 0, messageHeaderEncoder)
            .logPosition(100)
            .timestamp(200)
            .ackId(3)
            .relevantId(4)
            .serviceId(5);

        return buffer;
    }
}

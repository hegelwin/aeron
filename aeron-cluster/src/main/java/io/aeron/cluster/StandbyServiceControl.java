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
import io.aeron.ControlledFragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.cluster.client.ClusterException;
import io.aeron.cluster.codecs.MessageHeaderDecoder;
import io.aeron.cluster.codecs.ServiceAckDecoder;
import io.aeron.cluster.service.Cluster;
import io.aeron.logbuffer.ControlledFragmentHandler;
import io.aeron.logbuffer.Header;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;

import java.util.Objects;

/**
 * Minimal public control surface for a non-voting standby service runner.
 * <p>
 * This helper deliberately does not participate in consensus. It only sends the
 * service-container control messages required to join a replicated log as a
 * standby service and exposes service acknowledgements so the standby runner can
 * record completed standby snapshots in its local {@link RecordingLog}.
 */
public final class StandbyServiceControl implements AutoCloseable
{
    private static final int FRAGMENT_LIMIT = 25;

    private final MessageHeaderDecoder messageHeaderDecoder = new MessageHeaderDecoder();
    private final ServiceAckDecoder serviceAckDecoder = new ServiceAckDecoder();
    private final Subscription serviceAckSubscription;
    private final ServiceProxy serviceProxy;
    private final ControlledFragmentAssembler fragmentAssembler = new ControlledFragmentAssembler(this::onFragment);

    private ServiceAckHandler serviceAckHandler = null;
    private RuntimeException serviceAckFailure = null;

    /**
     * Create a standby service control adapter over the clustered service control streams.
     *
     * @param aeron client used to create control publications and subscriptions.
     * @param controlChannel channel shared by the consensus-module and service control streams.
     * @param serviceStreamId stream id for messages sent to the clustered service container.
     * @param consensusModuleStreamId stream id for service acknowledgements returned to the control owner.
     */
    public StandbyServiceControl(
        final Aeron aeron,
        final String controlChannel,
        final int serviceStreamId,
        final int consensusModuleStreamId)
    {
        Objects.requireNonNull(aeron, "aeron");
        Objects.requireNonNull(controlChannel, "controlChannel");
        if (controlChannel.isBlank())
        {
            throw new ClusterException("controlChannel must be nonblank");
        }
        if (serviceStreamId <= 0 || consensusModuleStreamId <= 0)
        {
            throw new ClusterException("service control stream ids must be positive");
        }

        ServiceProxy proxy = null;
        Subscription subscription = null;
        try
        {
            proxy = new ServiceProxy(aeron.addPublication(controlChannel, serviceStreamId));
            subscription = aeron.addSubscription(controlChannel, consensusModuleStreamId);
            this.serviceProxy = proxy;
            this.serviceAckSubscription = subscription;
        }
        catch (final RuntimeException | Error ex)
        {
            CloseHelper.quietClose(subscription);
            CloseHelper.quietClose(proxy);
            throw ex;
        }
    }

    /**
     * Join a replicated log as a non-voting standby service.
     *
     * @param logPosition starting log position.
     * @param maxLogPosition maximum log position to consume.
     * @param memberId standby member id to expose to the service container.
     * @param logSessionId session id of the replicated log image.
     * @param logStreamId stream id of the replicated log.
     * @param isStartup true when this join is part of startup recovery.
     * @param role role exposed to the clustered service.
     * @param logChannel channel for the replicated log.
     */
    public void joinStandbyLog(
        final long logPosition,
        final long maxLogPosition,
        final int memberId,
        final int logSessionId,
        final int logStreamId,
        final boolean isStartup,
        final Cluster.Role role,
        final String logChannel)
    {
        Objects.requireNonNull(role, "role");
        Objects.requireNonNull(logChannel, "logChannel");
        if (logChannel.isBlank())
        {
            throw new ClusterException("logChannel must be nonblank");
        }

        serviceProxy.joinLog(
            logPosition,
            maxLogPosition,
            memberId,
            logSessionId,
            logStreamId,
            isStartup,
            role,
            logChannel,
            true);
    }

    /**
     * Poll service acknowledgements for standby control.
     * <p>
     * If decoding or the handler throws a {@link RuntimeException}, then the
     * current complete acknowledgement message is aborted and the same
     * exception is rethrown after polling returns. Later complete
     * acknowledgement messages in the same poll are aborted without dispatch so
     * the failed acknowledgement can be retried by the caller.
     * {@link Error}s are not part of the retry contract.
     *
     * @param handler to receive service acknowledgements.
     * @return number of fragments read by the subscription.
     */
    public int pollServiceAcks(final ServiceAckHandler handler)
    {
        serviceAckHandler = Objects.requireNonNull(handler, "handler");
        serviceAckFailure = null;
        try
        {
            final int fragments = serviceAckSubscription.controlledPoll(fragmentAssembler, FRAGMENT_LIMIT);
            if (null != serviceAckFailure)
            {
                throw serviceAckFailure;
            }
            return fragments;
        }
        finally
        {
            serviceAckHandler = null;
        }
    }

    public void close()
    {
        CloseHelper.quietClose(serviceAckSubscription);
        CloseHelper.quietClose(serviceProxy);
    }

    private ControlledFragmentHandler.Action onFragment(
        final DirectBuffer buffer, final int offset, final int length, final Header header)
    {
        if (null != serviceAckFailure)
        {
            return ControlledFragmentHandler.Action.ABORT;
        }

        try
        {
            messageHeaderDecoder.wrap(buffer, offset);

            final int schemaId = messageHeaderDecoder.schemaId();
            if (schemaId != MessageHeaderDecoder.SCHEMA_ID)
            {
                throw new ClusterException(
                    "expected schemaId=" + MessageHeaderDecoder.SCHEMA_ID + ", actual=" + schemaId);
            }

            if (ServiceAckDecoder.TEMPLATE_ID == messageHeaderDecoder.templateId())
            {
                serviceAckDecoder.wrap(
                    buffer,
                    offset + MessageHeaderDecoder.ENCODED_LENGTH,
                    messageHeaderDecoder.blockLength(),
                    messageHeaderDecoder.version());

                serviceAckHandler.onServiceAck(
                    serviceAckDecoder.logPosition(),
                    serviceAckDecoder.timestamp(),
                    serviceAckDecoder.ackId(),
                    serviceAckDecoder.relevantId(),
                    serviceAckDecoder.serviceId());
            }

            return ControlledFragmentHandler.Action.COMMIT;
        }
        catch (final RuntimeException ex)
        {
            serviceAckFailure = ex;
            return ControlledFragmentHandler.Action.ABORT;
        }
    }

    /**
     * Receives service acknowledgements emitted by the controlled standby service container.
     */
    @FunctionalInterface
    public interface ServiceAckHandler
    {
        /**
         * Handle one service acknowledgement.
         *
         * @param logPosition acknowledged log position.
         * @param timestamp cluster timestamp carried by the acknowledgement.
         * @param ackId service acknowledgement id.
         * @param relevantId acknowledgement relevant id, such as a snapshot recording id or service client id.
         * @param serviceId service id that emitted the acknowledgement.
         */
        void onServiceAck(long logPosition, long timestamp, long ackId, long relevantId, int serviceId);
    }
}

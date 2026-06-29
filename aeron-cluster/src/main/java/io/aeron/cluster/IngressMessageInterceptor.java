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

import io.aeron.cluster.service.Cluster;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

/**
 * Interceptor for application ingress messages before they are appended to the cluster log.
 */
public interface IngressMessageInterceptor
{
    /**
     * No-op interceptor which appends the original ingress message.
     */
    IngressMessageInterceptor APPEND_ORIGINAL = (leadershipTermId, session, timestamp, buffer, offset, length,
        replacementBuffer, result) -> result.appendOriginal();

    /**
     * Action to apply to the ingress message.
     */
    enum Action
    {
        /**
         * Append the original ingress payload.
         */
        APPEND_ORIGINAL,

        /**
         * Append the replacement payload written to the replacement buffer.
         */
        APPEND_REPLACEMENT,

        /**
         * Consume the ingress message without appending it to the cluster log.
         */
        REJECT,

        /**
         * Abort polling so the ingress message can be retried later.
         */
        ABORT
    }

    /**
     * Mutable result reused by the consensus module to avoid allocation on the ingress path.
     */
    final class Result
    {
        private Action action = Action.APPEND_ORIGINAL;
        private int replacementLength;

        /**
         * Construct a default result which appends the original ingress payload.
         */
        public Result()
        {
        }

        /**
         * Reset to append the original ingress payload.
         */
        public void reset()
        {
            appendOriginal();
        }

        /**
         * Append the original ingress payload.
         */
        public void appendOriginal()
        {
            action = Action.APPEND_ORIGINAL;
            replacementLength = 0;
        }

        /**
         * Append the replacement payload written to the replacement buffer.
         *
         * @param length of the replacement payload.
         */
        public void appendReplacement(final int length)
        {
            if (length < 0)
            {
                throw new IllegalArgumentException("replacement length must be non-negative");
            }

            action = Action.APPEND_REPLACEMENT;
            replacementLength = length;
        }

        /**
         * Consume the ingress message without appending to the cluster log.
         */
        public void reject()
        {
            action = Action.REJECT;
            replacementLength = 0;
        }

        /**
         * Abort polling so the ingress message can be retried later.
         */
        public void abort()
        {
            action = Action.ABORT;
            replacementLength = 0;
        }

        /**
         * The selected action.
         *
         * @return selected action.
         */
        public Action action()
        {
            return action;
        }

        /**
         * Length of the replacement payload when action is {@link Action#APPEND_REPLACEMENT}.
         *
         * @return replacement payload length.
         */
        public int replacementLength()
        {
            return replacementLength;
        }
    }

    /**
     * Intercept an ingress message before it is appended to the cluster log.
     * <p>
     * Implementations must not retain the original or replacement buffers after the callback returns without copying
     * the required bytes. This callback can be invoked again for the same ingress message if polling is aborted before
     * append succeeds. State changes which reserve admission should therefore be idempotent or deferred until
     * {@link #onIngressMessageAppended(long, ClusterClientSession, long, DirectBuffer, int, int, long)}.
     *
     * @param leadershipTermId current leadership term id.
     * @param session cluster client session.
     * @param timestamp cluster timestamp assigned to the message.
     * @param buffer containing the original application payload.
     * @param offset at which the original application payload begins.
     * @param length of the original application payload.
     * @param replacementBuffer buffer for replacement payload bytes when returning {@link Action#APPEND_REPLACEMENT}.
     * @param result result to populate with the action to apply.
     */
    void onIngressMessage(
        long leadershipTermId,
        ClusterClientSession session,
        long timestamp,
        DirectBuffer buffer,
        int offset,
        int length,
        MutableDirectBuffer replacementBuffer,
        Result result);

    /**
     * Notify that an ingress message has been successfully appended to the cluster log.
     * <p>
     * The buffer passed to this callback is the payload appended to the log. For {@link Action#APPEND_REPLACEMENT},
     * this is the replacement buffer, not the original ingress payload. Implementations must copy any bytes they need
     * after the callback returns.
     *
     * @param leadershipTermId current leadership term id.
     * @param session cluster client session.
     * @param timestamp cluster timestamp assigned to the message.
     * @param buffer containing the appended application payload.
     * @param offset at which the appended application payload begins.
     * @param length of the appended application payload.
     * @param logPosition after appending the message.
     */
    default void onIngressMessageAppended(
        final long leadershipTermId,
        final ClusterClientSession session,
        final long timestamp,
        final DirectBuffer buffer,
        final int offset,
        final int length,
        final long logPosition)
    {
    }

    /**
     * Notify that the cluster commit position has advanced.
     *
     * @param leadershipTermId current leadership term id.
     * @param logPosition committed log position.
     */
    default void onCommitPosition(final long leadershipTermId, final long logPosition)
    {
    }

    /**
     * Notify that the consensus module role has changed.
     *
     * @param role new role.
     * @param leadershipTermId current leadership term id.
     */
    default void onRoleChange(final Cluster.Role role, final long leadershipTermId)
    {
    }
}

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

import io.aeron.cluster.client.ClusterException;
import io.aeron.exceptions.ConcurrentConcludeException;
import org.agrona.CloseHelper;
import org.agrona.Strings;

/**
 * Runs a consensus-module replay on a standby node to create standby snapshot recordings without starting elections.
 */
public final class StandbyConsensusSnapshot
{
    private StandbyConsensusSnapshot()
    {
    }

    /**
     * Recover local standby consensus state, replay the standby log to a target position, and snapshot with standby
     * metadata.
     *
     * @param ctx consensus module context configured for the standby node.
     * @param targetLogPosition public log position to snapshot at.
     */
    public static void takeSnapshot(final ConsensusModule.Context ctx, final long targetLogPosition)
    {
        if (targetLogPosition < 0)
        {
            throw new ClusterException("targetLogPosition must be non-negative: " + targetLogPosition);
        }

        ConsensusModuleAgent agent = null;
        try
        {
            validateStandbySnapshotContext(ctx);
            ctx.conclude();

            agent = new ConsensusModuleAgent(ctx);
            agent.onStartStandbySnapshot();
            agent.runStandbySnapshotReplay(targetLogPosition);
        }
        catch (final ConcurrentConcludeException ex)
        {
            throw ex;
        }
        catch (final Exception ex)
        {
            if (null != ctx.clusterMarkFile())
            {
                ctx.clusterMarkFile().signalFailedStart();
            }

            throw ex;
        }
        finally
        {
            if (null != agent)
            {
                CloseHelper.quietClose(agent::onClose);
            }
            else
            {
                CloseHelper.quietClose(ctx::close);
            }
        }
    }

    private static void validateStandbySnapshotContext(final ConsensusModule.Context ctx)
    {
        if (!ctx.takeStandbySnapshots())
        {
            throw new ClusterException("takeStandbySnapshots must be enabled for standby consensus snapshots");
        }

        if (Strings.isEmpty(ctx.standbySnapshotArchiveEndpoint()))
        {
            throw new ClusterException(
                "standbySnapshotArchiveEndpoint must be set for standby consensus snapshots");
        }
    }
}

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
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

class StandbyConsensusSnapshotTest
{
    @Test
    void shouldRejectNegativeTargetPosition()
    {
        final ConsensusModule.Context ctx = new ConsensusModule.Context();

        final ClusterException ex = assertThrows(
            ClusterException.class,
            () -> StandbyConsensusSnapshot.takeSnapshot(ctx, -1));

        assertTrue(ex.getMessage().contains("targetLogPosition must be non-negative: -1"));
        assertFalse(ctx.isConcluded());
    }

    @Test
    void shouldRejectWhenStandbySnapshotsAreDisabled()
    {
        final ConsensusModule.Context ctx = new ConsensusModule.Context()
            .takeStandbySnapshots(false)
            .standbySnapshotArchiveEndpoint("localhost:8010");

        final ClusterException ex = assertThrows(
            ClusterException.class,
            () -> StandbyConsensusSnapshot.takeSnapshot(ctx, 100));

        assertTrue(ex.getMessage().contains("takeStandbySnapshots must be enabled for standby consensus snapshots"));
        assertFalse(ctx.isConcluded());
    }

    @Test
    void shouldRejectMissingStandbySnapshotArchiveEndpoint()
    {
        final ConsensusModule.Context ctx = new ConsensusModule.Context()
            .takeStandbySnapshots(true)
            .standbySnapshotArchiveEndpoint("");

        final ClusterException ex = assertThrows(
            ClusterException.class,
            () -> StandbyConsensusSnapshot.takeSnapshot(ctx, 100));

        assertTrue(ex.getMessage().contains("standbySnapshotArchiveEndpoint must be set for standby consensus snapshots"));
        assertFalse(ctx.isConcluded());
    }
}

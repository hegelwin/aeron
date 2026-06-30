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

import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.PrintStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterToolStandbySnapshotTest
{
    @Test
    void shouldRegisterStandbySnapshotCommand()
    {
        final ClusterToolCommand command = ClusterTool.commands().get("standby-snapshot");

        assertTrue(ClusterTool.commands().containsKey("standby-snapshot"));
        assertEquals("triggers a snapshot on cluster standby nodes.", command.describe());
    }

    @Test
    void shouldToggleStandbySnapshotWithoutRequiringLeader()
    {
        final TestClusterToolOperator operator = new TestClusterToolOperator();

        assertEquals(ClusterToolOperator.SUCCESS, operator.standbySnapshot(new File("cluster-dir"), System.out));

        assertFalse(operator.isLeaderRequired);
        assertSame(ConsensusModule.State.ACTIVE, operator.expectedState);
        assertSame(ClusterControl.ToggleState.STANDBY_SNAPSHOT, operator.targetState);
        assertSame(ToggleApplication.CLUSTER_CONTROL, operator.toggleApplication);
        assertTrue(operator.waitForToggleToComplete);
        assertEquals(30_000L, operator.defaultTimeoutMs);
    }

    private static final class TestClusterToolOperator extends ClusterToolOperator
    {
        private boolean isLeaderRequired;
        private ConsensusModule.State expectedState;
        private Enum<?> targetState;
        private ToggleApplication<?> toggleApplication;
        private boolean waitForToggleToComplete;
        private long defaultTimeoutMs;

        TestClusterToolOperator()
        {
            super("aeron:ipc", 1, 0);
        }

        <T extends Enum<T>> boolean toggleState(
            final PrintStream out,
            final File clusterDir,
            final boolean isLeaderRequired,
            final ConsensusModule.State expectedState,
            final T targetState,
            final ToggleApplication<T> toggleApplication,
            final boolean waitForToggleToComplete,
            final long defaultTimeoutMs)
        {
            this.isLeaderRequired = isLeaderRequired;
            this.expectedState = expectedState;
            this.targetState = targetState;
            this.toggleApplication = toggleApplication;
            this.waitForToggleToComplete = waitForToggleToComplete;
            this.defaultTimeoutMs = defaultTimeoutMs;
            return true;
        }
    }
}

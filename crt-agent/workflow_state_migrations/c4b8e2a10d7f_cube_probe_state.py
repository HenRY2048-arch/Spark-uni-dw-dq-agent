"""Add durable Cube Probe lifecycle state.

Revision ID: c4b8e2a10d7f
Down revision: d113a0585566
Created: 2026-12-09
"""

from __future__ import annotations

from langmigrate import BaseMigration, StateEnvelope


class Migration(BaseMigration):
    revision = "c4b8e2a10d7f"
    down_revision = "d113a0585566"
    slug = "cube_probe_state_v1"

    def upgrade(self, state: StateEnvelope) -> StateEnvelope:
        # ProbeState.cube defaults to None, so existing checkpoints are already
        # valid under the new schema. The revision records the schema boundary.
        return state

    def downgrade(self, state: StateEnvelope) -> StateEnvelope:
        return state

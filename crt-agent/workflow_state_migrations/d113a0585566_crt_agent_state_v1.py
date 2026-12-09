"""CRT Agent state v1 baseline.

Revision ID: d113a0585566
Down revision: (base)
Created: 2026-12-02T02:15:17+00:00
"""

from __future__ import annotations

from langmigrate import BaseMigration, StateEnvelope


class Migration(BaseMigration):
    revision = "d113a0585566"
    down_revision = None
    slug = "crt_agent_state_v1"

    def upgrade(self, state: StateEnvelope) -> StateEnvelope:
        # No prior checkpoints exist before State v1. Future field or topology
        # changes receive additional revisions chained from this baseline.
        return state

    def downgrade(self, state: StateEnvelope) -> StateEnvelope:
        # State v1 has no predecessor and therefore has no reverse transform.
        return state

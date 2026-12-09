"""Add LLM semantic-match result to Cube Probe state.

Revision ID: e7d4f3a91b62
Down revision: c4b8e2a10d7f
Created: 2026-12-09
"""

from __future__ import annotations

from langmigrate import BaseMigration, StateEnvelope


class Migration(BaseMigration):
    revision = "e7d4f3a91b62"
    down_revision = "c4b8e2a10d7f"
    slug = "cube_probe_semantic_match"

    def upgrade(self, state: StateEnvelope) -> StateEnvelope:
        # sample_match_result defaults to None for checkpoints created by the
        # previous Probe revision.
        return state

    def downgrade(self, state: StateEnvelope) -> StateEnvelope:
        return state

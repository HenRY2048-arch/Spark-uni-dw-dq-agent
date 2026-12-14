"""Record historical case IDs used during analysis.

Revision ID: a1b2c3d4e5f6
Down revision: e7d4f3a91b62
Created: 2026-12-14
"""

from __future__ import annotations

from langmigrate import BaseMigration, StateEnvelope


class Migration(BaseMigration):
    revision = "a1b2c3d4e5f6"
    down_revision = "e7d4f3a91b62"
    slug = "history_case_ids"

    def upgrade(self, state: StateEnvelope) -> StateEnvelope:
        # AnalysisState.history_case_ids defaults to an empty tuple.
        return state

    def downgrade(self, state: StateEnvelope) -> StateEnvelope:
        return state

"""Version-one Cube Probe capabilities.

These capabilities are local thin policy, not a semantic model. Cubes and
members remain owned by Cube.
"""

from __future__ import annotations

from .models import CubeProbeCapability

CUBE_PROBE_CAPABILITIES = (
    CubeProbeCapability(
        capability_id="cube.consume_pairing_orphans",
        description=(
            "Sample unmatched leave items and their user/session/item/time keys "
            "for IV-1-03 pairing diagnostics."
        ),
        cube_names=("consume_pairing_orphans",),
        max_sample_rows=20,
        max_final_rows=200,
    ),
    CubeProbeCapability(
        capability_id="cube.verify_heat_diff",
        description="Inspect heat reconciliation rows with the largest relative gap.",
        cube_names=("verify_heat",),
        max_sample_rows=20,
        max_final_rows=500,
    ),
    CubeProbeCapability(
        capability_id="cube.verify_attribution_diff",
        description="Inspect attribution reconciliation coverage and missing conversions.",
        cube_names=("verify_attribution",),
        max_sample_rows=20,
        max_final_rows=500,
    ),
)


def cube_capability_by_id(capability_id: str) -> CubeProbeCapability | None:
    return next(
        (
            capability
            for capability in CUBE_PROBE_CAPABILITIES
            if capability.capability_id == capability_id
        ),
        None,
    )

"""Named, symmetric network profiles for demos and experiments."""

from lossylink.emulator.link import GilbertElliott, LinkConfig

_PROFILE_CONFIGS: dict[str, LinkConfig] = {
    "good_wifi": LinkConfig(delay_ms=5.0, loss=0.001, bandwidth_bps=50_000_000),
    "hostel_wifi": LinkConfig(
        delay_ms=25.0,
        jitter_ms=5.0,
        loss=0.02,
        bandwidth_bps=20_000_000,
    ),
    "bad_hotspot": LinkConfig(
        delay_ms=50.0,
        burst=GilbertElliott(
            p_good_to_bad=0.035263,
            p_bad_to_good=0.67,
            loss_good=0.0,
            loss_bad=1.0,
        ),
        bandwidth_bps=5_000_000,
    ),
    "satellite": LinkConfig(delay_ms=300.0, loss=0.01, bandwidth_bps=10_000_000),
}


def profile_names() -> tuple[str, ...]:
    """Return profile names in stable display order."""
    return tuple(_PROFILE_CONFIGS)


def profile_pair(name: str) -> tuple[LinkConfig, LinkConfig]:
    """Return forward and reverse configs whose one-way delays sum to the named RTT."""
    try:
        config = _PROFILE_CONFIGS[name]
    except KeyError as error:
        raise ValueError(f"unknown network profile: {name}") from error
    return config, config

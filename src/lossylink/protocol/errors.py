"""Errors raised while parsing or validating LossyLink packets."""


class PacketError(ValueError):
    """A packet is malformed or fails protocol validation."""

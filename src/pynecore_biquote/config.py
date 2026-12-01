"""Configuration dataclass for the Biquote plugin.

Biquote needs no account and no API key, so the plugin has no setting of its
own: only the symbol-translation table every live provider shares. Endpoints,
retry and watchdog tunables live as constants in :mod:`pynecore_biquote.helpers`,
deliberately not in this dataclass: they have no user-facing reason to be touched.
"""
from dataclasses import dataclass

from pynecore.core.plugin import LiveProviderConfig


@dataclass
class BiquoteConfig(LiveProviderConfig):
    """Biquote needs no account or API key: the only setting is the optional ``symbol_map``."""

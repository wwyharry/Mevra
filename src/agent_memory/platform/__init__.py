"""Platform adaptation layer (Design Spec §3).

`infrastructure/platform` is used only by adapters and the CLI and must never be imported
into `domain`. Business and protocol code contain zero platform branches; platform
differences are isolated within this module.
"""

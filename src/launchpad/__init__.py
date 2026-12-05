import zoneinfo

# Time zone rules come only from the pinned tzdata package, never the host, so every machine
# computes the same week bounds and cutoffs (rules do change, e.g. America/Vancouver in 2026).
zoneinfo.reset_tzpath(to=[])

__version__ = "0.1.0"

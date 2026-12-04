"""Retest-aware analysis API over the Parquet store.

    from stdf_platform.analysis import AnalysisSession
    s = AnalysisSession()
    s.q("SELECT * FROM lots ORDER BY start_time DESC LIMIT 10")
"""

from .session import AnalysisSession

__all__ = ["AnalysisSession"]

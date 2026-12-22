"""Local rollout switch for multi-day observations. It never grants write access."""
from pathlib import Path

CONTROL = Path(__file__).resolve().parent / 'runtime' / 'unknown-watch' / 'review-rollout.txt'


def stage():
    try:
        return CONTROL.read_text(encoding='ascii').strip()
    except FileNotFoundError:
        return 'cd'
    except (OSError, UnicodeError):
        return 'off'


def enabled(source):
    mode = stage()
    return ((mode == 'cd' and source in ('rpa_C', 'rpa_D')) or
            (mode == 'all' and isinstance(source, str) and (source == 'api' or source.startswith('rpa_'))))

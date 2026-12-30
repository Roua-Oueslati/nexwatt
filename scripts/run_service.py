"""Lance un service en local (utilisé par dapr.yaml) ; fonctionne de la même façon sous Windows et Linux.

    SERVICE=producer PORT=8001 python scripts/run_service.py
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "common"), str(ROOT)]

from nexwatt_common.serve import main  # noqa: E402

if __name__ == "__main__":
    main()

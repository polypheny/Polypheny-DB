"""Run the round-two single-change measurements using the shared driver."""

from pathlib import Path
import runpy


if __name__ == '__main__':
    runpy.run_path(str(Path(__file__).resolve().parents[1] / 'isolate.py'), run_name='__main__')

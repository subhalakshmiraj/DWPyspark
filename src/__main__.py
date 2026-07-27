"""Allow `python -m src` to show CLI help."""

from src.cli import main

if __name__ == "__main__":
    raise SystemExit(main())

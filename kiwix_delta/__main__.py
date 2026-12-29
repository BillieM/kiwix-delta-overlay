"""Allow `python3 -m kiwix_delta` execution without package installation."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())

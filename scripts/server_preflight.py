"""Run after installing the package: python scripts/server_preflight.py --help."""

from dfoh.deployment import preflight_main

if __name__ == "__main__":
    preflight_main()
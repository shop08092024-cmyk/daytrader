"""Vercel entry point: every /api/* request goes through the same handler the local server uses."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from server import H  # noqa: E402


class handler(H):
    pass

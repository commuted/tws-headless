"""
plugins/mood_gate - buys that wait while the public tone is sharply negative
"""

from .plugin import MoodGatePlugin, MoodReading, judge

__all__ = ["MoodGatePlugin", "MoodReading", "judge"]

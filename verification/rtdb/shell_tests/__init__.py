"""Mutation selftests of the thin-shell laws, one module per RTDB subsystem.

Each test replaces bound source with a mutant and requires the owning shell law to reject it.
Every module in this package other than `base` is loaded; place a new test in the module of the subsystem whose shell it exercises.
"""

import importlib
import pkgutil
import sys
import unittest

from shell_tests.base import STALE_ALLOW, ShellCase, StaleControls


def selftest(logkeeper):
    """Run every shell selftest, against `logkeeper` too when it is a Logkeeper source tree, and report success."""
    ShellCase.logkeeper = logkeeper
    ShellCase.stale = stale = StaleControls.load()
    loader = unittest.defaultTestLoader
    suite = unittest.TestSuite(
        loader.loadTestsFromModule(importlib.import_module(f"{__name__}.{module.name}"))
        for module in pkgutil.iter_modules(__path__) if module.name != "base"
    )
    passed = unittest.TextTestRunner().run(suite).wasSuccessful()
    if unused := stale.unused():
        print(f"Remove controls that are no longer stale from {STALE_ALLOW.name}: {', '.join(sorted(unused))}", file=sys.stderr)
        return False
    return passed

# Copyright ScyllaDB, Inc. SPDX-License-Identifier: Apache-2.0
"""Version metadata of this project, matching the signed release commit."""

import re

from version import FILES, NUMBER, updated

REPOSITORY = "scylladb/alternator-client-python"
BRANCH = "main"
# Release branches use the package spelling, which is also what the files hold.
VERSION = rf"{NUMBER}\.{NUMBER}\.{NUMBER}(?:(a|b|rc){NUMBER})?"


class VersionError(ValueError):
    pass


def tags(version):
    return ["v" + version]


def current_version(source):
    found = re.findall(
        r'^__version__ = "([^"\n]*)"$', source.read(FILES[0]).decode(), re.M
    )
    if len(found) != 1 or not re.fullmatch(VERSION, found[0]):
        raise VersionError(f"Expected one released __version__ in {FILES[0]}.")
    return found[0]


def release_version(source):
    """The files always hold a released version; a release is a change of it."""
    return current_version(source)


def order(version):
    major, minor, patch, phase, serial = re.fullmatch(VERSION, version).groups()
    # "z" sorts a final release after its a, b and rc prereleases.
    return int(major), int(minor), int(patch), phase or "z", int(serial or 0)


def release_edits(source, version):
    current = current_version(source)
    if order(version) <= order(current):
        raise VersionError(f"Release version must be above {current}.")
    try:
        return {
            path: updated(source.read(path).decode(), version, native=i == 1).encode()
            for i, path in enumerate(FILES)
        }
    except ValueError as error:
        raise VersionError(str(error)) from None


def development_edits(source, version):
    raise VersionError(
        "This project has no development version: main keeps the last released version."
    )

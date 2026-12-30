"""Command-line entry point. Stdout is reserved for MCP when serving."""

import argparse
import asyncio
import json
import sys
from importlib.metadata import version
from pathlib import Path

from photon_mcp.ambient import environment
from photon_mcp.config import Settings
from photon_mcp.errors import PhotonError
lazy from photon_mcp.pairing import setup, status
lazy from photon_mcp.server import create_server


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="photon-mcp", description="Serve Photon iMessage over MCP stdio."
    )
    parser.add_argument(
        "--version", action="version", version=version("photon-mcp")
    )
    parser.add_argument(
        "--account",
        action="store_true",
        help="Expose account-wide iMessage tools and event types.",
    )
    commands = parser.add_subparsers(dest="command")
    pair = commands.add_parser(
        "setup",
        help="Pair a Spectrum number. Signs in and creates a project "
        "if no credentials are supplied or saved.",
    )
    pair.add_argument(
        "--phone", required=True, help="Recipient in E.164 format."
    )
    pair.add_argument(
        "--env-file", type=Path, help="Use an existing user and project only."
    )
    commands.add_parser("status", help="Check the current pairing.")
    args = parser.parse_args()
    try:
        _run(args)
    except PhotonError as error:
        parser.error(str(error))
    except OSError:
        parser.error("Cannot access Photon configuration")


def _run(args: argparse.Namespace) -> None:
    env = environment()
    if args.command == "setup":
        report = asyncio.run(
            setup(env, args.phone, args.env_file, sys.stderr.write)
        )
    elif args.command == "status":
        report = asyncio.run(status(Settings.load(env, account=args.account)))
    else:
        settings = Settings.load(env, account=args.account)
        create_server(settings, account=args.account).run(
            transport="stdio", show_banner=False, log_level="ERROR"
        )
        return
    sys.stdout.write(json.dumps(report) + "\n")

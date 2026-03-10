from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from app.api.client import fetch_status, send_chat_message
from app.api.server import QuorumNode
from app.settings import load_config
from app.ui.cli import render_log
from app.types import ChatMessage


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="QuorumChat demo")
    sub = parser.add_subparsers(dest="command", required=True)

    node_cmd = sub.add_parser("node", help="run a cluster node")
    node_cmd.add_argument("--config", required=True)
    node_cmd.add_argument("--node-id", required=True, type=int)

    send_cmd = sub.add_parser("send", help="send a chat message")
    send_cmd.add_argument("--config", required=True)
    send_cmd.add_argument("--node-id", required=True, type=int, help="ingress node")
    send_cmd.add_argument("--conversation", required=True)
    send_cmd.add_argument("--sender", required=True)
    send_cmd.add_argument("--text", required=True)

    status_cmd = sub.add_parser("status", help="query node status")
    status_cmd.add_argument("--config", required=True)
    status_cmd.add_argument("--node-id", required=True, type=int)

    show_log_cmd = sub.add_parser("show-log", help="show a node's committed log")
    show_log_cmd.add_argument("--config", required=True)
    show_log_cmd.add_argument("--node-id", required=True, type=int)

    return parser


async def main_async() -> None:
    args = build_parser().parse_args()
    config = load_config(args.config)

    if args.command == "node":
        node = QuorumNode(config=config, node_id=args.node_id)
        await node.start()
        return

    if args.command == "send":
        response = await send_chat_message(
            config=config,
            node_id=args.node_id,
            conversation=args.conversation,
            sender=args.sender,
            text=args.text,
        )
        print(json.dumps(response, indent=2))
        return

    if args.command == "status":
        response = await fetch_status(config, args.node_id)
        print(json.dumps(response, indent=2))
        return

    if args.command == "show-log":
        response = await fetch_status(config, args.node_id)
        messages = [ChatMessage(**item) for item in response.get("committed", [])]
        print(render_log(messages))
        return


if __name__ == "__main__":
    asyncio.run(main_async())

import argparse
import json
from urllib import error, request


def http_json(method: str, url: str, payload: dict | None = None) -> tuple[int, dict]:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = request.Request(url=url, data=data, headers=headers, method=method)
    try:
        with request.urlopen(req, timeout=3.0) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except error.HTTPError as exc:
        body = exc.read().decode("utf-8")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"error": body}


def main() -> None:
    parser = argparse.ArgumentParser(description="CLI for distributed KV store.")
    parser.add_argument("--addr", required=True, help="node address, e.g. 127.0.0.1:5001")
    sub = parser.add_subparsers(dest="cmd", required=True)

    put_cmd = sub.add_parser("put")
    put_cmd.add_argument("key")
    put_cmd.add_argument("value")

    get_cmd = sub.add_parser("get")
    get_cmd.add_argument("key")
    get_cmd.add_argument(
        "--coordinator",
        action="store_true",
        help="Use coordinator GET /get/<key> instead of storage GET /kv/<key>",
    )
    get_cmd.add_argument(
        "--explain",
        action="store_true",
        help="With --coordinator, append explain=1 (merge trace for debugging)",
    )

    del_cmd = sub.add_parser("delete")
    del_cmd.add_argument("key")

    sub.add_parser("state")
    sub.add_parser("metrics")

    args = parser.parse_args()
    base = f"http://{args.addr}"

    if args.cmd == "put":
        status, body = http_json("POST", f"{base}/kv/{args.key}", {"value": args.value})
    elif args.cmd == "get":
        if args.coordinator:
            q = "?explain=1" if args.explain else ""
            status, body = http_json("GET", f"{base}/get/{args.key}{q}")
        else:
            status, body = http_json("GET", f"{base}/kv/{args.key}")
    elif args.cmd == "delete":
        status, body = http_json("DELETE", f"{base}/kv/{args.key}")
    elif args.cmd == "state":
        status, body = http_json("GET", f"{base}/raft/state")
    else:
        status, body = http_json("GET", f"{base}/metrics")

    print(f"status={status}")
    print(json.dumps(body, indent=2))


if __name__ == "__main__":
    main()

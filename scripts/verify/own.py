"""Gives a copy of the repository names and ports of its own, so that its stack can run
beside the usual one: own.py <folder of the copy> <project>. Ports 1nnnn become 3nnnn.
own.py --check <compose config as JSON> <project> fails if something is not its own."""

import json
import pathlib
import re
import sys

BRIDGE = "bkonly0"  # the network interface that portwatch listens to


def files(root):
    yield from (root / "deploy").glob("*.yaml")
    yield from (root / "deploy/services").glob("*.yaml")
    yield from (root / "deploy/scripts").glob("*.sh")
    yield root / "deploy/livekit/livekit.yaml"
    yield from (root / "test/e2e").rglob("*.go")
    yield root / "shared/testkit/containers.go"


def change(root, project):
    texts = {p: p.read_text(encoding="utf-8") for p in files(root)}
    # Ports of the host: those that compose publishes, and the two ranges.
    ports = {p for text in texts.values() for p in re.findall(r"127\.0\.0\.1:(1\d{4})(?:-1\d{4})?:", text)}
    ports |= {p for text in texts.values() for p in re.findall(r"127\.0\.0\.1:1\d{4}-(1\d{4}):", text)}
    for path, text in texts.items():
        for port in ports:
            text = re.sub(rf"\b{port}\b", "3" + port[1:], text)
        text = text.replace("image: chatapp/", f"image: {project}/").replace("name: chatapp", f"name: {project}")
        text = text.replace("project=chatapp", f"project={project}").replace('= "chatapp"', f'= "{project}"')
        text = text.replace('"chatapp/bookkeeper"', f'"{project}/bookkeeper"')
        path.write_text(text, encoding="utf-8")
    compose = root / "deploy/compose.yaml"
    compose.write_text(compose.read_text(encoding="utf-8") + f"""
networks:
  default:
    driver_opts: {{ com.docker.network.bridge.name: {BRIDGE} }}
""", encoding="utf-8")


def check(path, project):
    config = json.loads(pathlib.Path(path).read_text(encoding="utf-8"))
    wrong = [] if config["name"] == project else [f"the project is {config['name']}"]
    for name, s in config["services"].items():
        for p in s.get("ports", []):
            if p.get("host_ip") != "127.0.0.1" or not 30000 <= int(p["published"].split("-")[0]) < 40000:
                wrong.append(f"{name} has the port {p}")
        if "container_name" in s or s["image"].startswith("chatapp/"):
            wrong.append(f"{name} has the name or the image of another stack")
    for kind in ("volumes", "networks"):
        for v in config.get(kind, {}).values():
            if v.get("external") or not v["name"].startswith(project + "_"):
                wrong.append(f"{kind}: {v}")
    if wrong:
        sys.exit("\n".join(wrong))


if __name__ == "__main__":
    if sys.argv[1] == "--check":
        check(sys.argv[2], sys.argv[3])
    else:
        change(pathlib.Path(sys.argv[1]), sys.argv[2])

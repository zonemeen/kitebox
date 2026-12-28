"""Use a single disposable Codex CLI turn as the subject of a manual evaluation."""
import json
import os
import re
import subprocess
import tempfile
from threading import Timer

MODEL = "gpt-6.2-sol"
EFFORT = "high"
TIMEOUT = 240


class CodexError(RuntimeError):
    pass


def tool(name, description, **properties):
    return dict(type="function", name=name, description=description, inputSchema=dict(
        type="object", properties=properties, required=list(properties), additionalProperties=False))


def launch_args(cwd, env):
    # Disable the user's external tools for this process only. Empty TOML tables
    # merge with the existing config, so each enabled server needs an override.
    flags = ["--disable", "apps", "--disable", "plugins"]
    raw = subprocess.check_output(["codex", "mcp", "list", "--json", *flags], cwd=cwd, env=env, timeout=20)
    for server in json.loads(raw):
        if server["enabled"]:
            name = server["name"]
            if not re.fullmatch(r"[A-Za-z0-9_-]+", name):
                raise CodexError("Cannot isolate configured MCP server")
            flags.extend(["-c", f"mcp_servers.{name}.enabled=false"])
    for feature in ("shell_tool", "unified_exec", "hooks", "multi_agent", "memories"):
        flags.extend(["--disable", feature])
    return ["codex", "app-server", "--stdio", *flags, "-c", "web_search=disabled",
            "-c", "project_doc_max_bytes=0", "-c", f"model_reasoning_effort={EFFORT}"]


def run(prompt, tools, invoke):
    # The CLI authenticates through its own ChatGPT login. No API key, sandbox
    # token, checkout or generated project is needed in the model process.
    env = {k: v for k, v in os.environ.items() if k in (
        "PATH", "HOME", "LANG", "USER", "TMPDIR", "CODEX_HOME", "HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY")}
    with tempfile.TemporaryDirectory() as cwd, subprocess.Popen(
            launch_args(cwd, env), cwd=cwd, env=env, text=True, encoding="utf-8",
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as cli:
        timer = Timer(TIMEOUT, cli.kill)
        timer.start()
        try:
            return turn(cli, cwd, prompt, tools, invoke)
        finally:
            timer.cancel()
            cli.terminate()
            try:
                cli.wait(timeout=5)
            except subprocess.TimeoutExpired:
                cli.kill()


def turn(cli, cwd, prompt, tools, invoke):
    def send(**msg):
        print(json.dumps(msg), file=cli.stdin, flush=True)

    def receive():
        line = cli.stdout.readline()
        if not line:
            raise CodexError(f"Codex stopped or exceeded {TIMEOUT}s")
        msg = json.loads(line)
        if "error" in msg:
            raise CodexError(msg["error"]["message"][:300])
        if msg.get("method") == "model/rerouted":
            raise CodexError("Model changed during the trial")
        return msg

    def call(method, **params):
        send(id=method, method=method, params=params)
        while True:
            msg = receive()
            if msg.get("id") == method:
                return msg["result"]
            if "id" in msg:
                raise CodexError("Unexpected Codex request")

    call("initialize", clientInfo=dict(name="kitebox_eval", version="1"), capabilities=dict(experimentalApi=True))
    send(method="initialized")
    account = call("account/read", refreshToken=False)["account"]
    if not account or account["type"] != "chatgpt":
        raise CodexError("Sign in to Codex using ChatGPT")
    session = call("thread/start", cwd=cwd, environments=[], ephemeral=True, sandbox="read-only",
                   approvalPolicy="never", model=MODEL, modelProvider="openai", allowProviderModelFallback=False,
                   dynamicTools=tools, developerInstructions="Use only the kb_ tools. Work in the remote "
                   "Python sandbox. Do not delegate. Run the task before reporting completion.")
    if (session["model"], session["reasoningEffort"], session["modelProvider"]) != (MODEL, EFFORT, "openai"):
        raise CodexError("Unexpected model, effort or provider")
    thread = session["thread"]["id"]
    call("turn/start", threadId=thread, effort=EFFORT, input=[dict(type="text", text=prompt)])
    while True:
        msg = receive()
        method, p = msg.get("method"), msg.get("params", {})
        if method == "item/tool/call" and p["threadId"] == thread:
            result = invoke(p["tool"], p["arguments"])
            send(id=msg["id"], result=dict(success=True, contentItems=[
                dict(type="inputText", text=json.dumps(result, ensure_ascii=False))]))
        elif "id" in msg:
            raise CodexError("Unexpected Codex request")
        elif method == "turn/completed" and p["threadId"] == thread:
            if p["turn"]["status"] != "completed":
                error = p["turn"].get("error") or {}
                raise CodexError(error.get("message", "Codex turn failed")[:300])
            return

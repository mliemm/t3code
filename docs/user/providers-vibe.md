# Mistral Vibe

1. Open **Vibe** in **Settings → Providers** and enable it.
2. If Vibe isn't on the computer running your T3 Code environment, select **Install Vibe**. This runs Mistral's own installer, which also installs [uv](https://docs.astral.sh/uv/) if it's missing. If you installed Vibe yourself and T3 Code can't find it, set **Command** to the `vibe-app-server` executable.
3. Sign in from the same page. You can finish in a browser on any device. If you already signed in with `vibe` in a terminal, T3 Code uses that login. To use a Mistral API key instead, choose **Use API key**.
4. Choose a Vibe model in the composer. Models that offer different thinking levels also show a **Thinking** control.

Vibe shortens a long conversation on its own before the model's context runs out. To make it do so earlier or later, set **Auto-compact after** to a number of tokens from `10000` to `1000000`. If the model can't use that number, Vibe uses the closest one it can. This applies only to T3 Code threads and doesn't change your Vibe config.

## Working in a thread

If `bypass_tool_permissions` is on in your Vibe settings, Vibe never asks for approval. T3 Code then only runs Vibe with **Full access**, because the other modes would not hold.

A permission mode you change while Vibe works applies from your next message. To apply a stricter one right away, press **Stop** first.

A message you send while Vibe works stays pending until Vibe reads it. If the turn fails first, T3 Code sends the message as the next turn. If you press Stop first, it asks you to send it again if you still need it.

Type `/` to find workspace skills. Use `/compact` to shorten context or `/goal` followed by an objective to start a goal on versions that support it. Use `/goal pause`, `/goal resume`, or `/goal clear` to manage it.

Vibe uses its own subagents for work on the same model. Open one to follow its work, or stop it without stopping the rest. For another provider or model, different settings or a separate worktree, it uses [T3 delegation](./subagents.md). When one finishes after Vibe's turn has ended, the thread continues with its result. Forks copy the native Vibe conversation up to the message you fork from. Versions that can't do this use a [portable handoff](./portable-handoffs.md).

Vibe can start a command in the background, such as a test run, and wait for it. The thread shows **Working** until the command ends, then Vibe continues with the result. Commands that Vibe leaves running without waiting, such as a dev server, don't continue the thread when they end. **Stop** ends both kinds. Vibe has to restart to start or leave a goal, so finish or stop these commands first. Vibe's own subagents can't wait this way.

## MCP servers

Vibe gets the [MCP servers you add in T3 Code](./tools.md) as well as the ones in its own config. If both have a server with the same name, Vibe uses the one from T3 Code. Skills and servers you switch off in T3 Code are off in its Vibe threads too, and your Vibe config stays as it is. If your Vibe config sets `enabled_skills`, Vibe uses only that list and ignores skills switched off in T3 Code.

A change in **Settings → Tools** applies to a Vibe thread from your next message. While a Vibe subagent or a background command is still running, a goal is active or a question is open, the thread keeps its current tools, and the change applies to the first message after that.

When a server that uses OAuth needs you to sign in, open **Settings → Tools**, select **Sign in** next to it, and approve in your browser. T3 Code keeps the sign-in for servers you added in T3 Code, and Vibe keeps it for the ones in its own config. If the browser can't open the last page, which is normal on a remote environment, paste that page's address into **Finish sign-in**.

If you sign in to a server from Vibe's own config while Vibe is working, the server connects when the turn ends. Finish one such sign-in before you start another. Vibe receives them all on the same port unless you give a server its own `redirect_port`, and a sign-in you abandon keeps that port for up to 10 minutes.

On Vibe 3.2.0 or later, [MCP apps](./html-renders.md#mcp-apps) from these servers appear below their tool calls. The T3 Code app asks before each tool an MCP app runs, because Vibe itself never asks and doesn't say which ones only read. Apps from Mistral connectors, and from tools a Vibe subagent calls, show as ordinary tool calls.

## Usage

Use `/usage` to check your monthly allowance and any weekly cap. If both are exhausted, the later reset determines when work can resume. If Vibe reports a limit and a future reset time, choose **Resume at reset** to retry automatically or **Snooze until reset** to hide the thread until then. A temporary rate limit usually clears sooner. Wait briefly and try again.

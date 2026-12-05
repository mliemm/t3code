# Mistral Vibe

Run [Mistral Vibe](https://github.com/mistralai/vibe) on your T3 Code server. Vibe is disabled by default and marked **Early Access**.

## Set up Vibe

1. Install Vibe on the server machine so `vibe-app-server` is on `PATH` (or note its full path).
2. Sign in on that host with `vibe`, or give the instance a `MISTRAL_API_KEY` in its **Environment** settings.
3. Open **Settings → Providers**, select the environment, enable **Vibe** (set **Binary path** if `vibe-app-server` isn't on `PATH`), and refresh provider status.

- **API key**: an instance's `MISTRAL_API_KEY` overrides the saved `vibe` login for that instance only.
- **Multiple instances**: instances on the same host share the `vibe` login unless each gets its own `MISTRAL_API_KEY`.
- **Updates**: Vibe is a `uv`/`pip` tool, so T3 Code never updates it. Update Vibe on the host yourself.

## Models and thinking

- **Models**: read from the host's Vibe config (`~/.vibe/config.toml`). Refresh provider status after editing it.
- **Thinking**: each model's own levels (`off`, `low`, `high`, `max`) become a **Thinking** picker. A model that reports no levels gets no picker.
- **Local model**: turn on **Use a local model** and set **Local API URL** and **Local model ID** to point Vibe at an OpenAI-compatible server such as vLLM, Ollama, LM Studio, or llama.cpp.

## Permission modes

- **Supervised**: Vibe's `ask` policy, which asks before commands and file edits.
- **Auto-accept edits** and **Auto**: Vibe's `accept-edits` policy. Vibe has no separate mode for these two, so they behave the same.
- **Full access**: Vibe's `auto-approve` policy, so no prompts.

T3 Code sets the thread's mode each time it opens the Vibe session, replacing whatever the session saved. When Vibe cannot run that mode, the message is not sent and the thread says why. This happens when your organization or `enable_auto_approve = false` rules the policy out, and in any mode but Full access when `config.toml` sets `bypass_tool_permissions = true`. Vibe can reload that file while a session is open. In any mode but Full access, T3 Code then closes the session and pauses its goal, if it has one.

Plan mode runs Vibe's `ask` policy with only `grep`, `read_file`, and the tools that report on a goal and end it enabled. A Vibe agent that sets its own `enabled_tools` replaces that list, so Plan mode does not run when the agent's list is empty or names another tool. Permissions govern Vibe's tool calls, not an OS sandbox.

## Features and limitations

- **Rewind**: rewinding to a turn uses Vibe's native `session/rewind`. Rewinding to the start of a thread is refused, because Vibe has no call that resets a conversation.
- **Forks**: forking from a turn uses Vibe's native fork, which starts a new session at the message after that turn and keeps every turn before it. Forking the last turn, or a thread with no turn to fork from, uses T3 Code's [portable handoff](./portable-handoffs.md) instead, because Vibe forks at a user message and would drop that turn's answer.
- **Attachments**: Vibe sees PNG, JPEG, GIF, and WebP images directly, and gets every attachment's saved path so it can open other files with its own tools. Those files sit outside your project, so Vibe may ask before reading one unless the thread has Full access, and `outside_workdir = "deny"` in Vibe's config can block it.
- **Switching worktrees**: the thread's Vibe session moves to the new folder with it.
- **Retries and warnings**: the thread shows when Vibe is retrying a model request, and lists Vibe's warnings. A warning sent between turns appears with your next message.
- **T3 tools**: Vibe gets T3 Code's MCP server for the thread, so it can use T3 tools. Turns continue if that server is unreachable.
- **Skills and commands**: the composer's `$` menu lists the skills a Vibe thread in that folder can use, and mentioning one invokes it. A project's own skills appear once you trust the folder in the `vibe` CLI. Commands built into the `vibe` CLI, such as `/help`, are not available.
- **Subagents**: outside Plan mode, T3 asks Vibe to use `delegate_task` for subagents, which creates ordinary child threads. Vibe's own subagents also show as subagent threads under the thread that started them. Their approval requests and questions appear on the parent thread, and stopping the parent stops them. While one is running, you cannot switch the thread to or from Plan mode. A restart of the thread's Vibe app server ends running subagents: they show as interrupted, or as failed when Vibe cannot restore them.
- **Usage**: reads Vibe's session logs under `~/.vibe/logs/session` (or `VIBE_HOME`), plus the account's budget from Vibe.
- **Context meter**: shows how full the thread's context is against the size at which Vibe compacts it. Per turn token counts leave out Vibe's own subagents.
- **Compaction**: send `/compact` to summarize the conversation now; Vibe also compacts a long one on its own. The thread shows either, and T3 sends its instructions again with your next message, or between two turns of a goal. Stopping a `/compact` restarts the thread's Vibe app server, and rewinding to the turn just before a compaction leaves the context compacted.
- **Goals**: send `/goal <objective>` and Vibe keeps working, turn after turn, until it completes the goal or stops it (no progress, repeated tool failures, a failed turn, or a spent quota or budget). `/goal pause`, `/goal resume`, `/goal clear` and `/goal` work as in [Messages and context](./composer.md); stopping pauses the goal, and so does restarting the thread's Vibe app server. T3 Code also pauses it, and says so in the thread, when Vibe takes more than three minutes to start the next turn. Rewinding is refused when it would leave goal turns behind that no later message of yours can remove.
- **Scheduled prompts**: Vibe's `/loop` and its scheduling tool are not available in T3 Code. A session that already has prompts scheduled in the `vibe` CLI, by you or by one of its subagents, keeps them, runs none of them here, and has no goals until they are removed there.
- **Usage limits**: a turn that Vibe refuses for payment or rate limiting is reported as a usage limit. The thread learns when the limit lifts only when your monthly allowance is fully used, so a short rate limit has no reset time.

## Troubleshooting

- **Status shows a version warning**: T3 Code rates Vibe 3.1.2 and newer as supported. Older versions are reported as unknown rather than broken.
- **A turn fails with "Vibe's session store for this thread is full"**: Vibe caps a session's recovery journal at 64 MiB, and a turn that fills it fails with `HarnessStoreCapacityError`. Large tool results count against it, so reading multi-megabyte images in one thread fills it fastest. Retry the turn; if it fails again, start a new thread, which gets a fresh store.
- **"This conversation is open in another Vibe process"**: Vibe lets one process use a session at a time. Close it in the `vibe` CLI, or stop the other `vibe-app-server`, then send your message again.
- **No models listed**: check that `vibe-app-server` runs on the host and that `~/.vibe/config.toml` has at least one `[[models]]` entry.
- **Turns fail with an auth error**: run `vibe` on the host to sign in, or set `MISTRAL_API_KEY` for that instance.

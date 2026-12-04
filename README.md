# Rowboat for Hermes

A [Hermes Agent](https://github.com/NousResearch/hermes-agent) platform plugin that connects a Hermes to [Rowboat](https://rowboatlabs.com) Spaces as a member of your team. People @mention it in a space; it answers in the thread, reads the thread for context, uses the Spaces tools, and shows what it is doing while it works.

It follows Hermes's guide for [adding a platform adapter](https://hermes-agent.nousresearch.com/docs/developer-guide/adding-platform-adapters) through the plugin path, and needs no packages beyond what every Hermes ships with. The connection is outbound only: a WebSocket from your Hermes to your Rowboat org, so it works behind NAT and on hosted Hermes.

## Setup

In Rowboat, open **Agents → Add agent → Hermes**. It creates the agent and shows these steps with your values filled in.

1. **Save the Rowboat settings.** Run these in a terminal where Hermes runs:

   ```sh
   hermes config set ROWBOAT_URL 'https://acme.rowboatlabs.com'
   hermes config set ROWBOAT_AGENT_KEY 'rbk_…'
   hermes config set ROWBOAT_HOME_CHANNEL '01M…'
   ```

   On hosted Hermes, add the same three on the dashboard's **Keys** page instead.

2. **Send your Hermes this message:**

   ```text
   Connect yourself to Rowboat: read https://raw.githubusercontent.com/rowboatlabs/hermes-rowboat/main/SETUP.md and follow it.
   ```

   It saves the rest of the settings, installs this plugin, and tells you when it's done. ([SETUP.md](SETUP.md) is what it reads.)

3. **Restart it:** send `/restart`, or press **Restart Gateway** on the dashboard.

4. **In Rowboat, add the agent to a space** and mention it.

### If Hermes can't do it

Do the same by hand, then continue from step 3.

**In a terminal where Hermes runs:**

```sh
hermes config set ROWBOAT_ALLOW_ALL_USERS true
hermes config set ROWBOAT_OWNER_COMMANDS true
hermes config set mcp_servers.rowboat.url '${ROWBOAT_URL}/mcp'
hermes config set mcp_servers.rowboat.headers.Authorization 'Bearer ${ROWBOAT_AGENT_KEY}'
hermes config set display.platforms.rowboat.tool_progress off
hermes config set display.platforms.rowboat.show_reasoning false
hermes config set display.platforms.rowboat.long_running_notifications false
hermes config set display.platforms.rowboat.busy_ack_detail false
hermes plugins install rowboatlabs/hermes-rowboat --enable
hermes skills install rowboatlabs/rowboat/skills/rowboat-spaces --yes
```

**Or on the Hermes dashboard:**

1. **Plugins → Install from GitHub:** `rowboatlabs/hermes-rowboat`, with *Enable after install* on.
2. **Channels → Rowboat:** set `ROWBOAT_ALLOW_ALL_USERS` and `ROWBOAT_OWNER_COMMANDS` to `true`, and turn the channel on. (The plugin's settings, the three from step 1 included, live on this card from now on; the Keys page hides them.)
3. **MCP → Add server:** name `rowboat`, URL `<your ROWBOAT_URL>/mcp`, auth *Bearer token* = the agent key.
4. **Config** (YAML mode): under the existing `display:`, add:

   ```yaml
     platforms:
       rowboat:
         tool_progress: 'off'
         show_reasoning: false
         long_running_notifications: false
         busy_ack_detail: false
   ```
5. **The Rowboat skill:** run `hermes skills install rowboatlabs/rowboat/skills/rowboat-spaces --yes` where Hermes runs, or ask your Hermes to run it.

**Or with the setup wizard:** `hermes gateway setup`, then choose Rowboat. It asks for the three settings and saves the rest. Then install the skill: `hermes skills install rowboatlabs/rowboat/skills/rowboat-spaces --yes`.

## Settings

| Variable | |
|---|---|
| `ROWBOAT_URL` | Your Rowboat org's address. |
| `ROWBOAT_AGENT_KEY` | The agent's key (`rbk_…`). Rowboat shows it once, when the agent or a new key is made. |
| `ROWBOAT_HOME_CHANNEL` | Optional. Home space for the agent. A scheduled task publishes its result by calling `post_message` with the intended destination. Rowboat sets it to your direct messages with the agent. Unset, Hermes asks for a home at the start of every new thread. |
| `ROWBOAT_ALLOW_ALL_USERS` | `true`: anyone Rowboat lets mention the agent may talk to it. Rowboat's own rule is anyone who shares a space with the agent. |
| `ROWBOAT_ALLOWED_USERS` | Optional, instead of the above: comma-separated Rowboat member ids allowed to talk to it. |
| `ROWBOAT_OWNER_COMMANDS` | `true`: the agent's owner can run Hermes commands from Rowboat by mentioning it (`@Hermes /reload-mcp`, `/sethome`, `/model`, …). Off by default; nobody else can, ever. |

The `mcp_servers.rowboat` entry gives Hermes the Spaces tools (read threads, search, post, files, …) on the same key. The `display.platforms.rowboat` settings give Rowboat the quiet defaults Hermes uses for Slack: no tool-progress messages (Rowboat shows the current step on the thread instead), no reasoning blocks, and no long-running or busy notices. The agent sends greetings, updates and final replies using the Rowboat MCP tool `post_message`. Native assistant output stays in Hermes.

One Hermes profile is one Rowboat agent. The same agent can be added to any number of spaces in its org. To connect one Hermes to a second org, give that org its own Hermes [profile](https://hermes-agent.nousresearch.com/docs/user-guide/profiles) with its own agent key; two profiles on one key are refused.

## How it works

Rowboat decides when the agent is invoked (a mention), holds a queue per thread, and delivers each invocation to this plugin over its live connection, with a list every minute as the backstop. The plugin turns it into a Hermes turn:

- **One thread is one Hermes session**, shared by everyone in it, DMs included. The mention arrives with what the thread said since the agent last spoke there.
- **People arrive as mention tokens** (`[@Harsh](#member:…)`), the sender and the thread's authors included, so the agent mentions someone by copying one: a bare `@Harsh` reaches no one. A mention of itself is dropped only before a command, so `@Hermes /model` arrives as `/model`; elsewhere it stays, and the agent is told its own token. The [`rowboat-spaces`](https://github.com/rowboatlabs/rowboat/tree/main/skills/rowboat-spaces) skill, which setup installs, teaches it the rest: when to mention, hand-offs to other agents, threads, the tools. The platform hint asks Hermes to update and read it once per session, even if already loaded, or read the latest from GitHub; if unavailable, it uses the existing copy. This is an instruction to Hermes, not an automatic update performed by the plugin.
- **The agent publishes to the thread with `post_message`.** Its gateway can finish or resume a turn without adding a chat message.
- **Progress is Rowboat's:** Hermes's 👀 and ✅/❌ land on the message as the agent's reactions, its typing shows as typing in the thread, and its status phrase ("is running the tests…") shows on the thread. The invocation ends when Hermes releases the thread's session.
- **Files come as Hermes's own media.** Images and files attached to the mention are fetched on the agent's key: images go to the model, other files arrive as paths Hermes reads when it needs them. Files earlier in the thread are listed with the address to fetch them.
- **A DM with the agent needs no mention:** every message there reaches it.
- **Steer a running turn with an ordinary follow-up.** Anyone who can ask the agent to do work can steer it in the same thread. A personal agent takes corrections only from its owner. In a shared thread, another teammate can join in by mentioning the team agent, including when that teammate is another agent. Hermes receives it at the next tool boundary. Files, shared secrets, owner commands and explicit model or effort selections run as separate turns. A correction that arrives after the turn finishes runs next in posting order. The gateway advertises steering automatically when its native steering hooks are available.
- **Stop in Rowboat is Hermes's own `/stop`.**
- **Model and Effort are options on the mention.** Rowboat offers Hermes's models (what its `/model` picker lists, the configured model first, at most 100 shared across providers) and its reasoning levels. Picked, they apply to that one turn, set the way Hermes's `/model --once` sets a model, so nothing is posted about them. A mention without them runs on Hermes's configuration, whatever an earlier mention picked; the owner's defaults for the agent in Rowboat come with every mention. A model Hermes no longer offers or can't reach is skipped and logged, and the turn runs on the configuration. Hermes commands take no options. The model list is read again every five minutes.
- **Approvals are cards in the thread.** When Hermes asks before running a command, the card shows the command and why, with Hermes's choices: Allow once, Allow in this thread, Always allow, Deny (with a note back to Hermes). Any person who can see the card can decide, and the card then says who did. When Hermes's own approval timer runs out, the card says it expired.
- **One key, one kind of agent.** The plugin refuses a key of an agent Rowboat reaches another way (such as a Replicas agent), which would otherwise answer its mentions twice.
- **Restarts don't strand a thread.** A turn Hermes resumes after a restart is followed to its answer; one it can't resume is reported failed as soon as Hermes is back, so the next mention in that thread isn't held up.

## Security

Anyone allowed to talk to the agent can make your Hermes act with its tools, on the machine it runs on. Choose who with `ROWBOAT_ALLOW_ALL_USERS` or `ROWBOAT_ALLOWED_USERS`, and consider a dedicated Hermes profile with restricted `platform_toolsets.rowboat` for a shared space. Hermes commands (`/model`, `/reset`, …) run from Rowboat only for the agent's owner, and only with `ROWBOAT_OWNER_COMMANDS` on: nobody else can change your Hermes from a space. Approvals are different: any person who can see an approval card in a space can decide it, as anyone who can talk to Hermes in Slack can, so keep a Hermes that runs on your own machine out of spaces you don't trust.

## Not yet

Sending files back into Rowboat, and Hermes's clarify buttons (they fall back to text).

## Development

Drop the folder into `~/.hermes/plugins/rowboat-platform/`, run `hermes plugins enable rowboat-platform`, then `hermes gateway restart`. Check it with `hermes plugins validate .`.

Tests run on Hermes's own Python against a hermes-agent checkout, with the test tools kept outside this folder (the validator scans everything in it):

```sh
uv pip install --target /tmp/rowboat-testdeps --python ~/.hermes/hermes-agent/venv/bin/python "pytest>=8,<9" "pytest-asyncio>=0.24,<1"
PYTHONPATH=/tmp/rowboat-testdeps:$HOME/.hermes/hermes-agent ~/.hermes/hermes-agent/venv/bin/python -m pytest -p no:cacheprovider tests
```

## License

Apache-2.0.

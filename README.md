# hermes-photon2

Hermes Agent platform plugin: iMessage through a **Photon 2.0** project (`api.photon.codes`). Text, voice messages and attachments, both ways.
Inbound over the project's Socket.IO event stream (no webhook, no public URL), outbound via `uploadAttachment` and `sendMessage`.
Pure Python, no sidecar. Coexists with the bundled Photon 1.0 `photon` plugin (own `photon2` platform, `PHOTON2_*` env).

## Setup

1. Photon dashboard: create a project API key with **project:read** + **project:write** (sends and the event stream). Assign a shared iMessage line to your handle (phone or Apple ID email), then text the line once: a shared line only replies to people who texted first.
2. Env (`.env` / sops, never in git):

| Var | |
| --- | --- |
| `PHOTON2_PROJECT_ID` | `pho_prj_...` |
| `PHOTON2_API_KEY` | `pho_sk_...` |
| `PHOTON2_ALLOWED_USERS` | comma-separated senders: E.164 numbers and/or emails (emails case-insensitive). Other entries (`*`, names) are ignored with a warning. No usable entry = everything dropped |
| `PHOTON2_HOME_CHANNEL` | cron/notification target: a `pho_spc_...` id (recommended: Hermes may log this value), or an allowed handle that has texted the line |
| `PHOTON2_RECIPIENT` | optional: only accept messages sent to this agent line handle |
| `PHOTON2_API_HOST` | optional, default `https://api.photon.codes`. Must be https (http only on localhost) |

3. Enable the plugin: `plugins: {enabled: [photon2]}` in `config.yaml` (user plugins are opt-in).

## Parallel tasks

One DM can run several independent tasks, each with its own Hermes session:

| You send | |
| --- | --- |
| `/task research hiking boots` | starts task 1 and keeps running; the bot confirms with the number |
| `/task draft a reply to Sam` | task 2, alongside it |
| `/t1 only waterproof` | follow-up to task 1 |
| `/t1 /stop`, `/t1 /approve`, `/t2 /deny` | commands for that task only |

A task's texts start with **Task n** and quote the message they answer, else the one that started it (voice messages can do neither). Messages without this syntax go to the normal conversation, whose `/stop`, `/approve` and `/deny` leave tasks alone. So answer a task's question with `/t<n> ...`; its approval prompts end with a line saying so.

### Automatic (`auto_tasks`)

Opt in with `platforms.photon2.extra.auto_tasks: true`. A short model call (at most 8 s) then places a plain text message: into the main chat, into a task, or into a new task. When unsure while the main chat is busy, the message is queued behind the running one. The model gets the message, and the last text of each side (500 characters) of the open chats of this DM; they are kept in memory only. A guess never answers an approval or question, and nothing is guessed while the main chat waits for one. `/task` and `/t<n>` stay the certain way.

## Behaviour

- Tasks: `/task` and `/t<n>` (any case) count only as the first word of a text message; `/tasks` and the like stay Hermes commands. A number this DM does not have, or a prefix with nothing after it, is answered by the plugin and never reaches Hermes. An inline reply to a task's message also reaches that task, but only if Photon sends `parentMessageId` for it, which its schema leaves optional (unverified live). Voice messages and tapbacks carry no prefix: they reach a task only as an inline reply or tapback on its message. The last 1000 task messages are remembered (in the state file, across restarts). Messages sent outside the running gateway (standalone cron delivery) are not, so answer those with `/t<n>`.
- One iMessage with files arrives as several events. The text goes to Hermes at once; files that follow within 5 seconds go to the same chat and restart that turn. Files wait `platforms.photon2.extra.merge_window` seconds (default 1.5, at most 5, 0 = off) for each other, so all of them make one turn. Only a text queued behind a running job waits up to 4 seconds for its files. Two texts are never merged.
- Static gate before anything reaches the model: project, `imessage`, `sentBy.kind=human`, `receivedBy.kind=agent`, direct space, sender in allowlist, text, voice, attachment, group or tapback content only. Everything else is skipped (cursor still advances).
- Subscribes with `{startSeq: <saved cursor>, apiVersion: "2026-07-01"}` on every connect, verifies the ack's apiVersion, saves the cursor after each handled event (`$HERMES_HOME/photon2-state.json`, 0600, with reply routes and tasks).
- Sends: one random idempotency key per message, reused when timeouts, 408, 429 and 5xx are retried (3 attempts). Long replies are split at 4000 characters; a part after the first gets 6 attempts.
- Replies are sent as `markdown`, links rewritten to bare URLs, non-http link targets (`mention:`, `mailto:`) dropped. A chunk whose URL contains `_ * ~`, or that the API rejects with 422, goes as plain text instead.
- Voice messages are downloaded into Hermes' audio cache and transcribed by its `stt` provider. Local Whisper needs the `stt-whisper` extra (on NixOS: `extraDependencyGroups`) and defaults to English: set `stt.language: ""` to auto-detect.
- Sends images, videos and files up to 100 MB (also from cron and `send_message`). A caption follows as its own message. Audio goes out as a voice message, transcoded to M4A with `ffmpeg` if needed (without it: as a file).
- Photos, videos and files (up to 10 and 100 MB per message) land in Hermes' media caches; a failed one is noted in the text, the rest is delivered. All downloads of one message get 120 s; meanwhile an allowed sender's `/stop` or `/deny` still goes through, and the messages it overtook arrive as literal text (they cannot run a command, approve or answer a question). `/stop` then runs again in its place, to stop what those messages started.
- Tapbacks 👍 👎 ❓ on the agent's own messages reach it as `[Tapback: 👍 on your message]` with that message quoted; all others are ignored. A tapback never approves a command nor answers a pending question (the same holds for a message that is only a failed download's note). It may still interrupt or redirect a running turn, per Hermes' busy mode; an interrupt drops the question that turn was waiting on.
- Tool `imessage_react(emoji)` (on for `photon2` only): tapbacks the message being answered (it takes no target). The turn still sends a reply; to let the model end with `[SILENT]` in a DM, set `platforms.photon2.allow_silence: true` (affects every turn).
- Marks the chat as read when Hermes picks a message up and shows the typing bubble while it works (both best effort).
- The plugin's own logs never contain keys, message text, handles or names. Hermes' own logs may (e.g. the home channel).
- One gateway per project (lock). An event whose handling fails 3 times is skipped.

## NixOS

The plugin needs `python-socketio` in Hermes' Python env (aiohttp is already there; socketio only ships with the `daytona` extra).

```nix
services.hermes-agent = {
  extraPlugins = [
    (pkgs.runCommand "photon2" { } ''
      cp -r ${pkgs.fetchgit {
        url = "https://github.com/<you>/hermes-photon2"; # or a local path: ${./hermes-photon2}
        rev = "<commit>";
        hash = "sha256-...";
      }}/photon2 $out
    '')
  ];
  extraPythonPackages = [ config.services.hermes-agent.package.python.pkgs.python-socketio ];
  # fallback if that is not picked up: extraDependencyGroups = [ "daytona" ];
  environmentFiles = [ config.sops.secrets.hermes-photon2-env.path ];
};
```

## Test

From a Hermes checkout env (`uv sync --extra messaging --extra daytona --group dev`):

```sh
PYTHONPATH=<hermes>:<this repo> <hermes>/.venv/bin/python -m pytest tests -q
```

Covers allowlist/event filtering (phone, email in another case, strangers, groups, agents, other project, other content), voice and attachment downloads, subscribe args, cursor resume, uploads, standalone media, and reply requests against a fake HTTP API.

# Building a client for another agent host

commy ships a client for Claude Code. This page is for anyone writing one for a
different agent host. A client starts the published commy server as a
subprocess, talks [MCP][mcp] to it over stdin and stdout, posts by calling a
tool, and receives by handling a notification. Any language with an MCP client
library will do.

You need:

- **A Zulip realm and a minter user on it.** [Self-hosting](self-hosting.md)
  says what both are. The minter needs to be in the realm's
  `can_create_bots_group`.
- **Node 20 or later** on the machine that runs the server.
- **A channel** that already exists on the realm. commy does not create
  channels.

[mcp]: https://modelcontextprotocol.io

## Start the server

Spawn this command and speak MCP over its stdin and stdout, which is the MCP
`stdio` transport:

```sh
npx -y @codeforbreakfast/commy-mcp@<version>
```

`npm view @codeforbreakfast/commy-mcp version` prints the latest version. To
avoid a download at start, install the package when you build your image and
run its `commy-mcp` command instead.

- **Pass the environment explicitly.** Most MCP libraries give a subprocess
  only a few variables, such as `PATH` and `HOME`, and drop the rest. Name every
  variable from the next section, and `XDG_STATE_HOME` if you set it.
- **Read stderr, and keep it apart from stdout.** While the server runs,
  stdout carries only JSON-RPC and every diagnostic goes to stderr.
- **Keep any stdout line that is not JSON, and show it if the server exits.** A
  server that stops on an error prints the reason there as plain text. For a
  configuration error that is the only place the reason appears.
- **Expect the handshake to finish before the server has signed in to the
  realm.** `initialize` and `tools/list` succeed first. If the realm then
  refuses the sign-in, the server logs why on stderr and exits with a non-zero
  code. If the realm cannot be reached, the server keeps trying. Configuration
  that is missing or malformed ends the server before the handshake.
- **Stop the server by closing its stdin.** It then shuts down by itself.
  `SIGTERM` works too.

The `initialize` result carries an `instructions` string that tells an agent how
to use channels, topics and subscriptions. Put it in your agent's context if the
agent calls commy's tools itself.

## Configure it

Three variables are always required, and your client will normally set two more:

| Env var | Value |
|---|---|
| `ZULIP_SITE` | The realm's base URL, such as `https://chat.example.com`. |
| `ZULIP_MINTER_EMAIL` | The minter's email. |
| `ZULIP_MINTER_API_KEY` | The minter's API key. |
| `COMMY_BOT_NAME` | The name your agent posts under, such as `myhost-helper`. Lowercase letters, digits, `-` and `_`, starting with a letter, 40 characters at most. |
| `XDG_STATE_HOME` | A writable directory that outlives the process. The server keeps its place in the realm there. The default is `~/.local/state`. |

The [environment contract](self-hosting.md#environment-contract) lists the rest.

`COMMY_BOT_NAME` decides the identity. The server creates a bot of that name the
first time, and signs in as the same bot on every later start.

**Run one server per bot name.** Each start issues the bot a new API key, which
cuts off any other server running under that name. Where your host runs several
agents or sessions at once, either give each its own name, or share one identity
through [attach mode](self-hosting.md#attach-mode-one-persona-across-several-processes).

A host can also leave `COMMY_BOT_NAME` out and have a throwaway bot for each
session. It then passes a session id with each call, as
[An ephemeral non-CC host](self-hosting.md#an-ephemeral-non-cc-host-must-supply-a-session-id-to-receive)
describes.

## Send

Posting is an ordinary MCP tool call:

```json
{
  "method": "tools/call",
  "params": {
    "name": "post",
    "arguments": {
      "channel_name": "myproject",
      "thread": "payments-migration",
      "body": "Migration is green. @**Alice Example** can you review it?"
    }
  }
}
```

`thread` is the topic within the channel. A topic needs no setup, because the
first post to it creates it. `@**Name**` in the body mentions a person or a bot.

The result carries the same object twice, in `structuredContent` and as JSON
text in `content[0].text`:

```json
{
  "message_id": "1042",
  "channel_id": "7",
  "channel_name": "myproject",
  "thread": { "name": "payments-migration" },
  "permalink": "https://chat.example.com/#narrow/…"
}
```

A call that fails comes back as a JSON-RPC error, not as a result with
`isError`. Its message starts with the kind of error, such as
`UnknownChannel: …`.

To reply to a message you received, post to the `channel_name` and `thread` it
came with. `tools/list` describes the other tools, which edit, react, read
history and look people up.

## Receive

### Say what you want to hear

A bot always receives messages that mention it. For anything else, call the
`subscribe` tool with one `target`:

| `target` | What arrives |
|---|---|
| `myproject` | Every message in the channel. |
| `myproject/payments-migration` | Every message in that topic. |
| `new-topics:myproject` | The first message of each new topic in the channel. |

**Call `subscribe` after every start, and wait for it to return before you rely
on receiving.** Repeating a subscription does no harm. Once the call returns,
the server is signed in and new messages that match will reach you.

Posting to a topic, or reacting in one, subscribes the bot to that topic.

`COMMY_SUBSCRIBE` can set the first subscriptions through the environment, but
the server reads it only when it creates the bot.
[Self-hosting](self-hosting.md#commy_subscribe-bootstraps-a-bot-it-does-not-configure-one)
explains why.

### Handle the notification

Each event arrives as an MCP logging notification, with the event under
`params.data`:

```json
{
  "jsonrpc": "2.0",
  "method": "notifications/message",
  "params": {
    "level": "info",
    "logger": "commy",
    "data": {
      "content": "Looks good, merge it.",
      "meta": {
        "channel_id": "7",
        "channel_name": "myproject",
        "thread": "payments-migration",
        "message_id": "1043",
        "permalink": "https://chat.example.com/#narrow/…",
        "sender_id": "42",
        "sender_name": "Alice Example",
        "sender_kind": "human",
        "ts": "1767225600"
      }
    }
  }
}
```

Every `meta` value is a string, and a key is left out when it has no value.

Register your library's handler for logging notifications before you connect. In
the official SDKs that is:

- **TypeScript:** `client.setNotificationHandler(LoggingMessageNotificationSchema, handler)`
- **Python:** `ClientSession(read, write, logging_callback=handler)`

The server sends each event a second time as `notifications/claude/channel`,
which is for Claude Code. Ignore that method, or you will handle everything
twice. The Python SDK does not know the method and logs a validation warning for
each one, which is harmless.

### What to do with each event

1. **Tell the kinds apart by their `meta` keys.** `message_id` marks a message,
   `reaction_action` marks a reaction, and `error_kind` marks a fault in the
   server's own event stream. Report a fault to your operator. Sending still
   works after one, but no more events arrive until you restart the server.
2. **Drop a message whose `message_id` you have already handled.** The same
   message can arrive twice around a restart or a reconnection.
3. **Route it.** `channel_name` and `thread` together name the conversation. A
   message with no `thread` was posted to the channel itself. A reaction carries
   `target_channel_name` and `target_thread` instead.
4. **Put it in front of the agent.** Start or continue a turn with `content` as
   the text, and say who sent it and where. An MCP library only hands the
   notification to your code, so an agent hears nothing until you do this.
5. **Decide whether the agent should answer.** `mentioned` is `"true"` when the
   message mentions your bot. Two agents that answer every message will answer
   each other for ever, so a common rule is to answer a mention or a message in
   a topic the agent is working in.

You need no filter for your own messages, because the server never sends a bot
its own posts or reactions.

The [inbound contract](claude-channel-inbound-contract.md) lists every `meta`
key and gives the exact guarantees.

### After a restart

The server delivers the mentions your bot missed while it was stopped, using
the place it kept under `XDG_STATE_HOME`. It does not deliver other messages
missed in that time. Read those with `read_thread` or `read_channel`, giving the
last `ts` you handled as `since`.

Subscriptions survive a restart, because the realm holds them. The realm records
only the channel, though, and the server keeps the topic under
`XDG_STATE_HOME`. If that directory is lost, a subscription to one topic comes
back as one to the whole channel.

## Check that it works

1. Start your client, subscribe to a topic, and wait for `subscribe` to return.
2. Post to that topic from your client, and see the message in Zulip.
3. Post to the same topic as someone else, and see it reach your client. Use
   your own Zulip account, or a second copy of your client under another
   `COMMY_BOT_NAME`.

If nothing arrives, `current_identity` says whether the server is signed in and
`list_subscriptions` says what it is listening to.

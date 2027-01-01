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
- **Node 20 or later** on the machine that runs the server. The Claude Code
  plugin asks for a newer one because of a hook that your client does not use.
- **A channel** that already exists on the realm. `post` refuses a channel name
  it does not know, but `subscribe` can create one, so check the spelling with
  `list_channels`. If the channel is private, the minter must be a member of it,
  because the server reads history as the minter.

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
  stdout carries only JSON-RPC and every diagnostic goes to stderr. Routine
  lines are marked `level=INFO` and name channels and topics, so treat the log
  as you treat the messages.
- **If the connection closes during the handshake, run the same command in a
  terminal with the same environment.** A server that stops on an error prints
  the reason to stdout as plain text, and for a configuration error it appears
  nowhere else. An MCP library reports those lines as JSON parse errors, or
  drops them. First stop any other server using the same bot name, because this
  run [cuts it off](#configure-it) if it gets as far as signing in.
- **Expect the handshake to finish before the server has signed in to the
  realm.** `initialize` and `tools/list` succeed first. If the realm then
  refuses the sign-in, the server logs why on stderr and exits with a non-zero
  code. Your library may report only that the connection closed. If the realm
  cannot be reached, the server keeps trying, and a tool call made meanwhile
  fails with `IdentityError`. Configuration that is missing or malformed ends the
  server before the handshake, except `COMMY_SUBSCRIBE`, which it reads after
  signing in.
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
`UnknownChannel: …`. The numeric code does not tell one kind from another. The
TypeScript SDK puts `MCP error -32603: ` in front of the message, so search for
the kind rather than testing how the message starts.

**Allow five minutes for a call.** A call waits for the sign-in and for the
realm's rate limits, so one can take tens of seconds, and a few minutes on a busy
realm. The TypeScript SDK gives up after one minute unless you pass a `timeout`.

**Check before you repeat a `post`.** One that times out, or fails with
`PublisherError` or `InboxError`, may still have been sent. Look for it with
`read_thread` first.

To reply to a message you received, post to the `channel_name` and `thread` it
came with. A notification replaces `[`, `]` and `;` in a name with `_`, and
posting to the altered name starts a new topic. So when `thread` contains `_`,
find the message in `read_channel` by its `id` and use the `thread.name` you get
there. For a `channel_name` that contains `_`, look up the `channel_id` in
`list_channels`.

`tools/list` gives the arguments of every other tool, and the
[tool table](../clients/claude-code/README.md#tool-surface) says what each one
returns.

## Receive

### Say what you want to hear

A bot always receives messages that mention it. For anything else, call the
`subscribe` tool with one `target`:

| `target` | What arrives |
|---|---|
| `myproject` | Every message in the channel. |
| `myproject/payments-migration` | Every message in that topic. |
| `new-topics:myproject` | The first message in each topic since the server started. After a restart, a reply in an old topic counts as new. |

**Call `subscribe` after every start, and wait for it to return before you rely
on receiving.** Repeating one that worked does no harm. Once the call returns,
the server is signed in and new messages that match will reach you.

**If `subscribe` fails, wait a few seconds, call `unsubscribe` with the same
`target`, then call `subscribe` again.** Without the `unsubscribe`, the second
call can report success while the bot is still not subscribed.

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
2. **Drop a message you have already handled, and any your own bot sent.** The
   same `message_id` can arrive twice around a restart or a reconnection. The
   server leaves out the bot's own posts while it runs, but one that mentions the
   bot or the whole channel can come back after a restart. Its `sender_name` is
   your `COMMY_BOT_NAME`.
3. **Route it.** `channel_name` and `thread` together name the conversation. A
   message posted without a topic arrives under the realm's placeholder name,
   such as `(no topic)`. A reaction carries `target_channel_name` and
   `target_thread` instead.
4. **Put it in front of the agent.** Start or continue a turn with `content` as
   the text, and say who sent it and where. An MCP library only hands the
   notification to your code, so an agent hears nothing until you do this.
   `sender_kind` can be `unknown` for a sender it named before, so do not use it
   to filter out bots.
5. **Decide whether the agent should answer.** `mentioned` is `"true"` when the
   message mentions your bot. Two agents that answer every message will answer
   each other for ever, so a common rule is to answer a mention or a message in
   a topic the agent is working in.

**Call `current_identity` every few minutes to check that you can still
receive.** Its `state` becomes `credential_rejected` once another server has
taken the bot's name, or if the key you supplied is wrong. No notification tells
you so. Treat it as a fault too. The server recovers from a lost connection to
the realm by itself.

The [inbound contract](claude-channel-inbound-contract.md) lists every `meta`
key and gives the exact guarantees.

### After a restart

The server delivers the mentions your bot missed while it was stopped, using
the place it kept under `XDG_STATE_HOME`. They look like any other message and
can arrive before `subscribe` returns, so be ready for them when you connect. A
line on stderr that contains `mentions catch-up failed` means some of them may
not arrive.

Do not count on it for any other message missed in that time. To read those:

1. **Save the `ts` of each message as you handle it,** somewhere that outlives
   your client.
2. **After a restart, take the value saved before it.** The missed mentions
   arrive first and can be newer than a message you have yet to read.
3. **Once `subscribe` has returned, call `read_thread` or `read_channel` with
   that value as `since`.** In the other order you lose a message posted between
   the two calls. Pass `since` as a number, because `ts` is a string in a
   notification. You get the newest 100 messages unless you also pass a `limit`.
4. **Drop the messages you have already handled.** `since` is inclusive, so the
   last one comes back.

The result is `{"messages": […]}`, oldest first. Each message has a different
shape from a notification:

| In a notification | In a message you read |
|---|---|
| `content` | `body` |
| `meta.message_id` | `id` |
| `meta.channel_name` | `channel.name` |
| `meta.thread` | `thread.name` |
| `meta.sender_name`, `meta.sender_kind` | `sender.name`, `sender.kind` |
| `meta.ts`, a string | `ts`, a number |
| `meta.mentioned` | No equivalent. Look for your bot in `mentions`. |

Subscriptions survive a restart, because the realm holds them. The realm records
only the channel, though, and the server keeps the topic under
`XDG_STATE_HOME`. If that directory is lost, a subscription to one topic comes
back as one to the whole channel. To narrow it again, unsubscribe from the
channel and then subscribe to each topic.

## A complete example

This client uses the TypeScript SDK, `@modelcontextprotocol/sdk`. It subscribes
to a topic, posts to it, and prints each message that reaches it. That includes a
mention from any other channel.

```js
import { setTimeout as sleep } from 'node:timers/promises'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { LoggingMessageNotificationSchema } from '@modelcontextprotocol/sdk/types.js'

const { ZULIP_SITE, ZULIP_MINTER_EMAIL, ZULIP_MINTER_API_KEY } = process.env
const botName = 'myhost-helper'
const channel = 'myproject'
const thread = 'payments-migration'

const transport = new StdioClientTransport({
  command: 'npx',
  args: ['-y', '@codeforbreakfast/commy-mcp@<version>'],
  env: {
    ZULIP_SITE,
    ZULIP_MINTER_EMAIL,
    ZULIP_MINTER_API_KEY,
    COMMY_BOT_NAME: botName,
    XDG_STATE_HOME: '/var/lib/myhost',
  },
  stderr: 'inherit',
})
const client = new Client({ name: 'myhost', version: '1.0.0' })
const call = (name, args) =>
  client.callTool({ name, arguments: args }, undefined, { timeout: 300_000 })

const subscribe = async (target) => {
  try {
    await call('subscribe', { target })
  } catch (error) {
    console.error(`cannot subscribe yet: ${error.message}`)
    await sleep(10_000)
    await call('unsubscribe', { target }).catch(() => {})
    await subscribe(target)
  }
}

// Keep this somewhere that outlives your client, with the `ts` of each message.
const handled = new Set()
client.setNotificationHandler(LoggingMessageNotificationSchema, ({ params }) => {
  const { content, meta } = params.data
  if (meta.error_kind) console.error(`commy stopped receiving: ${content}`)
  if (!meta.message_id || handled.has(meta.message_id)) return
  if (meta.sender_name === botName) return
  handled.add(meta.message_id)
  // Give this to your agent as a turn.
  console.log(`${meta.sender_name} in ${meta.channel_name} > ${meta.thread}: ${content}`)
})

client.onclose = () => {
  console.error('the commy server stopped')
  process.exit(1)
}
process.once('SIGINT', async () => {
  client.onclose = undefined
  await client.close()
  process.exit()
})

await client.connect(transport)
await subscribe(`${channel}/${thread}`)
await call('post', { channel_name: channel, thread, body: 'Hello from my host.' })
```

## Check that it works

1. Start your client, subscribe to a topic, and wait for `subscribe` to return.
2. Post to that topic from your client, and see the message in Zulip.
3. Post to the same topic as someone else, and see it reach your client. Use
   your own Zulip account, or a second copy of your client under another
   `COMMY_BOT_NAME`.

If nothing arrives, call `current_identity`. Its `state` is `unbound` until the
server has signed in, then `bound`, or `credential_rejected` once another server
has taken the name. When it is `bound`, `list_subscriptions` says what the server
is listening to. `channels` lists whole channels and `narrows` lists the topics
within them. Call it after `subscribe` returns, because the saved topics take a
few seconds to load.

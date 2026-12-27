# WebQQ

A lightweight web-based QQ client that connects to a local [NapCat](https://github.com/NapNeko/NapCatQQ) or [SnowLuma](https://github.com/SnowLuma/SnowLuma) OneBot v11 server, records recent messages, and provides browser and terminal interfaces for reading and sending messages.

## Features

- Real-time message sync via WebSocket
- Last 1000 messages per chat (group / private) persisted to disk
- Browser-based UI with dark theme
- Token-based web login
- Configurable NapCat, SnowLuma or NotRainMeow backend with automatic reconnection
- Chat list with friend/group name resolution
- Marks private/group chats as read when opened
- Folder-copy plugin system with per-plugin config and web UI controls
- Auto-approves friend requests and group invitations for the logged-in account
- Group lifecycle notices and recall tags are shown in chat history
- Images, files, video, voice, merged forwards, JSON cards, music, contacts, locations, and other structured messages render in web and terminal clients
- Browse and send QQ custom faces, browse/create QQ collections, save message snapshots, and send Bilibili/Weibo/custom mini-app cards
- Long text messages fold automatically in both WebUI and TUI while leaving attachments visible
- The web client and plugins can combine existing messages or authored text nodes into merged forwards
- Send private online files/folders and receive, refuse, or cancel pending online transfers
- Send native QQ dice and rock-paper-scissors messages with random or explicitly selected results

## Requirements

- Python 3.8+
- A running NapCat, SnowLuma or NotRainMeow instance with a OneBot v11 WebSocket server

## Quick Start

1. Install NapCat, SnowLuma or NotRainMeow and add a **WebSocket Server** (not client) listener. Pick any port and copy the generated token.
2. `pip install -r requirements.txt`
3. `cp config.json.example config.json`
4. Edit `config.json`:
   - Set `backend` to `napcat`, `snowluma` or `nrm`
   - Set `ws_token` to the token from step 1
   - Set `ws_url` to the backend WebSocket URL
   - Set `web_token` to your desired browser login password
5. `python3 webqq.py`

Then open `http://localhost:8080` (or your configured `web_port`) in a browser.

For NapCat, use a URL such as `ws://localhost:49341/?message_post_format=array`. For SnowLuma, configure a Universal WebSocket server with array message format and self-message reporting, then use its URL such as `ws://localhost:3001/`:

```json
{
  "backend": "snowluma",
  "ws_url": "ws://localhost:3001/",
  "ws_token": "your-token"
}
```

For NotRainMeow 0.19.0, use the SnowLuma WebSocket settings above with `"backend": "nrm"`. Temporary private messages include the source group ID when available.

SnowLuma and NotRainMeow compatibility is best-effort. Private online file transfers and collection creation are unavailable there; the API reports these as unsupported and the WebUI/TUI disable their controls.

## Terminal Client

WebQQ also includes a keyboard-first terminal client. It connects to the same HTTP/WebSocket server and works locally, remotely, and over SSH:

```bash
python3 webqq_tui.py
```

For a local server, the client reads `web_port` from this repository's `config.json`. Use `--url` or `WEBQQ_URL` to connect to a different server. Use `--token`, or the `WEBQQ_TOKEN` environment variable, when web authentication is enabled; if neither is supplied, the client prompts without echoing the token. `--download-dir` selects where attachments are saved.

The main controls are `Tab` / `Shift+Tab` to move focus, arrow keys or `j` / `k` to navigate, `Enter` to open a chat, open a merged forward, or send, `Ctrl+J` to insert a newline, `Esc` to return, `Ctrl+F` to filter or search, `r` to reply, `e` to react with a face, `x` to revoke, `p` to poke the selected sender, `s` to send a private-chat window vibration, `Ctrl+I` to send an inline image, `Ctrl+O` to upload a file, `d` to download an attachment, and `q` to quit. Press `Ctrl+P` for the searchable action palette and `F1` or `?` outside the composer for complete keyboard help. `Space` selects messages for combined forwarding; the action palette also exposes custom forwards, temporary chats, clipboard actions, reaction details, QQ-face insertion, plugin send targets, contacts/profile, plugin administration, themes, backgrounds, and media/avatar previews.

Image previews use color terminal cells and fall back to attachment metadata when an image cannot be loaded. Audio and video can be downloaded and opened explicitly with the system viewer. The TUI can upload, preview, or clear the WebUI conversation background, but terminals cannot place that image behind interactive text. Terminals below 80 columns and portrait terminals use a mobile-style one-pane flow; the minimum supported terminal size is 32 columns by 10 rows.

## Configuration

Configuration is stored in `config.json` (gitignored). A template is provided in `config.json.example`.

| Key              | Default                                                | Description                                       |
| ---------------- | ------------------------------------------------------ | ------------------------------------------------- |
| `backend`        | `napcat`                                               | Backend adapter: `napcat` or `snowluma`            |
| `ws_url`         | `ws://localhost:49341/?message_post_format=array`      | Backend OneBot WebSocket URL                      |
| `ws_token`       | *(empty)*                                              | Bearer token for the backend WebSocket server     |
| `napcat_token`   | *(empty)*                                              | Legacy alias for `ws_token`; `ws_token` takes precedence |
| `window_vibration_action` | *(empty)*                                      | Optional NapCat action supplied by a plugin for private window vibration; NapCat 4.18.2 leaves this unsupported |
| `web_port`       | `8080`                                                 | Port for the web UI server                        |
| `web_token`      | *(empty)*                                              | Password for browser login. Empty = no auth required |
| `web_background_image` | *(empty)*                                         | WebUI conversation background; HTTP(S) URL or server-local path |
| `flush_interval` | `15`                                                   | Seconds between message-to-disk flushes           |
| `plugins.enabled` | `{}`                                                  | Per-plugin enable/disable overrides                |

- `config.json` is auto-created from defaults on first run if missing.
- `config.json.example` tracks the schema and should be committed to git.

## Data Storage

Messages are stored under `data/` as one JSON file per chat (`data/group_12345.json`, `data/private_67890.json`). Each file holds up to 1000 messages. The `data/` directory is gitignored.

### Repairing older SnowLuma messages

The repair command fixes saved sender-direction flags and recovers outgoing
private messages previously filed under your own account. It verifies the logged-in
SnowLuma account and uses read-only `get_msg` lookups where a recipient is missing.
Messages whose recipient cannot be verified remain in place and appear in the report.
System messages and local outgoing placeholders are preserved.

Preview changes while WebQQ is running:

```bash
python3 -m webqq_app.repair_messages --report /tmp/webqq-repair-preview.json
```

Stop all WebQQ instances before applying; the command refuses to apply while
`WebQQ.service` is active and also detects files changed since its snapshot:

```bash
sudo systemctl stop WebQQ.service
python3 -m webqq_app.repair_messages --apply --report /tmp/webqq-repair-applied.json
sudo systemctl start WebQQ.service
```

Every affected file is backed up under `data/repair-backups/<timestamp>-<id>/`
before writes begin. `manifest.json` lists original/new hashes, previously absent
destination files, and the transaction result. Applying a repair does not trim
saved records; normal WebQQ retention still applies when the service reloads.
An ordinary write failure rolls back completed writes. After a process interruption,
inspect the manifest before starting WebQQ. To roll back manually, stop WebQQ,
restore files marked `existed: true` from the backup, and remove newly created
files marked `existed: false`. Keep the backup until the repaired conversations
have been checked.

## Plugins

Install plugins by copying a folder into `plugins/`, then open **Plugins** in the web UI to refresh, enable/disable, edit config, or restart a plugin. The bundled `plugins/echo/` plugin is a minimal example using `{"prefix": "/echo", "respond_to_self": false, "echo_empty_payload": false, "self_response_delay_seconds": 0.35}`.

See [Plugin Guide](docs/plugins.md) for the folder format, event schema, and plugin context API.

## API

| Method | Path                               | Description              |
| ------ | ---------------------------------- | ------------------------ |
| POST   | `/api/login`                       | Authenticate with token  |
| GET    | `/api/chats`                       | List chats               |
| GET    | `/api/messages?chat_id=X&limit=50` | Get messages (paginated) |
| GET    | `/api/forward?id=X`                | Load a merged forward    |
| POST   | `/api/send`                        | Send a message           |
| POST   | `/api/send-forward`                | Send a merged forward    |
| POST   | `/api/poke`                        | Poke a chat participant  |
| POST   | `/api/window-vibration`            | Send a private window vibration |
| GET    | `/api/custom-faces`                | Browse QQ custom faces   |
| POST   | `/api/send-custom-face`            | Send a QQ custom face    |
| GET/POST | `/api/collections`               | Browse or create QQ collections |
| POST   | `/api/collections/from-message`    | Save a message snapshot to collections |
| POST   | `/api/send-mini-app`               | Generate and send a mini-app card |
| POST   | `/api/send-game`                   | Send random or forced dice/RPS |
| GET    | `/api/online-files`                | List private online transfers |
| POST   | `/api/online-files/send`           | Send a private online file |
| POST   | `/api/online-files/send-folder`    | Send a private online folder |
| POST   | `/api/online-files/action`         | Receive, refuse, or cancel an online transfer |
| POST   | `/api/message/emoji-like`          | React to a message       |
| POST   | `/api/message/revoke`              | Revoke a recent self message |
| POST   | `/api/mark-read`                   | Mark a chat as read      |
| GET    | `/api/status`                      | Connection status        |
| GET    | `/api/plugins`                     | List plugin status       |
| WS     | `/ws`                              | Real-time message feed   |

## Backend Behavior

- Built-in QQ faces load through WebQQ's `/qface/` mirror; browsers do not
  contact Koishi. The server caches requested files under `data/qface-cache/`,
  refreshing the manifest after 24 hours and images after seven days. Cached
  files remain available when Koishi is unreachable; uncached failures use
  the existing text fallback. Custom QQ stickers use their existing handling.
- Recalled messages remain visible and replyable, with a recalled tag and a system notice.
- Friend requests are approved automatically.
- Group invitations for the logged-in account are approved automatically.
- Group add requests from other users joining groups you manage are ignored.
- Opening a private or group chat marks that chat as read. SnowLuma requires the latest stored message ID for this action.
- The selected backend is shown in the WebUI and TUI status line.
- Reply and combined-forward reference IDs accept signed, nonzero OneBot message IDs.
- SnowLuma history uses message-ID cursors and preserves outgoing private recipients.
- Local-file uploads require paths accessible to the backend. Sharing upload files
  with a Docker-hosted SnowLuma instance remains a separate deployment task.

## TODO

- Rich sending for Markdown cards and locations.
- Request-management UI for reviewing and manually approving or rejecting pending requests.
- Group file management: folders, delete/move/rename/transfer, file-system info, and root/folder listings.
- Group notice and essence-message management.
- Input-status, user-status, and profile-like features.
- Expanded media helpers: OCR, custom face fetch, record conversion, private file URLs, and richer file streaming controls.
- Bot/system controls: status/version details, restart/exit, cache cleanup, packet/rkey/clientkey/credentials diagnostics.

## License

GPLv3 — see [LICENSE](LICENSE).

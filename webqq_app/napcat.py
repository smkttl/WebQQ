from .common import *
import hashlib
from .mentions import MENTION_PATTERN
from .qzone import delete_qzone_post, publish_qzone_post

class OneBotConnection:
    backend = "napcat"

    def __init__(self, ws_url, token, store, plugins=None, config=None, request_store=None):
        self.ws_url = ws_url
        self.token = token
        self.store = store
        self.plugins = plugins
        self.config = config if config is not None else {}
        self.request_store = request_store
        self.session = None
        self.ws = None
        self._pending = {}
        self._stream_pending = {}
        self._subscribers = []
        self._plugin_tasks = set()
        self._contact_request_lock = asyncio.Lock()
        self._custom_faces = {}
        self._connection_tasks = None

    def _start_connection_task(self, coroutine):
        task = asyncio.create_task(coroutine)
        if self._connection_tasks is not None:
            self._connection_tasks.add(task)
            task.add_done_callback(self._connection_tasks.discard)
        return task

    @property
    def backend_name(self):
        return backend_name(self.backend)

    def is_connected(self):
        return self.ws is not None

    def capabilities(self):
        return backend_capabilities(self.backend)

    def capability_error(self, capability):
        return capability_error(self.backend, capability)

    async def start(self):
        async with aiohttp.ClientSession() as self.session:
            while True:
                try:
                    await self._connect_and_listen()
                except Exception as e:
                    print(f"[{self.backend}] error: {e}, reconnecting in 5s...")
                await asyncio.sleep(5)

    async def _connect_and_listen(self):
        headers = {}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        async with self.session.ws_connect(self.ws_url, headers=headers) as ws:
            self.ws = ws
            print(f"[{self.backend}] connected")
            self._connection_tasks = set()
            # Never block the reader on event processing: an event may itself
            # await an API response delivered over this same socket.
            events = asyncio.Queue()
            self._start_connection_task(self._process_events(events))
            self._start_connection_task(self._fetch_contacts())
            if self.request_store:
                self._start_connection_task(self._fetch_contact_requests())
            try:
                async for raw_msg in ws:
                    if raw_msg.type == aiohttp.WSMsgType.TEXT:
                        try:
                            data = json.loads(raw_msg.data)
                        except (ValueError, TypeError):
                            continue
                        if not isinstance(data, dict):
                            continue
                        if data.get("echo") is not None:
                            await self._handle(data)
                        else:
                            events.put_nowait(data)
                    elif raw_msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        break
            finally:
                self.ws = None
                tasks = list(self._connection_tasks)
                for task in tasks:
                    task.cancel()
                for future in list(self._pending.values()):
                    if not future.done():
                        future.set_result(None)
                self._pending.clear()
                for queue in self._stream_pending.values():
                    queue.put_nowait({"data": {"type": "error"}})
                self._stream_pending.clear()
                await asyncio.gather(*tasks, return_exceptions=True)
                self._connection_tasks = None

    async def _process_events(self, events):
        while True:
            data = await events.get()
            try:
                await self._handle(data)
            except Exception as error:
                print(f"[{self.backend}] event processing failed: {error}")
            finally:
                events.task_done()

    async def _fetch_contacts(self):
        try:
            login = await self._request("get_login_info", {})
            if login and login.get("status") == "ok":
                info = login.get("data") or {}
                self.store.set_self_user(info.get("user_id"), info.get("nickname") or info.get("name") or "")
        except Exception:
            pass
        try:
            friends = await self._request("get_friend_list", {})
            if friends and friends.get("status") == "ok":
                for f in (friends.get("data") or []):
                    uid = f.get("user_id")
                    if uid:
                        remark = str(f.get("remark") or "")
                        nickname = str(f.get("nickname") or f.get("nick_name") or "")
                        name = remark or nickname or str(uid)
                        self.store.remember_private_user(uid)
                        self.store.ensure_chat(
                            f"private_{uid}", name, "private", user_id=uid,
                            nickname=nickname, remark=remark,
                        )
                        self.store._nicknames[str(uid)] = name
        except Exception:
            pass
        try:
            groups = await self._request("get_group_list", {})
            if groups and groups.get("status") == "ok":
                for g in (groups.get("data") or []):
                    gid = g.get("group_id")
                    if gid:
                        name = g.get("group_name", "") or str(gid)
                        self.store.ensure_chat(f"group_{gid}", name, "group")
                        self._start_connection_task(self._fetch_group_members(gid))
        except Exception:
            pass

    async def _fetch_group_members(self, group_id):
        try:
            resp = await self._request("get_group_member_list", {"group_id": group_id})
            if resp and resp.get("status") == "ok":
                members = {}
                details = []
                for m in (resp.get("data") or []):
                    uid = m.get("user_id")
                    if uid:
                        uid = str(uid)
                        detail = simplify_group_member(m, fallback_name=self.store._nicknames.get(uid))
                        nick = detail["display_name"]
                        members[uid] = nick
                        details.append(detail)
                        if nick != uid:
                            self.store._nicknames[uid] = nick
                self.store.set_group_members(group_id, members, details)
                self.store.refresh_private_temp_names_for_group(group_id)
        except Exception:
            pass

    async def _fetch_contact_requests(self):
        try:
            response = await self._request("get_group_system_msg", {"count": 100}, timeout=30)
            data = response.get("data") if response and response.get("status") == "ok" else {}
            seen = set()
            for key, sub_type in (("invited_requests", "invite"), ("InvitedRequest", "invite"), ("join_requests", "add")):
                for item in data.get(key, []) if isinstance(data, dict) else []:
                    if not isinstance(item, dict) or item.get("checked"):
                        continue
                    flag = str(item.get("request_id") or item.get("flag") or "")
                    identity = (sub_type, flag)
                    if not flag or identity in seen:
                        continue
                    seen.add(identity)
                    event = dict(item)
                    event.update({"request_type": "group", "sub_type": sub_type, "flag": flag})
                    record, created = self.request_store.upsert(event, source="backfill")
                    if created:
                        await self._broadcast_contact_request(record)
        except Exception as error:
            print(f"[napcat] group request backfill failed: {error}")

        try:
            response = await self._request("get_doubt_friends_add_request", {"count": 50}, timeout=30)
            data = response.get("data") if response and response.get("status") == "ok" else None
            candidates = data if isinstance(data, list) else []
            if isinstance(data, dict):
                for value in data.values():
                    if isinstance(value, list):
                        candidates.extend(value)
            for item in candidates:
                if not isinstance(item, dict) or item.get("isDecide") or item.get("checked"):
                    continue
                flag = str(item.get("reqTime") or item.get("request_id") or item.get("flag") or "")
                if not flag:
                    continue
                event = dict(item)
                event.update({
                    "request_type": "friend", "sub_type": "add", "flag": flag,
                    "user_id": item.get("uin") or item.get("user_id") or item.get("peerUin"),
                    "user_name": item.get("nick") or item.get("nickname") or item.get("name"),
                    "comment": item.get("msg") or item.get("message") or item.get("source"),
                })
                record, created = self.request_store.upsert(event, source="doubt_backfill")
                if created:
                    await self._broadcast_contact_request(record)
        except Exception as error:
            print(f"[napcat] friend request backfill unavailable: {error}")

    async def _request(self, action, params, timeout=10):
        ws = self.ws
        if not ws:
            return None
        echo = f"{action}-{uuid.uuid4().hex[:10]}"
        fut = asyncio.get_event_loop().create_future()
        self._pending[echo] = fut
        try:
            await ws.send_json({"action": action, "params": params, "echo": echo})
            return await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            return None
        finally:
            self._pending.pop(echo, None)
            if not fut.done():
                fut.cancel()

    async def _stream_file(self, file_ref, timeout=120):
        ws = self.ws
        if not ws or not file_ref:
            return None
        echo = f"download_file_stream-{uuid.uuid4().hex[:10]}"
        queue = asyncio.Queue()
        self._stream_pending[echo] = queue
        chunks = {}
        info = {}
        received = 0
        try:
            await ws.send_json({
                "action": "download_file_stream",
                "params": {"file": file_ref, "chunk_size": 256 * 1024},
                "echo": echo,
            })
            while True:
                try:
                    data = await asyncio.wait_for(queue.get(), timeout=timeout)
                except asyncio.TimeoutError:
                    return None
                payload = data.get("data") or {}
                if data.get("status") != "ok" or not isinstance(payload, dict):
                    return None
                data_type = payload.get("data_type")
                if data_type == "file_info":
                    info = payload
                    try:
                        if int(info.get("file_size") or 0) > MAX_FILE_PROXY_SIZE:
                            return None
                    except (TypeError, ValueError):
                        pass
                elif data_type == "file_chunk":
                    try:
                        index = int(payload.get("index", len(chunks)))
                        chunk = base64.b64decode(payload.get("data", ""))
                        previous = chunks.get(index, b"")
                        received += len(chunk) - len(previous)
                        if received > MAX_FILE_PROXY_SIZE:
                            return None
                        chunks[index] = chunk
                    except Exception:
                        return None
                elif data_type == "file_complete":
                    return {
                        "name": info.get("file_name") or "",
                        "size": info.get("file_size") or payload.get("total_bytes"),
                        "body": b"".join(chunks[i] for i in sorted(chunks)),
                    }
                elif payload.get("type") == "error":
                    return None
        finally:
            self._stream_pending.pop(echo, None)

    async def stream_file_candidates(self, candidates):
        for candidate in candidates:
            result = await self._stream_file(candidate)
            if result:
                return result
        return None

    async def _handle(self, data):
        echo = data.get("echo")
        if echo and echo in self._stream_pending:
            await self._stream_pending[echo].put(data)
            return
        if echo and echo in self._pending:
            fut = self._pending.pop(echo)
            if not fut.done():
                fut.set_result(data)
            return
        post_type = data.get("post_type")
        if post_type in ("message", "message_sent") and data.get("self_id"):
            if str(self.store._self_user.get("user_id")) != str(data["self_id"]):
                self.store.set_self_user(data["self_id"])
        if post_type == "message":
            await self._resolve_forward_segments(data)
            simplified = self.store.add(data)
            if simplified:
                await self._broadcast({"type": "new_message", "data": simplified})
                self._dispatch_plugins("message", {"message": simplified}, raw=data)
        elif post_type == "message_sent":
            await self._resolve_forward_segments(data)
            simplified = self.store._simplify(data)
            reconciled = self.store.reconcile_self_message(simplified)
            if reconciled.get("ignored"):
                return
            if reconciled.get("replaced"):
                await self._broadcast({
                    "type": "message_update",
                    "data": {
                        "chat_id": reconciled["message"].get("chat_id"),
                        "message_id": reconciled["message"].get("message_id"),
                        "local_id": reconciled.get("local_id"),
                        "message": reconciled["message"],
                    },
                })
            else:
                await self._broadcast({"type": "new_message", "data": reconciled["message"]})
            self._dispatch_plugins("message", {"message": reconciled["message"]}, raw=data)
        elif post_type == "notice" and data.get("notice_type") == "group_msg_emoji_like":
            message_id = data.get("message_id")
            if message_id is not None:
                chat_id = f"group_{data['group_id']}" if data.get("group_id") else None
                notice_user = extract_notice_user(data, chat_id=chat_id, store=self.store)
                reactions = normalize_emoji_likes(data.get("likes") or data.get("like") or [], message_id=message_id)
                applied = self.store.apply_reactions(message_id, reactions, chat_id=chat_id, notice_user=notice_user, operation=("add" if data["is_add"] else "remove") if isinstance(data.get("is_add"), bool) else data.get("sub_type") if data.get("sub_type") in ("add", "remove") else None)
                if applied:
                    affected = {str(r["emoji_id"]) for r in reactions}
                    reactions = list(applied["reactions"])
                    remaining = {str(r["emoji_id"]) for r in reactions}
                    reactions.extend({"emoji_id": eid, "count": 0, "users": []} for eid in affected - remaining)
                payload = {
                    "message_id": str(message_id),
                    "reactions": reactions,
                }
                if applied:
                    payload["chat_id"] = applied["chat_id"]
                await self._broadcast({
                    "type": "emoji_like",
                    "data": payload,
                })
            self._dispatch_plugins("notice", {"notice": data}, raw=data)
        elif post_type == "notice" and data.get("notice_type") in ("friend_recall", "group_recall"):
            message_id = data.get("message_id")
            if message_id is not None:
                chat_id = None
                if data.get("notice_type") == "group_recall" and data.get("group_id"):
                    chat_id = f"group_{data['group_id']}"
                elif data.get("notice_type") == "friend_recall" and data.get("user_id"):
                    chat_id = f"private_{data['user_id']}"
                recalled = self.store.mark_recalled(
                    message_id,
                    chat_id=chat_id,
                    operator_id=data.get("operator_id"),
                    recalled_at=data.get("time"),
                )
                if recalled:
                    msg = recalled["message"]
                    await self._broadcast({
                        "type": "message_update",
                        "data": {
                            "chat_id": recalled["chat_id"],
                            "message_id": msg.get("message_id"),
                            "message": msg,
                            "patch": {
                                "recalled": True,
                                "recalled_at": msg.get("recalled_at"),
                                "recall_operator_id": msg.get("recall_operator_id"),
                            },
                        },
                    })
                    if not recalled.get("already_recalled"):
                        system = self.store.add_system_message(
                            recalled["chat_id"],
                            recall_notice_text(data),
                            notice_type=data.get("notice_type", ""),
                            operator_id=data.get("operator_id"),
                            target_id=data.get("user_id"),
                        )
                        if system:
                            await self._broadcast({"type": "new_message", "data": system})
            self._dispatch_plugins("notice", {"notice": data}, raw=data)
        elif post_type == "notice":
            system = self._notice_to_system_message(data)
            if system:
                await self._broadcast({"type": "new_message", "data": system})
            self._dispatch_plugins("notice", {"notice": data, "system_message": system}, raw=data)
        elif post_type == "request":
            await self._handle_request(data)
            self._dispatch_plugins("request", {"request": data}, raw=data)

    def _dispatch_plugins(self, event_type, payload, raw=None):
        if not self.plugins:
            return
        task = asyncio.create_task(self.plugins.dispatch(event_type, payload, raw=raw))
        self._plugin_tasks.add(task)
        task.add_done_callback(self._plugin_tasks.discard)

    def _notice_to_system_message(self, data):
        chat_id = notice_chat_id(data)
        if not chat_id:
            return None
        text = notice_text(data)
        if not text:
            return None
        return self.store.add_system_message(
            chat_id,
            text,
            notice_type=data.get("notice_type", ""),
            sub_type=data.get("sub_type", ""),
            operator_id=data.get("operator_id"),
            target_id=data.get("user_id") or data.get("target_id"),
        )

    async def _handle_request(self, data):
        if not self.request_store:
            await self._auto_approve_legacy_request(data)
            return
        record, _ = self.request_store.upsert(data)
        if not record:
            return
        await self._broadcast_contact_request(record)
        if not self.config.get("auto_approve_requests", DEFAULT_CONFIG["auto_approve_requests"]):
            return
        if record["request_type"] == "friend" or (
            record["request_type"] == "group" and record["sub_type"] == "invite"
        ):
            record, response = await self.act_on_contact_request(record["id"], True, auto=True)
            if not response or response.get("status") != "ok":
                print(f"[napcat] failed to auto-approve request: {response}")

    async def _auto_approve_legacy_request(self, data):
        request_type = data.get("request_type")
        flag = data.get("flag")
        if not flag:
            return
        if request_type == "friend":
            await self._request("set_friend_add_request", {"flag": str(flag), "approve": True}, timeout=10)
        elif request_type == "group" and data.get("sub_type") == "invite":
            await self._request("set_group_add_request", {"flag": str(flag), "approve": True}, timeout=10)

    async def _broadcast_contact_request(self, record):
        if not record:
            return
        await self._broadcast({
            "type": "contact_request_update",
            "data": record,
            "pending_count": self.request_store.pending_count() if self.request_store else 0,
        })

    async def act_on_contact_request(self, request_id, approve, remark="", reason="", auto=False):
        if not self.request_store:
            raise RuntimeError("contact request store is unavailable")
        async with self._contact_request_lock:
            record = self.request_store.get(request_id)
            if not record:
                raise KeyError("request not found")
            if record.get("status") not in ("pending", "failed"):
                raise ValueError("request has already been handled")
            if (
                self.backend == "napcat"
                and record.get("source") == "doubt_backfill"
                and not approve
            ):
                raise ValueError("NapCat 4.18.2 cannot reject doubtful friend requests")
            processing = self.request_store.update(
                request_id, status="processing", decision="approve" if approve else "reject",
                error="", auto=bool(auto),
            )
            await self._broadcast_contact_request(processing)
            params = {"flag": record["flag"], "approve": bool(approve)}
            if record["request_type"] == "friend":
                if record.get("source") == "doubt_backfill":
                    action = "set_doubt_friends_add_request"
                else:
                    action = "set_friend_add_request"
                if approve and remark and action == "set_friend_add_request":
                    params["remark"] = str(remark)
            else:
                if isinstance(self, SnowLumaConnection):
                    params["sub_type"] = str(record.get("sub_type") or "add")
                if not approve and reason:
                    params["reason"] = str(reason)
                action = "set_group_add_request"
            try:
                response = await self._request(action, params, timeout=30)
                if not response or response.get("status") != "ok":
                    error = response.get("wording") or response.get("message") if isinstance(response, dict) else "not connected"
                    updated = self.request_store.update(request_id, status="failed", error=str(error or "request action failed"))
                else:
                    updated = self.request_store.update(
                        request_id, status="approved" if approve else "rejected", error="",
                    )
            except Exception as error:
                response = None
                updated = self.request_store.update(request_id, status="failed", error=str(error))
            await self._broadcast_contact_request(updated)
            return updated, response

    async def _resolve_forward_segments(self, msg):
        segments = msg.get("message", [])
        if not isinstance(segments, list):
            return
        for seg in segments:
            if not isinstance(seg, dict) or seg.get("type") != "forward":
                continue
            data = seg.setdefault("data", {})
            if not isinstance(data, dict):
                continue
            if data.get("content") or data.get("nodes") or data.get("messages"):
                continue
            forward_id = data.get("id") or data.get("message_id") or data.get("resid")
            if not forward_id:
                data["error"] = "missing forward id"
                continue
            resp = await self.fetch_forward(forward_id)
            if not resp or resp.get("status") != "ok":
                data["error"] = (resp or {}).get("wording") or (resp or {}).get("message") or "forward unavailable"
                continue
            content = resp.get("data")
            if content:
                data["content"] = content
            else:
                data["error"] = "empty forward content"

    async def fetch_forward(self, forward_id):
        last_response = None
        for params in ({"id": str(forward_id)}, {"message_id": str(forward_id)}):
            response = await self._request("get_forward_msg", params, timeout=10)
            last_response = response
            if not response or response.get("status") != "ok":
                continue
            content = self._extract_forward_response_payload(response.get("data"))
            if content:
                return {"status": "ok", "data": content}
        return last_response

    @staticmethod
    def _extract_forward_response_payload(payload):
        if isinstance(payload, list):
            return payload
        if isinstance(payload, dict):
            has_container = False
            for key in ("messages", "message", "content", "nodes"):
                if key in payload:
                    has_container = True
                value = payload.get(key)
                if value:
                    return value
            if has_container:
                return None
            return payload
        return payload

    async def send_message(self, chat_id, text, reply_to=None):
        if not self.ws:
            raise RuntimeError("not connected to NapCat")
        parsed = parse_chat_id(chat_id)
        if not parsed:
            raise ValueError(f"unknown chat_id: {chat_id}")
        message = self._parse_message(
            text,
            reply_to=reply_to,
            allow_mentions=parsed["type"] == "group",
        )
        if parsed["type"] == "group":
            return await self._request("send_group_msg", {"group_id": parsed["group_id"], "message": message})
        if parsed["type"] == "private":
            params = {"user_id": parsed["private_id"], "message": message}
            context = self.store.private_send_context(parsed["private_id"])
            if context.get("group_id"):
                params["group_id"] = context["group_id"]
            return await self._request("send_private_msg", params)
        return await self._request("send_private_msg", {
            "user_id": parsed["user_id"],
            "group_id": parsed["group_id"],
            "message": message,
        })

    async def send_image(self, chat_id, file_path):
        return await self.send_segments(chat_id, [
            {"type": "image", "data": {"file": Path(file_path).resolve().as_uri()}},
        ])

    async def send_video(self, chat_id, file_path):
        return await self.send_segments(chat_id, [
            {"type": "video", "data": {"file": Path(file_path).resolve().as_uri()}},
        ], timeout=60)

    async def send_voice(self, chat_id, file_path):
        return await self.send_segments(chat_id, [
            {"type": "record", "data": {"file": Path(file_path).resolve().as_uri()}},
        ], timeout=60)

    async def send_contact(self, chat_id, contact_type, contact_id):
        return await self.send_segments(chat_id, [{
            "type": "contact",
            "data": {"type": str(contact_type), "id": str(contact_id)},
        }])

    async def send_game(self, chat_id, game, result=None):
        game = str(game).lower()
        if game not in ("dice", "rps"):
            raise ValueError("game must be dice or rps")
        if result is not None:
            raise ValueError("NapCat and QQ do not support forced dice or RPS results")
        return await self.send_segments(chat_id, [{"type": game, "data": {"result": "0"}}])

    async def send_music(self, chat_id, music):
        return await self.send_segments(chat_id, [{"type": "music", "data": dict(music)}], timeout=30)

    @staticmethod
    def _custom_face_id(url):
        return hashlib.sha256(str(url).encode("utf-8")).hexdigest()[:24]

    async def fetch_custom_faces(self, count=48):
        response = await self._request("fetch_custom_face", {"count": int(count)}, timeout=30)
        if response and response.get("status") == "ok" and isinstance(response.get("data"), list):
            faces = []
            for value in response["data"]:
                url = str(value or "").strip()
                if not url.startswith(("http://", "https://")):
                    continue
                face_id = self._custom_face_id(url)
                self._custom_faces[face_id] = url
                faces.append({"id": face_id, "url": url})
            return {"status": "ok", "data": faces}
        return response

    async def send_custom_face(self, chat_id, face_id):
        face_id = str(face_id)
        url = self._custom_faces.get(face_id)
        if not url:
            response = await self.fetch_custom_faces(200)
            if not response or response.get("status") != "ok":
                return response
            url = self._custom_faces.get(face_id)
        if not url:
            raise ValueError("custom face is unavailable")
        return await self.send_segments(chat_id, [{"type": "image", "data": {"file": url}}], timeout=30)

    async def get_collections(self, category=0, count=50):
        return await self._request("get_collection_list", {
            "category": str(int(category)), "count": str(int(count)),
        }, timeout=30)

    async def create_collection(self, brief, raw_data):
        return await self._request("create_collection", {
            "brief": str(brief), "rawData": str(raw_data),
        }, timeout=30)

    async def media_capabilities(self):
        packet = await self._request("nc_get_packet_status", {}, timeout=10)
        return {"mini_app": bool(packet and packet.get("status") == "ok")}

    async def send_mini_app(self, chat_id, payload):
        generated = await self._request("get_mini_app_ark", dict(payload), timeout=60)
        if not generated or generated.get("status") != "ok":
            return generated, None
        outer = generated.get("data")
        ark = outer.get("data") if isinstance(outer, dict) else None
        if ark is None:
            return {"status": "failed", "message": "mini-app generator returned no Ark data"}, None
        encoded = ark if isinstance(ark, str) else json.dumps(ark, ensure_ascii=False, separators=(",", ":"))
        sent = await self.send_segments(chat_id, [{"type": "json", "data": {"data": encoded}}], timeout=30)
        return generated, sent

    async def fetch_ptt_text(self, message_id):
        if not self.ws:
            raise RuntimeError("not connected to NapCat")
        return await self._request("fetch_ptt_text", {"message_id": str(message_id)}, timeout=30)

    async def group_files(self, group_id, folder_id="", file_count=200):
        params = {"group_id": str(group_id), "file_count": int(file_count)}
        action = "get_group_root_files"
        if folder_id:
            action = "get_group_files_by_folder"
            params["folder_id"] = str(folder_id)
        listing, info, packet = await asyncio.gather(
            self._request(action, params, timeout=30),
            self._request("get_group_file_system_info", {"group_id": str(group_id)}, timeout=15),
            self._request("nc_get_packet_status", {}, timeout=10),
        )
        return listing, info, bool(packet and packet.get("status") == "ok")

    async def group_dashboard(self, group_id):
        """Fetch the inexpensive group-management summary in parallel."""
        group_id = str(group_id)
        info, detail, at_all, shut, packet = await asyncio.gather(
            self._request("get_group_info", {"group_id": group_id}, timeout=15),
            self._request("get_group_detail_info", {"group_id": group_id}, timeout=15),
            self._request("get_group_at_all_remain", {"group_id": group_id}, timeout=15),
            self._request("get_group_shut_list", {"group_id": group_id}, timeout=15),
            self._request("nc_get_packet_status", {}, timeout=10),
        )
        return {
            "info": info,
            "detail": detail,
            "at_all": at_all,
            "muted": shut,
            "packet_available": bool(packet and packet.get("status") == "ok"),
        }

    async def group_content(self, group_id, kind, **params):
        actions = {
            "notices": "_get_group_notice",
            "essence": "get_essence_msg_list",
            "honors": "get_group_honor_info",
            "muted": "get_group_shut_list",
            "albums": "get_qun_album_list",
            "album_media": "get_group_album_media_list",
            "ignored": "get_group_ignored_notifies",
            "detail": "get_group_info_ex",
        }
        action = actions.get(str(kind))
        if not action:
            raise ValueError("unsupported group content kind")
        payload = {} if kind == "ignored" else {"group_id": str(group_id)}
        payload.update(params)
        return await self._request(action, payload, timeout=30)

    async def group_action(self, group_id, action, **params):
        """Run a validated group action using the NapCat 4.18.2 schemas."""
        actions = {
            "kick": "set_group_kick",
            "kick_many": "set_group_kick_members",
            "mute": "set_group_ban",
            "whole_mute": "set_group_whole_ban",
            "admin": "set_group_admin",
            "card": "set_group_card",
            "title": "set_group_special_title",
            "group_name": "set_group_name",
            "leave": "set_group_leave",
            "add_option": "set_group_add_option",
            "search": "set_group_search",
            "robot": "set_group_robot_add_option",
            "notice_create": "_send_group_notice",
            "notice_delete": "_del_group_notice",
            "essence_set": "set_essence_msg",
            "essence_delete": "delete_essence_msg",
            "todo_set": "set_group_todo",
            "todo_complete": "complete_group_todo",
            "todo_cancel": "cancel_group_todo",
            "sign": "set_group_sign",
            "album_like": "set_group_album_media_like",
            "album_comment": "do_group_album_comment",
            "album_delete": "del_group_album_media",
        }
        request_action = actions.get(str(action))
        if not request_action:
            raise ValueError("unsupported group action")
        payload = {"group_id": str(group_id)}
        payload.update(params)
        timeout = 60 if action in ("notice_create", "album_comment", "album_delete") else 30
        return await self._request(request_action, payload, timeout=timeout)

    async def upload_group_album_image(self, group_id, album_id, album_name, path):
        return await self._request("upload_image_to_qun_album", {
            "group_id": str(group_id),
            "album_id": str(album_id),
            "album_name": str(album_name),
            "file": Path(path).resolve().as_uri(),
        }, timeout=120)

    async def set_friend_remark(self, user_id, remark):
        if not self.ws:
            raise RuntimeError("not connected to NapCat")
        return await self._request("set_friend_remark", {
            "user_id": str(user_id), "remark": str(remark),
        }, timeout=30)

    async def get_friend(self, user_id):
        response = await self._request("get_friend_list", {}, timeout=30)
        if not response or response.get("status") != "ok":
            return None
        key = str(user_id)
        for friend in response.get("data") or []:
            if isinstance(friend, dict) and str(friend.get("user_id") or friend.get("uin") or "") == key:
                return friend
        return None

    async def get_friends_with_categories(self):
        response = await self._request("get_friends_with_category", {}, timeout=30)
        if response and response.get("status") == "ok" and isinstance(response.get("data"), list):
            categories = []
            for category in response["data"]:
                if not isinstance(category, dict):
                    continue
                categories.append({
                    "id": str(category.get("categoryId", "")),
                    "name": str(category.get("categoryName") or "Friends"),
                    "friends": [friend for friend in category.get("buddyList", []) if isinstance(friend, dict)],
                })
            return {"categories": categories, "categorized": True, "category_editable": False}
        response = await self._request("get_friend_list", {}, timeout=30)
        if not response or response.get("status") != "ok":
            return None
        return {
            "categories": [{"id": "", "name": "Friends", "friends": response.get("data") or []}],
            "categorized": False,
            "category_editable": False,
        }

    async def delete_friend(self, user_id):
        return await self._request("delete_friend", {"user_id": str(user_id)}, timeout=30)

    async def get_self_profile(self):
        login = await self._request("get_login_info", {}, timeout=30)
        if not login or login.get("status") != "ok":
            return None
        profile = dict(login.get("data") or {})
        user_id = profile.get("user_id")
        if user_id:
            detail = await self._request(
                "get_stranger_info", {"user_id": str(user_id), "no_cache": True}, timeout=30,
            )
            if detail and detail.get("status") == "ok" and isinstance(detail.get("data"), dict):
                profile.update(detail["data"])
        return profile

    async def update_self_profile(self, nickname, personal_note):
        return await self._request("set_qq_profile", {
            "nickname": str(nickname), "personal_note": str(personal_note),
        }, timeout=30)

    async def set_self_avatar(self, path):
        return await self._request("set_qq_avatar", {
            "file": Path(path).resolve().as_uri(),
        }, timeout=120)

    async def upload_group_file(self, group_id, path, name, folder_id=""):
        params = {"group_id": str(group_id), "file": str(path), "name": str(name)}
        if folder_id:
            params["folder_id"] = str(folder_id)
        return await self._request("upload_group_file", params, timeout=120)

    async def create_group_file_folder(self, group_id, name):
        return await self._request("create_group_file_folder", {
            "group_id": str(group_id), "folder_name": str(name),
        }, timeout=30)

    async def delete_group_file(self, group_id, file_id):
        return await self._request("delete_group_file", {
            "group_id": str(group_id), "file_id": str(file_id),
        }, timeout=30)

    async def delete_group_file_folder(self, group_id, folder_id):
        return await self._request("delete_group_folder", {
            "group_id": str(group_id), "folder_id": str(folder_id),
        }, timeout=30)

    async def rename_group_file(self, group_id, file_id, parent_id, new_name):
        return await self._request("rename_group_file", {
            "group_id": str(group_id), "file_id": str(file_id),
            "current_parent_directory": str(parent_id or "/"), "new_name": str(new_name),
        }, timeout=30)

    async def move_group_file(self, group_id, file_id, parent_id, target_id):
        return await self._request("move_group_file", {
            "group_id": str(group_id), "file_id": str(file_id),
            "current_parent_directory": str(parent_id or "/"),
            "target_parent_directory": str(target_id or "/"),
        }, timeout=30)

    async def send_segments(self, chat_id, message, timeout=10):
        if not self.ws:
            raise RuntimeError("not connected to NapCat")
        parsed = parse_chat_id(chat_id)
        if not parsed:
            raise ValueError(f"unknown chat_id: {chat_id}")
        if parsed["type"] == "group":
            return await self._request("send_group_msg", {
                "group_id": parsed["group_id"],
                "message": message,
            }, timeout=timeout)
        if parsed["type"] == "private":
            params = {"user_id": parsed["private_id"], "message": message}
            context = self.store.private_send_context(parsed["private_id"])
            if context.get("group_id"):
                params["group_id"] = context["group_id"]
            return await self._request("send_private_msg", params, timeout=timeout)
        return await self._request("send_private_msg", {
            "user_id": parsed["user_id"],
            "group_id": parsed["group_id"],
            "message": message,
        }, timeout=timeout)

    async def send_qzone_post(self, content, images=None, ugc_right=1, target_uins=None):
        """Publish a Qzone post using credentials from NapCat 4.18.2."""
        if not self.ws:
            raise RuntimeError("not connected to NapCat")
        data = await publish_qzone_post(
            self._request, content, list(images or []), int(ugc_right),
            [str(uid) for uid in (target_uins or [])],
        )
        return {"status": "ok", "data": data}

    async def delete_qzone_post(self, tid):
        """Delete a Qzone post using credentials from NapCat 4.18.2."""
        if not self.ws:
            raise RuntimeError("not connected to NapCat")
        await delete_qzone_post(self._request, str(tid))
        return {"status": "ok", "data": None}

    async def send_forward(self, chat_id, nodes):
        if not self.ws:
            raise RuntimeError("not connected to NapCat")
        parsed = parse_chat_id(chat_id)
        if not parsed:
            raise ValueError(f"unknown chat_id: {chat_id}")
        if any("message_id" not in node for node in nodes):
            packet_status = await self._request("nc_get_packet_status", {}, timeout=10)
            if not packet_status or packet_status.get("status") != "ok":
                detail = packet_status.get("wording", packet_status.get("message", "")) if packet_status else ""
                error = "custom forward sender identities require the NapCat packet backend"
                if detail:
                    error += ": " + str(detail)
                raise RuntimeError(error)
        messages = []
        for node in nodes:
            if "message_id" in node:
                data = {"id": str(node["message_id"])}
            else:
                data = {
                    "user_id": str(node["sender_id"]),
                    "nickname": str(node["sender_name"]),
                    "content": self._parse_message(node["content"]),
                }
            messages.append({"type": "node", "data": data})
        if parsed["type"] == "group":
            return await self._request("send_group_forward_msg", {
                "group_id": parsed["group_id"],
                "messages": messages,
            }, timeout=60)
        if parsed["type"] == "private":
            params = {"user_id": parsed["private_id"], "messages": messages}
            context = self.store.private_send_context(parsed["private_id"])
            if context.get("group_id"):
                params["group_id"] = context["group_id"]
        else:
            params = {
                "user_id": parsed["user_id"],
                "group_id": parsed["group_id"],
                "messages": messages,
            }
        return await self._request("send_private_forward_msg", params, timeout=60)

    async def upload_file(self, chat_id, path, name):
        if not self.ws:
            raise RuntimeError("not connected to NapCat")
        parsed = parse_chat_id(chat_id)
        if not parsed:
            raise ValueError(f"unknown chat_id: {chat_id}")
        if parsed["type"] == "group":
            return await self._request("upload_group_file", {
                "group_id": parsed["group_id"],
                "file": path,
                "name": name,
            }, timeout=60)
        if parsed["type"] == "private":
            params = {
                "user_id": parsed["private_id"],
                "file": path,
                "name": name,
            }
            context = self.store.private_send_context(parsed["private_id"])
            if context.get("group_id"):
                params["group_id"] = context["group_id"]
            return await self._request("upload_private_file", params, timeout=60)
        return await self._request("upload_private_file", {
            "user_id": parsed["user_id"],
            "group_id": parsed["group_id"],
            "file": path,
            "name": name,
        }, timeout=60)

    @staticmethod
    def _online_file_user_id(chat_id):
        parsed = parse_chat_id(chat_id)
        if not parsed or parsed.get("type") != "private":
            raise ValueError("online file transfers are only available in private chats")
        return str(parsed["private_id"])

    async def send_online_file(self, chat_id, path, name=""):
        user_id = self._online_file_user_id(chat_id)
        return await self._request("send_online_file", {
            "user_id": user_id,
            "file_path": str(Path(path).resolve()),
            "file_name": str(name or Path(path).name),
        }, timeout=30)

    async def send_online_folder(self, chat_id, path, name=""):
        user_id = self._online_file_user_id(chat_id)
        return await self._request("send_online_folder", {
            "user_id": user_id,
            "folder_path": str(Path(path).resolve()),
            "folder_name": str(name or Path(path).name),
        }, timeout=30)

    async def get_online_files(self, chat_id):
        user_id = self._online_file_user_id(chat_id)
        return await self._request("get_online_file_msg", {"user_id": user_id}, timeout=30)

    async def online_file_action(self, chat_id, action, message_id, element_id=""):
        user_id = self._online_file_user_id(chat_id)
        actions = {
            "receive": "receive_online_file",
            "refuse": "refuse_online_file",
            "cancel": "cancel_online_file",
        }
        request_action = actions.get(str(action))
        if not request_action:
            raise ValueError("unsupported online file action")
        params = {"user_id": user_id, "msg_id": str(message_id)}
        if action in ("receive", "refuse"):
            if not element_id:
                raise ValueError("element_id is required")
            params["element_id"] = str(element_id)
        return await self._request(request_action, params, timeout=60)

    async def resolve_file_locations(self, file_id="", file_path="", busid="", url="", chat_id="", filename=""):
        urls = []
        paths = []
        normalized_url = normalize_file_url(url, filename)
        if file_url_allowed(normalized_url):
            urls.append(normalized_url)
        candidates = []
        if file_id:
            candidates.append({"file_id": file_id})
            candidates.append({"file_hash": file_id})
            candidates.append({"file_uuid": file_id})
        if file_path:
            candidates.append({"file": file_path})
            candidates.append({"file_name": file_path})
        if file_id and busid:
            candidates.append({"file_id": file_id, "busid": busid})
            candidates.append({"file_hash": file_id, "busid": busid})
            candidates.append({"file_uuid": file_id, "busid": busid})
        parsed = parse_chat_id(chat_id)
        for params in candidates:
            if parsed and parsed["type"] == "group":
                params = {**params, "group_id": parsed["group_id"]}
            actions = ["get_file"]
            if parsed and parsed["type"] == "group":
                actions.append("get_group_file_url")
            for action in actions:
                resp = await self._request(action, params, timeout=10)
                if not resp or resp.get("status") != "ok":
                    continue
                data = resp.get("data") or {}
                for candidate in extract_file_urls(data):
                    candidate = normalize_file_url(candidate, filename)
                    if file_url_allowed(candidate):
                        urls.append(candidate)
                paths.extend(extract_file_paths(data))
        return {
            "urls": list(dict.fromkeys(urls)),
            "paths": list(dict.fromkeys(paths)),
        }

    async def set_msg_emoji_like(self, message_id, emoji_id, enabled=True):
        return await self._request("set_msg_emoji_like", {
            "message_id": int(message_id),
            "emoji_id": str(emoji_id),
            "set": bool(enabled),
        })

    async def send_poke(self, user_id, group_id=None):
        params = {"user_id": int(user_id)}
        if group_id is not None:
            params["group_id"] = int(group_id)
        return await self._request("send_poke", params)

    async def send_window_vibration(self, chat_id):
        parsed = parse_chat_id(chat_id)
        if not parsed or parsed["type"] not in ("private", "temp"):
            raise ValueError("window vibration is only available in private chats")
        # NapCat 4.18.2 declares ``shake`` in a few compatibility schemas, but
        # its message converter has no shake element and raises before sending.
        # Do not submit a request which can only produce the misleading
        # "未知的消息类型:shake" error.  A future NapCat plugin can opt in by
        # providing a dedicated action name and parameter builder here.
        action = str(self.config.get("window_vibration_action") or "").strip()
        if not action:
            raise RuntimeError(
                "This NapCat version does not support window vibration; upgrade NapCat or install a plugin that provides a window-vibration action"
            )
        if parsed["type"] == "private":
            params = {"user_id": parsed["private_id"]}
            context = self.store.private_send_context(parsed["private_id"])
            if context.get("group_id"):
                params["group_id"] = context["group_id"]
        else:
            params = {
                "user_id": parsed["user_id"],
                "group_id": parsed["group_id"],
            }
        return await self._request(action, params)

    async def delete_msg(self, message_id):
        return await self._request("delete_msg", {"message_id": int(message_id)}, timeout=10)

    async def fetch_emoji_likes(self, message_id, chat_id="", emoji_ids=None):
        reactions = []
        fetch_ids = tuple(dict.fromkeys(str(eid) for eid in (emoji_ids or REACTION_FETCH_EMOJI_IDS) if str(eid).isdigit()))
        for emoji_id in fetch_ids:
            params = {
                "message_id": int(message_id),
                "emojiId": str(emoji_id),
                "emojiType": 1,
                "count": 20,
            }
            if chat_id.startswith("group_"):
                params["group_id"] = int(chat_id.split("_", 1)[1])
            resp = await self._request("fetch_emoji_like", params, timeout=5)
            if not resp or resp.get("status") != "ok":
                continue
            reaction = normalize_emoji_like_response(emoji_id, resp.get("data"))
            if reaction and reaction.get("count", 0) > 0:
                reactions.append(reaction)
        return reactions

    async def fetch_history(self, chat_id, before_message_id=None, count=50):
        parsed = parse_chat_id(chat_id)
        if not parsed:
            return []
        if parsed["type"] == "temp":
            parsed = {"type": "private", "private_id": parsed["user_id"]}
        params = {
            "count": max(1, min(int(count or 50), 50)),
            "parse_mult_msg": True,
            "disable_get_url": False,
        }
        if before_message_id is not None:
            params[self.history_cursor_parameter] = normalize_message_id(before_message_id)
        if parsed["type"] == "group":
            action = "get_group_msg_history"
            params["group_id"] = str(parsed["group_id"])
        else:
            action = "get_friend_msg_history"
            params["user_id"] = str(parsed["private_id"])
        resp = await self._request(action, params, timeout=15)
        if not resp or resp.get("status") != "ok":
            return []
        data = resp.get("data") or {}
        messages = data.get("messages") if isinstance(data, dict) else []
        return messages if isinstance(messages, list) else []

    history_cursor_parameter = "message_seq"

    async def mark_chat_read(self, chat_id):
        parsed = parse_chat_id(chat_id)
        if not parsed:
            return None
        if parsed["type"] == "temp":
            parsed = {"type": "private", "private_id": parsed["user_id"]}
        if parsed["type"] == "group":
            return await self._request("mark_group_msg_as_read", {"group_id": str(parsed["group_id"])}, timeout=5)
        return await self._request("mark_private_msg_as_read", {"user_id": str(parsed["private_id"])}, timeout=5)

    @staticmethod
    def _parse_message(text, reply_to=None, allow_mentions=True):
        import re
        prefix = []
        if reply_to:
            prefix.append({"type": "reply", "data": {"id": str(reply_to)}})

        token_re = re.compile(rf"{MENTION_PATTERN}|\[face:(\d+)\]")
        if not token_re.search(text):
            return prefix + [{"type": "text", "data": {"text": text}}] if prefix else text

        result = list(prefix)
        pos = 0
        for match in token_re.finditer(text):
            if match.start() > pos:
                result.append({"type": "text", "data": {"text": text[pos:match.start()]}})
            if match.group(1) is not None:
                if allow_mentions:
                    result.append({"type": "at", "data": {"qq": match.group(1)}})
                else:
                    result.append({"type": "text", "data": {"text": match.group(0)}})
            else:
                result.append({"type": "face", "data": {"id": match.group(3)}})
            pos = match.end()
        if pos < len(text):
            result.append({"type": "text", "data": {"text": text[pos:]}})
        return result

    async def _broadcast(self, obj):
        dead = []
        for ws in self._subscribers:
            try:
                await ws.send_json(obj)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._subscribers.remove(ws)

    def subscribe(self, ws):
        self._subscribers.append(ws)

    def unsubscribe(self, ws):
        if ws in self._subscribers:
            self._subscribers.remove(ws)


class NapCatConnection(OneBotConnection):
    backend = "napcat"


class SnowLumaConnection(OneBotConnection):
    backend = "snowluma"
    history_cursor_parameter = "message_id"

    async def fetch_history(self, chat_id, before_message_id=None, count=50):
        # History responses omit post_type/self_id. Establish identity before
        # normalizing them, even if the initial contact refresh is still running.
        self_id = self.store._self_user.get("user_id")
        if not self_id or str(self_id) == "self":
            login = await self._request("get_login_info", {})
            info = login.get("data") if login and login.get("status") == "ok" else None
            if not isinstance(info, dict) or not info.get("user_id"):
                return []
            self.store.set_self_user(info["user_id"], info.get("nickname") or "")
            self_id = info["user_id"]
        messages = await super().fetch_history(chat_id, before_message_id, count)
        parsed = parse_chat_id(canonical_chat_id(chat_id))
        if not parsed:
            return []
        result = []
        for original in messages:
            if not isinstance(original, dict):
                continue
            message = {**original, "self_id": self_id}
            outgoing = self.store._message_is_self(message)
            message["post_type"] = "message_sent" if outgoing else "message"
            if parsed["type"] == "private":
                peer = parsed["private_id"]
                if message.get("message_type") != "private":
                    continue
                if outgoing:
                    if message.get("target_id") and str(message["target_id"]) != str(peer):
                        continue
                    message["target_id"] = peer
                elif str(message.get("user_id")) != str(peer):
                    continue
            elif str(message.get("group_id")) != str(parsed["group_id"]):
                continue
            result.append(message)
        return result

    async def _fetch_contact_requests(self):
        try:
            response = await self._request("get_group_system_msg", {"count": 100}, timeout=30)
            data = response.get("data") if response and response.get("status") == "ok" else []
            items = data if isinstance(data, list) else []
            for item in items:
                if not isinstance(item, dict) or item.get("checked"):
                    continue
                flag = str(item.get("flag") or item.get("request_id") or "")
                if not flag:
                    continue
                sub_type = "invite" if item.get("invitor_uin") else "add"
                event = dict(item)
                event.update({
                    "request_type": "group",
                    "sub_type": sub_type,
                    "flag": flag,
                    "user_id": item.get("requester_uin") or item.get("user_id"),
                    "user_name": item.get("requester_nick") or item.get("user_name"),
                    "comment": item.get("message") or item.get("comment"),
                })
                record, created = self.request_store.upsert(event, source="backfill")
                if created:
                    await self._broadcast_contact_request(record)
        except Exception as error:
            print(f"[{self.backend}] group request backfill failed: {error}")

        try:
            response = await self._request("get_doubt_friends_add_request", {"count": 50}, timeout=30)
            data = response.get("data") if response and response.get("status") == "ok" else []
            for item in data if isinstance(data, list) else []:
                if not isinstance(item, dict) or item.get("checked"):
                    continue
                flag = str(item.get("uid") or "")
                if not flag:
                    continue
                event = dict(item)
                event.update({
                    "request_type": "friend",
                    "sub_type": "add",
                    "flag": flag,
                    "user_id": item.get("user_id") or item.get("uin"),
                    "user_name": item.get("nick") or item.get("nickname"),
                    "comment": item.get("msg") or item.get("message") or item.get("reason"),
                })
                record, created = self.request_store.upsert(event, source="doubt_backfill")
                if created:
                    await self._broadcast_contact_request(record)
        except Exception as error:
            print(f"[{self.backend}] friend request backfill unavailable: {error}")

    async def mark_chat_read(self, chat_id):
        parsed = parse_chat_id(chat_id)
        if not parsed:
            return None
        if parsed["type"] == "temp":
            parsed = {"type": "private", "private_id": parsed["user_id"]}
        canonical = f"group_{parsed['group_id']}" if parsed["type"] == "group" else f"private_{parsed['private_id']}"
        messages = self.store.get_messages(canonical, limit=1)
        message_id = next(
            (
                item.get("message_id")
                for item in reversed(messages)
                if item.get("message_id") is not None
                and is_int_string(str(item.get("message_id")))
            ),
            None,
        )
        if message_id is None:
            return {"status": "ok", "data": None}
        if parsed["type"] == "group":
            return await self._request(
                "mark_group_msg_as_read",
                {"group_id": str(parsed["group_id"]), "message_id": int(message_id)},
                timeout=5,
            )
        return await self._request(
            "mark_private_msg_as_read",
            {"user_id": str(parsed["private_id"]), "message_id": int(message_id)},
            timeout=5,
        )

    async def move_group_file(self, group_id, file_id, parent_id, target_id):
        return await self._request("move_group_file", {
            "group_id": str(group_id),
            "file_id": str(file_id),
            "parent_directory": str(parent_id or "/"),
            "target_directory": str(target_id or "/"),
        }, timeout=30)

    async def group_content(self, group_id, kind, **params):
        if kind == "ignored":
            response = await self._request("get_group_ignored_notifies", {}, timeout=30)
            if response and response.get("status") == "ok":
                data = response.get("data")
                if isinstance(data, list):
                    response = dict(response)
                    response["data"] = {
                        "notifies": [
                            item for item in data
                            if isinstance(item, dict)
                            and str(item.get("group_id", "")) == str(group_id)
                        ],
                    }
            return response
        return await super().group_content(group_id, kind, **params)

    async def send_window_vibration(self, chat_id):
        parsed = parse_chat_id(chat_id)
        if not parsed or parsed["type"] != "private":
            raise ValueError("window vibration is only available in private chats")
        return await self.send_segments(chat_id, [{"type": "shake", "data": {}}])

    async def fetch_ptt_text(self, message_id):
        return await self._request(
            "fetch_ptt_text", {"message_id": str(message_id)}, timeout=30,
        )

    async def send_online_file(self, chat_id, path, name=""):
        raise RuntimeError(self.capability_error("online_file_transfer"))

    async def send_online_folder(self, chat_id, path, name=""):
        raise RuntimeError(self.capability_error("online_file_transfer"))

    async def get_online_files(self, chat_id):
        raise RuntimeError(self.capability_error("online_file_transfer"))

    async def online_file_action(self, chat_id, action, message_id, element_id=""):
        raise RuntimeError(self.capability_error("online_file_transfer"))

    async def create_collection(self, brief, raw_data):
        raise RuntimeError(self.capability_error("collection_create"))


class NotRainMeowConnection(SnowLumaConnection):
    backend = "nrm"


def create_backend(config, store, plugins=None, request_store=None):
    normalized = normalize_config(config)
    connection_type = {
        "napcat": NapCatConnection,
        "snowluma": SnowLumaConnection,
        "nrm": NotRainMeowConnection,
    }[normalized["backend"]]
    return connection_type(
        normalized["ws_url"],
        normalized["ws_token"],
        store,
        plugins=plugins,
        config=normalized,
        request_store=request_store,
    )

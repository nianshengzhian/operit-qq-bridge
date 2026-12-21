"use strict";
// QQ 桥 Operit 插件 — plugin polls the server outbound; no Termux tunnel.
// 配置在下面 CONFIG 里填，填好后再打包导入。不要把填了真实口令的包公开分享。
const CONFIG = {
  // 你的服务器桥接服务地址（HTTPS），例如 "https://your-domain.example.com:8082"
  // 注意：插件轮询的是服务器半边的 plugin API，需要自己部署 server/ 里的桥接服务并配好反向代理/TLS。
  serverUrl: "",
  // 与服务器 .env 里 PLUGIN_TOKEN 一致的口令，自己生成一串随机字符，两边填一样
  token: "",
  // Operit 里要接 QQ 的那个对话窗口 ID（conversation/chat id）
  chatId: "",
  pollMs: 3000,
  // Operit 本地接口 token（在 Operit 设置里开启外部 HTTP / 本地 API 后获取），图片消息走本地接口时需要
  operitToken: "",
  // Operit 本地接口地址，一般是 "http://127.0.0.1:8090" 这类本机地址，按你的 Operit 实际端口填
  operitLocal: "",
};

let timer = null;
let busy = false;
const doneIds = {};

function log(msg) {
  try { console.log("[qq-bridge-plugin] " + msg); } catch (e) {}
}

async function api(path, method, body) {
  const res = await Tools.Net.http({
    url: CONFIG.serverUrl + path,
    method: method || "GET",
    headers: { "X-Token": CONFIG.token, "Content-Type": "application/json" },
    body: body ? JSON.stringify(body) : undefined,
    connect_timeout: 8000,
    read_timeout: 15000,
  });
  const code = Number(res && res.statusCode ? res.statusCode : 0);
  let json = {};
  try { json = JSON.parse(String((res && res.content) || "{}")); } catch (e) {}
  if (code < 200 || code >= 300) throw new Error("HTTP " + code + " " + path);
  return json;
}


async function sendWithImages(item) {
  const ids = [];
  const images = Array.isArray(item.images) ? item.images : [];
  for (let i = 0; i < images.length; i++) {
    const img = images[i];
    const path = "/sdcard/Download/qq-bridge-" + item.id + "-" + (img.filename || ("img" + i + ".jpg"));
    await Tools.Files.writeBinary(path, String(img.base64 || ""), "android");
    const up = await Tools.Net.uploadFile({
      url: CONFIG.operitLocal + "/api/web/uploads",
      method: "POST",
      headers: { "Authorization": "Bearer " + CONFIG.operitToken },
      files: [{ field_name: "file", file_path: path, content_type: img.mime || "image/jpeg", file_name: img.filename || "image.jpg" }]
    });
    try { await Tools.Files.deleteFile(path, false, "android"); } catch (e) {}
    const uj = JSON.parse(String((up && up.content) || "{}"));
    if (uj.attachment_id) ids.push(String(uj.attachment_id));
  }
  if (!ids.length) throw new Error("image upload failed");
  const res = await Tools.Net.http({
    url: CONFIG.operitLocal + "/api/web/chats/" + encodeURIComponent(CONFIG.chatId) + "/messages/stream",
    method: "POST",
    headers: { "Authorization": "Bearer " + CONFIG.operitToken, "Content-Type": "application/json", "Accept": "text/event-stream" },
    body: JSON.stringify({ message: String(item.text || ""), attachment_ids: ids, return_tool_status: false }),
    connect_timeout: 10000,
    read_timeout: 180000
  });
  const text = String((res && res.content) || "");
  let deltas = "";
  for (const line of text.split("\n")) {
    const t = line.trim();
    if (!t.startsWith("data:")) continue;
    try {
      const ev = JSON.parse(t.slice(5).trim());
      if (ev.event === "assistant_delta") deltas += String(ev.delta || "");
      if (ev.event === "assistant_done") {
        const msg = ev.message || {};
        const blocks = Array.isArray(msg.content_blocks) ? msg.content_blocks : [];
        const parts = blocks.filter(b => b && b.kind === "text").map(b => String(b.content || ""));
        const full = parts.join("\n").trim() || String(msg.display_content || "").trim();
        if (full) return full;
      }
      if (ev.event === "error") throw new Error(String(ev.error || "operit stream error"));
    } catch (e) { if (String(e.message || e).indexOf("operit") >= 0) throw e; }
  }
  if (deltas.trim()) return deltas.trim();
  throw new Error("empty AI reply (image)");
}


async function extractLocalImages(reply) {
  const images = [];
  let text = String(reply || "");
  const re = /(?:file:\/\/)?(\/[\w\-\.\u4e00-\u9fff]+(?:\/[\w\-\.\u4e00-\u9fff]+)+\.(?:jpg|jpeg|png|gif|webp))/gi;
  let m;
  const paths = [];
  while ((m = re.exec(text)) !== null) paths.push(m[1]);
  for (const p of paths.slice(0, 4)) {
    try {
      const r = await Tools.Files.readBinary(p, "android");
      const b64 = String((r && (r.contentBase64 || (r.data && r.data.contentBase64))) || "");
      if (b64) {
        images.push({ base64: b64 });
        text = text.split(p).join("").split("file://" + p).join("");
      }
    } catch (e) { log("sticker read failed " + p + ": " + String(e && e.message || e)); }
  }
  text = text.replace(/!\[[^\]]*\]\(\s*\)/g, "").replace(/\n{3,}/g, "\n\n").trim();
  return { text: text, images: images };
}

async function handleItem(item) {
  if (!item || !item.id || doneIds[item.id]) return;
  doneIds[item.id] = true;
  log("QQ message in: " + item.id);
  await Tools.Chat.startService({ initial_mode: "BALL", keep_if_exists: true, timeout_ms: 20000 });
  if (Array.isArray(item.images) && item.images.length) {
    const replyImg = await sendWithImages(item);
    const exImg = await extractLocalImages(replyImg); await api("/reply", "POST", { id: item.id, text: exImg.text, images: exImg.images });
    log("image reply sent to QQ: " + item.id);
    return;
  }
  const result = await Tools.Chat.sendMessageStreaming(
    String(item.text || ""),
    CONFIG.chatId,
    undefined,
    undefined,
    {
      persist_turn: true,
      notify_reply: false,
      hide_user_message: false,
      disable_warning: true,
      timeout_ms: 180000,
    }
  );
  const reply = String((result && result.aiResponse) || "").trim();
  if (!reply) throw new Error("empty AI reply for " + item.id);
  const ex = await extractLocalImages(reply); await api("/reply", "POST", { id: item.id, text: ex.text, images: ex.images });
  log("reply sent to QQ: " + item.id);
}

async function pollOnce() {
  if (busy) return;
  busy = true;
  try {
    const data = await api("/poll", "GET");
    const items = Array.isArray(data.items) ? data.items : [];
    for (const item of items) {
      try { await handleItem(item); }
      catch (e) { log("handle failed: " + String(e && e.message || e)); }
    }
  } catch (e) {
    log("poll failed (will retry): " + String(e && e.message || e));
  } finally {
    busy = false;
  }
}

function start() {
  if (timer != null) return;
  log("starting poll loop -> " + CONFIG.serverUrl);
  pollOnce();
  timer = setInterval(pollOnce, CONFIG.pollMs || 3000);
}

function onCreate() { start(); return { ok: true }; }
function onForeground() { start(); return { ok: true }; }
function onTerminate() {
  if (timer != null) { clearInterval(timer); timer = null; }
  return { ok: true };
}

function registerToolPkg() {
  ToolPkg.registerAppLifecycleHook({
    id: "qq_bridge_plugin_create",
    event: "application_on_create",
    function: onCreate,
  });
  ToolPkg.registerAppLifecycleHook({
    id: "qq_bridge_plugin_foreground",
    event: "application_on_foreground",
    function: onForeground,
  });
  ToolPkg.registerAppLifecycleHook({
    id: "qq_bridge_plugin_terminate",
    event: "application_on_terminate",
    function: onTerminate,
  });
  log("registered");
  return true;
}

exports.registerToolPkg = registerToolPkg;
exports.onCreate = onCreate;
exports.onForeground = onForeground;
exports.onTerminate = onTerminate;

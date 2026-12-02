"use strict";

const $ = (selector) => document.querySelector(selector);
const tokenStorageKey = "factorypool.adminToken";
const pageSize = 50;
const usageRowLimit = 200;
let token = "";
let session = new AbortController();
let activeTab = "overview";
let accountOffset = 0;
let accountTotal = 0;
let accountState = "";
let accountQuery = "";
const revisions = {};
const loading = {};
const loaded = {};

function node(tag, text, className) {
  const result = document.createElement(tag);
  if (text !== undefined) result.textContent = text;
  if (className) result.className = className;
  return result;
}

function notice(message, error = false) {
  const target = $("#notice");
  target.textContent = message;
  target.className = error ? "error" : "";
  target.hidden = !message;
}

function clearSecret() {
  $("#member-secret").value = "";
  $("#secret-status").textContent = "";
}

function endSession(message) {
  session.abort();
  session = new AbortController();
  token = "";
  try {
    sessionStorage.removeItem(tokenStorageKey);
  } catch {
    message = "浏览器无法清除已保存的令牌，请关闭当前标签页。";
  }
  clearSecret();
  if ($("#secret-dialog").open) $("#secret-dialog").close();
  document.querySelectorAll("#console form").forEach((form) => form.reset());
  document.querySelectorAll("tbody").forEach((body) => body.replaceChildren());
  document.querySelectorAll(".stats dd").forEach((value) => { value.textContent = "—"; });
  for (const name of Object.keys(panels)) {
    revisions[name] = (revisions[name] || 0) + 1;
    loaded[name] = false;
    loading[name] = false;
    $(`#${name}-status`).textContent = "";
  }
  accountOffset = 0;
  accountTotal = 0;
  accountState = "";
  accountQuery = "";
  $("#import-status").textContent = "";
  $("#import-results").hidden = true;
  $("#upstream-json").value = "";
  $("#version").textContent = "";
  $("#safe-banner").hidden = true;
  $("#console").hidden = true;
  $("#logout").hidden = true;
  $("#login").hidden = false;
  $("#admin-token").value = "";
  $("#admin-token").focus();
  notice(message);
}

async function api(path, method = "GET", body) {
  const currentSession = session;
  const headers = { Authorization: `Bearer ${token}` };
  const options = { method, headers, signal: currentSession.signal, cache: "no-store", credentials: "omit", redirect: "error" };
  if (body !== undefined) {
    headers["Content-Type"] = "application/json";
    options.body = JSON.stringify(body);
  }
  let response;
  try {
    response = await fetch(`/admin/api${path}`, options);
  } catch (error) {
    if (error.name === "AbortError") throw error;
    throw new Error("无法连接服务器，请检查网络后重试。");
  }
  if (currentSession !== session) throw new DOMException("", "AbortError");
  if (!response.ok) {
    if (response.status === 401) {
      endSession("管理员令牌无效或已失效，请重新输入。");
      throw new DOMException("", "AbortError");
    }
    const messages = {
      400: "请求参数无效，请检查填写内容。",
      403: "操作被拒绝，请检查管理员权限。",
      404: "目标记录不存在，请刷新列表。",
      405: "服务器不支持此操作，请检查服务版本。",
      413: "提交内容过大，请减少后重试。",
      429: "请求过于频繁，请稍后重试。",
      500: "服务器处理失败，请检查服务状态后重试。",
      502: "上游请求失败，请检查上游配置及账号状态。",
      503: "服务暂时不可用，请稍后重试。",
    };
    let message = messages[response.status] || `请求失败（HTTP ${response.status}），请稍后重试。`;
    if (response.status === 400 || response.status === 409) {
      let data;
      try {
        data = await response.json();
      } catch (error) {
        if (error.name === "AbortError") throw error;
      }
      if (currentSession !== session) throw new DOMException("", "AbortError");
      if (typeof data?.error === "string" && data.error) message = data.error;
    }
    throw new Error(message);
  }
  let data;
  try {
    data = await response.json();
  } catch (error) {
    if (error.name === "AbortError") throw error;
    throw new Error("服务器返回的数据无法解析，请刷新后重试。");
  }
  if (currentSession !== session) throw new DOMException("", "AbortError");
  return data;
}

async function run(control, operation) {
  control.disabled = true;
  control.setAttribute("aria-busy", "true");
  try {
    await operation();
  } catch (error) {
    if (error.name !== "AbortError") notice(error.message, true);
  } finally {
    control.disabled = false;
    control.removeAttribute("aria-busy");
  }
}

function emptyRow(body, columns, message) {
  const cell = node("td", message, "empty");
  cell.colSpan = columns;
  const row = node("tr");
  row.append(cell);
  body.replaceChildren(row);
}

function addCell(row, content) {
  const cell = node("td");
  cell.append(content);
  row.append(cell);
  return cell;
}

function action(label, operation, className = "secondary") {
  const button = node("button", label, className);
  button.type = "button";
  button.addEventListener("click", operation);
  return button;
}

function dateTime(unix) {
  if (!unix) return "—";
  return new Date(unix * 1000).toLocaleString("zh-CN", { hour12: false });
}

function integer(value, label) {
  if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value))) {
    throw new Error(`${label}必须是非负整数。`);
  }
  return Number(value);
}

function accountPath() {
  const query = new URLSearchParams({ limit: String(pageSize), offset: String(accountOffset), state: accountState, q: accountQuery });
  return `/accounts?${query}`;
}

function usagePath() {
  const query = new URLSearchParams({ group_by: $("#usage-group").value });
  const from = $("#usage-from");
  const to = $("#usage-to");
  if (from.value && to.value && from.value > to.value) {
    throw new Error("开始日期应早于或等于结束日期。");
  }
  if (from.value) query.set("from", String(from.valueAsNumber / 1000));
  // The API uses [from, to), while the date picker includes the end date.
  if (to.value) query.set("to", String(to.valueAsNumber / 1000 + 86400));
  return `/usage?${query}`;
}

function updatePager() {
  const unavailable = loading.accounts || !loaded.accounts;
  $("#previous").disabled = unavailable || accountOffset === 0;
  $("#next").disabled = unavailable || accountOffset + pageSize >= accountTotal;
}

const panels = {
  overview: { path: () => "/overview", render: renderOverview },
  accounts: { path: accountPath, render: renderAccounts, columns: 5 },
  members: { path: () => "/members", render: renderMembers, columns: 6 },
  usage: { path: usagePath, render: renderUsage, columns: 7 },
  models: { path: () => "/models", render: renderModels, columns: 4 },
  upstream: { path: () => "/upstream", render: renderUpstream },
};

async function loadTab(name) {
  const panel = panels[name];
  const revision = (revisions[name] || 0) + 1;
  revisions[name] = revision;
  loading[name] = true;
  loaded[name] = false;
  const status = $(`#${name}-status`);
  status.textContent = "加载中…";
  status.className = "muted";
  const body = $(`#${name}-body`);
  if (body) emptyRow(body, panel.columns, "加载中…");
  if (name === "usage") $("#usage-key").textContent = $("#usage-group").selectedOptions[0].textContent;
  const fields = $(`#${name}-fields`);
  if (fields) fields.disabled = true;
  if (name === "accounts") updatePager();
  try {
    const group = name === "usage" ? $("#usage-group").value : "";
    const [data, members] = await Promise.all([
      api(panel.path()),
      group === "member" ? api("/members").catch((error) => {
        if (error.name === "AbortError") throw error;
        return null;
      }) : [],
    ]);
    if (revisions[name] !== revision) return;
    // Deleting the final item on a page can move the last page backwards.
    if (name === "accounts" && accountOffset > 0 && accountOffset >= data.total) {
      accountOffset = Math.max(0, Math.ceil(data.total / pageSize) - 1) * pageSize;
      await loadTab(name);
      return;
    }
    status.textContent = members === null ? "成员名称加载失败，已显示 ID" : "";
    panel.render(data, members ?? [], group);
    loaded[name] = true;
    if (fields) fields.disabled = false;
  } catch (error) {
    if (error.name === "AbortError" || revisions[name] !== revision) return;
    status.textContent = error.message;
    status.className = "error";
    if (body) emptyRow(body, panel.columns, "加载失败，请重试。");
  } finally {
    if (revisions[name] === revision) {
      loading[name] = false;
      if (name === "accounts") updatePager();
    }
  }
}

function showTab(name) {
  activeTab = name;
  document.querySelectorAll("[data-tab]").forEach((button) => {
    const selected = button.dataset.tab === name;
    if (selected) button.setAttribute("aria-current", "page");
    else button.removeAttribute("aria-current");
    $(`#panel-${button.dataset.tab}`).hidden = !selected;
  });
  notice("");
  void loadTab(name);
  if (name !== "overview") void loadTab("overview");
}

function renderOverview(data) {
  for (const [state, count] of Object.entries(data.stats)) {
    const target = $(`#stat-${state}`);
    if (target) target.textContent = count;
  }
  $("#stat-unpersisted").textContent = data.unpersisted;
  $("#safe-banner").hidden = !data.safe_mode;
  $("#version").textContent = `版本 ${data.version}`;
}

function renderAccounts(data) {
  const body = $("#accounts-body");
  body.replaceChildren();
  accountTotal = data.total;
  const pages = Math.max(1, Math.ceil(accountTotal / pageSize));
  $("#account-page").textContent = `共 ${accountTotal} 条，第 ${accountOffset / pageSize + 1} / ${pages} 页，每页 50 条`;
  const states = { active: "可用", cooling: "冷却中", needs_login: "需重新登录", disabled: "已停用" };
  for (const account of data.items) {
    const row = node("tr");
    const identity = node("div", account.name || account.id);
    identity.append(node("div", account.identity, "detail"), node("div", account.id, "detail"));
    addCell(row, identity);
    const state = node("div");
    state.append(node("span", states[account.state] || account.state, `state ${account.state}`));
    // Rebuild from the latest response so an old error cannot survive a state change.
    if (account.last_error) state.append(node("div", account.last_error, "detail error-text"));
    if (account.cooldown_until) state.append(node("div", `冷却至 ${dateTime(account.cooldown_until)}`, "detail"));
    addCell(row, state);
    addCell(row, `${account.concurrency} / ${account.inflight}`);
    addCell(row, dateTime(account.access_exp));
    const controls = node("fieldset", undefined, "actions");
    const path = `/accounts/${encodeURIComponent(account.id)}`;
    const change = async (method, suffix, payload, message) => {
      try {
        await api(path + suffix, method, payload);
        notice(message);
      } catch (error) {
        if (error.name === "AbortError") throw error;
        notice(error.message, true);
      }
      await Promise.all([loadTab("accounts"), loadTab("overview")]);
    };
    const disabled = account.state === "disabled";
    controls.append(
      action(disabled ? "启用" : "停用", () => run(controls, () => change("POST", disabled ? "/enable" : "/disable", undefined, disabled ? "账号已启用。" : "账号已停用。"))),
      action("续期", () => run(controls, () => change("POST", "/refresh", undefined, "账号续期完成。"))),
      action("改并发", () => {
        const value = window.prompt("设置账号并发上限（非负整数，0 使用默认值）", String(account.concurrency));
        if (value === null) return;
        void run(controls, () => change("PATCH", "", { concurrency: integer(value.trim(), "账号并发上限") }, "账号并发已保存。"));
      }),
      action("删除", () => {
        if (!window.confirm(`确认删除账号“${account.name || account.id}”？`)) return;
        void run(controls, () => change("DELETE", "", undefined, "账号已删除。"));
      }, "danger"),
    );
    addCell(row, controls);
    body.append(row);
  }
  if (!data.items.length) emptyRow(body, 5, "暂无符合条件的账号。");
}

function limitInput(value, label) {
  const input = node("input");
  input.type = "number";
  input.min = "0";
  input.step = "1";
  input.required = true;
  input.value = value;
  input.setAttribute("aria-label", label);
  return input;
}

function renderMembers(items) {
  const body = $("#members-body");
  body.replaceChildren();
  for (const member of items) {
    const row = node("tr");
    const identity = node("div", member.name || member.id);
    identity.append(node("div", member.prefix, "detail"));
    addCell(row, identity);
    addCell(row, node("span", member.enabled ? "已启用" : "已停用", `state ${member.enabled ? "enabled" : "disabled"}`));
    const rpm = limitInput(member.rpm, `${member.name || member.id} 每分钟请求数，0 为不限`);
    const concurrency = limitInput(member.concurrency, `${member.name || member.id} 并发上限，0 为不限`);
    addCell(row, rpm);
    addCell(row, concurrency);
    addCell(row, dateTime(member.created_at));
    const controls = node("fieldset", undefined, "actions");
    const path = `/members/${encodeURIComponent(member.id)}`;
    const change = async (method, payload, message) => {
      await api(path, method, payload);
      notice(message);
      await loadTab("members");
    };
    controls.append(
      action("保存限额", () => run(controls, () => change("PATCH", {
        rpm: integer(rpm.value, "每分钟请求数"),
        concurrency: integer(concurrency.value, "并发上限"),
      }, "成员限额已保存。"))),
      action(member.enabled ? "停用" : "启用", () => run(controls, () => change("PATCH", { enabled: !member.enabled }, member.enabled ? "成员密钥已停用。" : "成员密钥已启用。"))),
      action("删除", () => {
        if (!window.confirm(`确认删除成员密钥“${member.name || member.prefix}”？`)) return;
        void run(controls, () => change("DELETE", undefined, "成员密钥已删除。"));
      }, "danger"),
    );
    addCell(row, controls);
    body.append(row);
  }
  if (!items.length) emptyRow(body, 6, "暂无成员密钥。");
}

function renderUsage(items, members, group) {
  const body = $("#usage-body");
  body.replaceChildren();
  const memberNames = new Map(members.map((member) => [member.id, `${member.name || member.id}（${member.prefix}）`]));
  let rows = items;
  if (group === "account") {
    rows = [...items].sort((a, b) => b.requests - a.requests).slice(0, usageRowLimit);
    $("#usage-status").textContent = items.length > usageRowLimit
      ? `共 ${items.length} 条，仅显示前 ${usageRowLimit} 条（按请求数降序）。`
      : `共 ${items.length} 条（按请求数降序）。`;
  }
  for (const item of rows) {
    const row = node("tr");
    addCell(row, memberNames.get(item.key) || item.key);
    for (const key of ["requests", "errors", "input", "output", "cache_read", "cache_write"]) {
      addCell(row, String(item[key]));
    }
    body.append(row);
  }
  if (!items.length) emptyRow(body, 7, "所选范围内暂无用量记录。");
}

function addModel(model = { alias: "", upstream: "", listed: true }) {
  const body = $("#models-body");
  if (body.querySelector(".empty")) body.replaceChildren();
  const row = node("tr");
  const alias = node("input");
  alias.type = "text";
  alias.className = "model-alias";
  alias.value = model.alias;
  alias.required = true;
  alias.setAttribute("aria-label", "模型别名");
  const upstream = node("input");
  upstream.type = "text";
  upstream.className = "model-upstream";
  upstream.value = model.upstream;
  upstream.required = true;
  upstream.setAttribute("aria-label", "上游模型 ID");
  const listed = node("input");
  listed.type = "checkbox";
  listed.className = "model-listed";
  listed.checked = model.listed;
  listed.setAttribute("aria-label", "在模型列表中展示");
  addCell(row, alias);
  addCell(row, upstream);
  addCell(row, listed);
  addCell(row, action("移除", () => {
    row.remove();
    if (!body.children.length) emptyRow(body, 4, "暂无映射，可添加后保存。");
  }, "danger"));
  body.append(row);
}

function renderModels(items) {
  const body = $("#models-body");
  body.replaceChildren();
  items.forEach(addModel);
  if (!items.length) emptyRow(body, 4, "暂无映射，可添加后保存。");
}

function renderUpstream(data) {
  $("#upstream-json").value = JSON.stringify(data, null, 2);
}

document.querySelectorAll("[data-tab]").forEach((button) => {
  button.addEventListener("click", () => showTab(button.dataset.tab));
});

$("#login-form").addEventListener("submit", (event) => {
  event.preventDefault();
  const value = $("#admin-token").value.trim();
  if (!value) {
    notice("请输入管理员令牌。", true);
    return;
  }
  try {
    sessionStorage.setItem(tokenStorageKey, value);
  } catch {
    notice("无法使用当前标签页的会话存储，请检查浏览器设置。", true);
    return;
  }
  token = value;
  $("#admin-token").value = "";
  $("#login").hidden = true;
  $("#console").hidden = false;
  $("#logout").hidden = false;
  showTab("overview");
});

$("#logout").addEventListener("click", () => endSession("已退出管理。"));
$("#reload").addEventListener("click", (event) => run(event.currentTarget, async () => {
  await loadTab(activeTab);
  if (activeTab !== "overview") await loadTab("overview");
}));

$("#resume").addEventListener("click", (event) => {
  if (!window.confirm("请确认旧实例已经停止。现在恢复续期？")) return;
  void run(event.currentTarget, async () => {
    await api("/refresh/resume", "POST");
    notice("续期已恢复。");
    await loadTab("overview");
  });
});

$("#account-filter").addEventListener("submit", (event) => {
  event.preventDefault();
  accountOffset = 0;
  accountState = $("#account-state").value;
  accountQuery = $("#account-query").value.trim();
  void loadTab("accounts");
});
$("#previous").addEventListener("click", () => {
  accountOffset = Math.max(0, accountOffset - pageSize);
  void loadTab("accounts");
});
$("#next").addEventListener("click", () => {
  accountOffset += pageSize;
  void loadTab("accounts");
});

$("#import-form").addEventListener("submit", (event) => {
  event.preventDefault();
  if (!$("#import-text").value.trim()) {
    notice("请先填写要导入的内容。", true);
    return;
  }
  void run($("#import-fields"), async () => {
    $("#import-status").textContent = "正在导入并验证账号，请稍候…";
    $("#import-results").hidden = true;
    $("#import-body").replaceChildren();
    try {
      const results = await api("/accounts/import", "POST", { text: $("#import-text").value });
      $("#import-text").value = "";
      for (const result of results) {
        const row = node("tr");
        addCell(row, String(result.line));
        addCell(row, result.name || result.account_id || "—");
        addCell(row, node("span", result.error || (result.replaced ? "已更新原账号" : "导入成功"), result.error ? "error-text" : ""));
        $("#import-body").append(row);
      }
      if (!results.length) emptyRow($("#import-body"), 3, "没有可导入的条目。");
      $("#import-results").hidden = false;
      $("#import-status").textContent = `导入完成，共 ${results.length} 条结果，请逐行核对。`;
      await Promise.all([loadTab("accounts"), loadTab("overview")]);
    } catch (error) {
      if (error.name !== "AbortError") $("#import-status").textContent = "导入请求失败，部分令牌可能已轮换，请先刷新账号列表核对结果。";
      throw error;
    }
  });
});

$("#member-form").addEventListener("submit", (event) => {
  event.preventDefault();
  void run($("#member-fields"), async () => {
    const created = await api("/members", "POST", {
      name: $("#member-name").value.trim(),
      rpm: integer($("#member-rpm").value, "每分钟请求数"),
      concurrency: integer($("#member-concurrency").value, "并发上限"),
    });
    clearSecret();
    $("#member-secret").value = created.key;
    delete created.key;
    $("#secret-dialog").showModal();
    $("#member-secret").select();
    $("#member-form").reset();
    await loadTab("members");
  });
});

$("#secret-dialog").addEventListener("close", clearSecret);
$("#secret-dialog").addEventListener("cancel", clearSecret);
window.addEventListener("pagehide", () => {
  clearSecret();
  if ($("#secret-dialog").open) $("#secret-dialog").close();
  $("#import-text").value = "";
});
$("#copy-secret").addEventListener("click", async () => {
  try {
    await navigator.clipboard.writeText($("#member-secret").value);
    if ($("#secret-dialog").open) $("#secret-status").textContent = "密钥已复制。";
  } catch {
    if ($("#secret-dialog").open) {
      $("#member-secret").select();
      $("#secret-status").textContent = "自动复制失败，请手动复制选中的密钥。";
    }
  }
});

$("#usage-filter").addEventListener("submit", (event) => {
  event.preventDefault();
  void loadTab("usage");
});

$("#add-model").addEventListener("click", () => addModel());
$("#models-form").addEventListener("submit", (event) => {
  event.preventDefault();
  void run($("#models-fields"), async () => {
    const items = [];
    const aliases = new Set();
    for (const row of document.querySelectorAll("#models-body tr")) {
      const aliasInput = row.querySelector(".model-alias");
      if (!aliasInput) continue;
      const alias = aliasInput.value.trim();
      const upstream = row.querySelector(".model-upstream").value.trim();
      if (!alias || !upstream) throw new Error("模型别名和上游模型 ID 均不能为空。");
      if (aliases.has(alias)) throw new Error("模型别名不能重复。");
      aliases.add(alias);
      items.push({ alias, upstream, listed: row.querySelector(".model-listed").checked });
    }
    renderModels(await api("/models", "PUT", items));
    notice("模型映射已保存。");
  });
});

$("#upstream-form").addEventListener("submit", (event) => {
  event.preventDefault();
  void run($("#upstream-fields"), async () => {
    let config;
    try {
      config = JSON.parse($("#upstream-json").value);
    } catch {
      throw new Error("JSON 格式无效，请检查引号、逗号及括号。");
    }
    if (!config || typeof config !== "object" || Array.isArray(config)) {
      throw new Error("上游配置必须是 JSON 对象。");
    }
    renderUpstream(await api("/upstream", "PUT", config));
    notice("上游配置已通过校验并保存。");
  });
});

try {
  token = sessionStorage.getItem(tokenStorageKey) || "";
} catch {
  notice("无法读取当前标签页的会话存储，请检查浏览器设置。", true);
}
if (token) {
  $("#login").hidden = true;
  $("#console").hidden = false;
  $("#logout").hidden = false;
  showTab("overview");
} else {
  $("#admin-token").focus();
}

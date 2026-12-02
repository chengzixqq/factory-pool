"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

function consoleContext(response) {
  const elements = new Map();
  const document = {
    querySelector(selector) {
      if (!elements.has(selector)) {
        elements.set(selector, {
          textContent: "", value: "", hidden: true, open: false,
          addEventListener() {}, focus() {}, setAttribute() {}, removeAttribute() {},
          set innerHTML(value) { throw new Error("Error messages must use textContent"); },
        });
      }
      return elements.get(selector);
    },
    querySelectorAll() { return []; },
  };
  const context = vm.createContext({
    AbortController, DOMException, document,
    window: { addEventListener() {} },
    sessionStorage: { getItem() { return ""; }, removeItem() {} },
    fetch: async () => response,
  });
  vm.runInContext(fs.readFileSync(path.join(__dirname, "web/app.js"), "utf8"), context);
  return { context, document };
}

for (const tc of [
  { status: 400, error: "token_url must be an absolute HTTP or HTTPS URL", want: "token_url must be an absolute HTTP or HTTPS URL" },
  { status: 409, error: "本地刷新凭据不可用，请重新导入账号", want: "本地刷新凭据不可用，请重新导入账号" },
  { status: 400, error: "<b>token_url</b> must be an absolute HTTP or HTTPS URL", want: "<b>token_url</b> must be an absolute HTTP or HTTPS URL" },
  { status: 400, invalidJSON: true, want: "请求参数无效，请检查填写内容。" },
  { status: 409, invalidJSON: true, want: "请求失败（HTTP 409），请稍后重试。" },
  { status: 400, error: {}, want: "请求参数无效，请检查填写内容。" },
  { status: 409, error: "", want: "请求失败（HTTP 409），请稍后重试。" },
  { status: 401, error: "server detail", want: "管理员令牌无效或已失效，请重新输入。" },
  { status: 403, error: "server detail", want: "操作被拒绝，请检查管理员权限。" },
  { status: 500, error: "server detail", want: "服务器处理失败，请检查服务状态后重试。" },
  { status: 502, error: "server detail", want: "上游请求失败，请检查上游配置及账号状态。" },
  { status: 503, error: "server detail", want: "服务暂时不可用，请稍后重试。" },
]) {
  test(`HTTP ${tc.status} displays ${tc.want}`, async () => {
    const { context, document } = consoleContext({
      ok: false, status: tc.status,
      async json() {
        if (tc.invalidJSON) throw new SyntaxError("invalid JSON");
        return { error: tc.error };
      },
    });
    await vm.runInContext('run($("#upstream-fields"), () => api("/upstream", "PUT", {}))', context);
    const notice = document.querySelector("#notice");
    assert.equal(notice.textContent, tc.want);
    assert.equal(notice.hidden, false);
    if (tc.status === 401) assert.equal(document.querySelector("#console").hidden, true);
    else assert.equal(notice.className, "error");
  });
}

test("an obsolete session cannot display a delayed HTTP 400 error", async () => {
  let release;
  const body = new Promise((resolve) => { release = resolve; });
  const { context, document } = consoleContext({ ok: false, status: 400, json: () => body });
  const pending = vm.runInContext('run($("#upstream-fields"), () => api("/upstream", "PUT", {}))', context);
  await Promise.resolve();
  vm.runInContext('endSession("已退出管理。")', context);
  release({ error: "token_url must be an absolute HTTP or HTTPS URL" });
  await pending;
  assert.equal(document.querySelector("#notice").textContent, "已退出管理。");
});

test("aborting the HTTP 409 response body keeps the current notice", async () => {
  const { context, document } = consoleContext({
    ok: false, status: 409,
    async json() { throw new DOMException("", "AbortError"); },
  });
  document.querySelector("#notice").textContent = "current notice";
  await vm.runInContext('run($("#upstream-fields"), () => api("/upstream", "PUT", {}))', context);
  assert.equal(document.querySelector("#notice").textContent, "current notice");
});

// SPDX-License-Identifier: Apache-2.0

package web

import (
	"bytes"
	"strings"
)

// appJSBody concatenates every embedded frontend JS module in HTML load order
// for the node vm UI harnesses.
var appJSBody = buildAppBundleJS()

func buildAppBundleJS() []byte {
	var buf bytes.Buffer
	for _, name := range appModuleFiles {
		buf.Write(mustReadEmbedded(name))
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

func appModuleRoutes() []string {
	routes := make([]string, 0, len(appModuleFiles))
	for _, name := range appModuleFiles {
		routes = append(routes, "/assets/"+strings.TrimPrefix(name, "assets/"))
	}
	return routes
}

// uiHarnessPrelude is the fake DOM the node vm UI harnesses share: it reads
// app.js from stdin and defines FakeElement, getOrCreate, document, and
// jsonResp, counting inline style and innerHTML writes. Each harness appends
// its own fake API, window, and scenario.
const uiHarnessPrelude = `
const fs = require("fs");
const vm = require("vm");
const appCode = fs.readFileSync(0, "utf8");

let styleAttrWrites = 0;
let innerHTMLWrites = 0;

class FakeElement {
  constructor(tag, id) {
    this.tagName = String(tag || "div").toUpperCase();
    this.id = id || "";
    this.className = "";
    this._ownText = "";
    this.value = "";
    this.type = "";
    this.title = "";
    this.href = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.attrs = Object.create(null);
    this.children = [];
    this.listeners = Object.create(null);
    this.style = {};
    this.classList = {
      add: (c) => {
        const parts = this.className ? this.className.split(/\s+/).filter(Boolean) : [];
        if (!parts.includes(c)) parts.push(c);
        this.className = parts.join(" ");
      },
      remove: (c) => {
        const parts = this.className ? this.className.split(/\s+/).filter((p) => p !== c) : [];
        this.className = parts.join(" ");
      },
      contains: (c) => (this.className || "").split(/\s+/).includes(c),
      toggle: (c, on) => {
        if (on === undefined) on = !this.classList.contains(c);
        if (on) this.classList.add(c); else this.classList.remove(c);
      }
    };
  }
  set innerHTML(v) { innerHTMLWrites++; }
  get innerHTML() { return ""; }
  get textContent() {
    if (this.children.length === 0) return this._ownText;
    let out = this._ownText;
    for (const ch of this.children) {
      if (typeof ch === "string") out += ch;
      else if (ch) out += ch.textContent;
    }
    return out;
  }
  set textContent(v) {
    this.children = [];
    this._ownText = v === null || v === undefined ? "" : String(v);
  }
  setAttribute(k, v) {
    if (String(k).toLowerCase() === "style") styleAttrWrites++;
    this.attrs[k] = String(v);
  }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  removeAttribute(k) { delete this.attrs[k]; }
  addEventListener(ev, fn) {
    if (!this.listeners[ev]) this.listeners[ev] = [];
    this.listeners[ev].push(fn);
  }
  dispatch(ev, payload) {
    const list = this.listeners[ev] || [];
    const e = payload || { target: this, preventDefault() {}, stopPropagation() {} };
    if (!e.preventDefault) e.preventDefault = () => {};
    if (!e.stopPropagation) e.stopPropagation = () => {};
    for (const fn of list) fn(e);
  }
  focus() {}
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === "string") {
        if (this.children.length === 0) this._ownText += n;
        else this.children.push(n);
      } else if (n) {
        if (this._ownText !== "") {
          this.children.push(this._ownText);
          this._ownText = "";
        }
        this.children.push(n);
      }
    }
  }
  replaceChildren(...nodes) {
    this.children = [];
    this._ownText = "";
    this.append(...nodes);
  }
  contains(target) {
    if (!target) return false;
    if (this === target) return true;
    for (const ch of this.children) {
      if (ch && typeof ch.contains === "function" && ch.contains(target)) return true;
    }
    return false;
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.children) {
        if (!ch || typeof ch === "string") continue;
        if (sel.startsWith(".")) {
          if (ch.className.split(/\s+/).includes(sel.slice(1))) out.push(ch);
        } else if (ch.tagName === sel.toUpperCase()) {
          out.push(ch);
        }
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const byIdMap = new Map();
function getOrCreate(id) {
  if (!byIdMap.has(id)) {
    const node = new FakeElement("div", id);
    if (id.startsWith("outcome-btn-")) {
      node.className = "seg-btn";
      node.setAttribute("data-outcome", id.replace("outcome-btn-", ""));
    }
    if (id.startsWith("tab-")) {
      node.className = "tab-btn";
      node.setAttribute("data-tab", id.replace("tab-", ""));
    }
    if (id === "metrics-sort") node.value = "series_desc";
    byIdMap.set(id, node);
  }
  return byIdMap.get(id);
}
const outcomeBtns = ["all", "kept", "collapsed", "dropped"].map((o) => getOrCreate("outcome-btn-" + o));
const tabBtns = ["overview", "explore", "labels", "rules", "output"].map((t) => getOrCreate("tab-" + t));

const document = {
  readyState: "complete",
  hidden: false,
  activeElement: null,
  body: new FakeElement("body", "body"),
  documentElement: new FakeElement("html", "root"),
  getElementById: (id) => getOrCreate(id),
  createElement: (tag) => new FakeElement(tag),
  querySelectorAll: (sel) => {
    if (sel === ".tab-btn") return tabBtns;
    if (sel === ".seg-btn[data-outcome]") return outcomeBtns;
    return [];
  },
  addEventListener: () => {}
};

function jsonResp(status, body) {
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: { get: (k) => (k.toLowerCase() === "content-type" ? "application/json; charset=utf-8" : null) },
    json: async () => JSON.parse(JSON.stringify(body)),
    text: async () => JSON.stringify(body)
  };
}
`

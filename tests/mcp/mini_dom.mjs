// A small DOM for running MCP App view scripts in a Node VM: elements, text,
// an HTML parser for markup and innerHTML, CSS selectors (tag, #id, .class,
// [attr], [attr="v"], :not(), descendant and child combinators, comma lists)
// and bubbling events. Layout is not modeled: every box is `width` wide.
const VOID = new Set(["area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"]);
const ENTITIES = { amp: "&", lt: "<", gt: ">", quot: '"', "#39": "'", apos: "'", nbsp: " " };
const decode = (text) => text.replace(/&(#\d+|#x[0-9a-f]+|\w+);/gi, (whole, name) => {
  if (name in ENTITIES) return ENTITIES[name];
  if (name[0] === "#") return String.fromCodePoint(name[1] === "x" ? parseInt(name.slice(2), 16) : Number(name.slice(1)));
  return whole;
});

const dataAttr = (key) => `data-${String(key).replace(/[A-Z]/g, (c) => `-${c.toLowerCase()}`)}`;

export function createDocument({ width = 760 } = {}) {
  let activeElement = null;

  class Node {
    constructor() { this.parentNode = null; this.childNodes = []; }
    get parentElement() { return this.parentNode instanceof Element ? this.parentNode : null; }
    get textContent() { return this.childNodes.map((n) => n.textContent).join(""); }
    remove() {
      if (!this.parentNode) return;
      const siblings = this.parentNode.childNodes;
      siblings.splice(siblings.indexOf(this), 1);
      this.parentNode = null;
    }
  }

  class Text extends Node {
    constructor(data) { super(); this.data = data; }
    get textContent() { return this.data; }
    set textContent(value) { this.data = String(value); }
  }

  class Element extends Node {
    constructor(tag) {
      super();
      this.tagName = tag.toUpperCase();
      this.attrs = new Map();
      this.listeners = {};
      const props = {};
      this.style = new Proxy(props, {
        get: (target, key) => (key === "setProperty" ? (k, v) => { target[k] = v; }
          : key === "removeProperty" ? (k) => { delete target[k]; }
            : key === "getPropertyValue" ? (k) => target[k] ?? "" : target[key] ?? ""),
        set: (target, key, value) => { target[key] = value; return true; },
      });
      this.dataset = new Proxy({}, {
        get: (_, key) => this.attrs.get(dataAttr(key)),
        set: (_, key, value) => { this.setAttribute(dataAttr(key), value); return true; },
        deleteProperty: (_, key) => { this.removeAttribute(dataAttr(key)); return true; },
      });
      this.classList = {
        contains: (name) => this.className.split(/\s+/).includes(name),
        add: (...names) => { for (const name of names) if (!this.classList.contains(name)) this.className = `${this.className} ${name}`.trim(); },
        remove: (...names) => { this.className = this.className.split(/\s+/).filter((c) => c && !names.includes(c)).join(" "); },
        toggle: (name, force) => {
          const on = force ?? !this.classList.contains(name);
          if (on) this.classList.add(name); else this.classList.remove(name);
          return on;
        },
      };
    }
    get localName() { return this.tagName.toLowerCase(); }
    get children() { return this.childNodes.filter((n) => n instanceof Element); }
    get firstElementChild() { return this.children[0] ?? null; }
    get lastElementChild() { return this.children.at(-1) ?? null; }
    sibling(step) {
      if (!this.parentNode) return null;
      const list = this.parentNode.children;
      return list[list.indexOf(this) + step] ?? null;
    }
    get nextElementSibling() { return this.sibling(1); }
    get previousElementSibling() { return this.sibling(-1); }

    setAttribute(name, value) { this.attrs.set(name, String(value)); }
    getAttribute(name) { return this.attrs.get(name) ?? null; }
    hasAttribute(name) { return this.attrs.has(name); }
    removeAttribute(name) { this.attrs.delete(name); }
    toggleAttribute(name, force) {
      const on = force ?? !this.hasAttribute(name);
      if (on) this.setAttribute(name, ""); else this.removeAttribute(name);
      return on;
    }
    get id() { return this.getAttribute("id") ?? ""; }
    set id(value) { this.setAttribute("id", value); }
    get className() { return this.getAttribute("class") ?? ""; }
    set className(value) { this.setAttribute("class", value); }
    get hidden() { return this.hasAttribute("hidden"); }
    set hidden(value) { this.toggleAttribute("hidden", Boolean(value)); }
    get disabled() { return this.hasAttribute("disabled"); }
    set disabled(value) { this.toggleAttribute("disabled", Boolean(value)); }
    get tabIndex() { return Number(this.getAttribute("tabindex") ?? -1); }
    set tabIndex(value) { this.setAttribute("tabindex", value); }
    get href() { return this.getAttribute("href") ?? ""; }
    get offsetLeft() { return 0; }
    get offsetWidth() { return 0; }

    adopt(node) {
      const child = node instanceof Node ? node : new Text(String(node));
      child.remove();
      child.parentNode = this;
      return child;
    }
    insertBefore(node, ref) {
      if (node === ref) return node;
      const child = this.adopt(node);
      const at = ref ? this.childNodes.indexOf(ref) : -1;
      if (at < 0) this.childNodes.push(child); else this.childNodes.splice(at, 0, child);
      return child;
    }
    appendChild(node) { return this.insertBefore(node, null); }
    append(...nodes) { for (const node of nodes) this.insertBefore(node, null); }
    prepend(...nodes) { const first = this.childNodes[0] ?? null; for (const node of nodes) this.insertBefore(node, first); }
    replaceChildren(...nodes) {
      for (const child of [...this.childNodes]) child.remove();
      this.append(...nodes);
    }
    replaceWith(node) {
      const parent = this.parentNode;
      if (!parent) return;
      parent.insertBefore(node, this);
      this.remove();
    }
    contains(node) {
      for (let n = node; n; n = n.parentNode) if (n === this) return true;
      return false;
    }
    set textContent(value) { this.replaceChildren(String(value)); }
    get textContent() { return super.textContent; }
    set innerHTML(markup) { this.replaceChildren(...parse(String(markup))); }
    get innerHTML() { return this.childNodes.map(serialize).join(""); }

    descendants() {
      const found = [];
      const walk = (node) => { for (const child of node.children) { found.push(child); walk(child); } };
      walk(this);
      return found;
    }
    matches(selector) { return parseSelector(selector).some((chain) => matchChain(this, chain)); }
    closest(selector) {
      for (let n = this; n instanceof Element; n = n.parentNode) if (n.matches(selector)) return n;
      return null;
    }
    querySelectorAll(selector) {
      const chains = parseSelector(selector);
      return this.descendants().filter((el) => chains.some((chain) => matchChain(el, chain, this)));
    }
    querySelector(selector) { return this.querySelectorAll(selector)[0] ?? null; }

    addEventListener(type, callback, options) {
      (this.listeners[type] ??= []).push({ callback, once: Boolean(options?.once) });
    }
    removeEventListener(type, callback) {
      this.listeners[type] = (this.listeners[type] ?? []).filter((l) => l.callback !== callback);
    }
    dispatchEvent(event) {
      event.target ??= this;
      for (let n = this; n && !event.stopped; n = n.parentNode ?? (n === document.documentElement ? document : null)) {
        event.currentTarget = n;
        for (const listener of [...(n.listeners[event.type] ?? [])]) {
          if (listener.once) n.removeEventListener(event.type, listener.callback);
          listener.callback.call(n, event);
        }
        if (!event.bubbles) break;
      }
      return !event.defaultPrevented;
    }
    click() { if (!this.disabled) this.dispatchEvent(new Event("click", { bubbles: true })); }
    focus() { activeElement = this; this.dispatchEvent(new Event("focus")); }
    blur() { if (activeElement === this) activeElement = document.body; }
    scrollIntoView() {}
    getBoundingClientRect() {
      const height = 20 * (1 + this.descendants().length);
      return { width, height, top: 0, left: 0, right: width, bottom: 0, x: 0, y: 0 };
    }
  }

  class Event {
    constructor(type, { bubbles = false, key } = {}) {
      Object.assign(this, { type, bubbles, key, target: null, currentTarget: null, defaultPrevented: false, stopped: false });
    }
    preventDefault() { this.defaultPrevented = true; }
    stopPropagation() { this.stopped = true; }
  }

  function serialize(node) {
    if (node instanceof Text) return node.data.replace(/&/g, "&amp;").replace(/</g, "&lt;");
    const attrs = [...node.attrs].map(([k, v]) => ` ${k}="${v.replace(/"/g, "&quot;")}"`).join("");
    return `<${node.localName}${attrs}>${node.innerHTML}</${node.localName}>`;
  }

  function parse(markup) {
    const root = new Element("template");
    let current = root;
    const pattern = /<!--[\s\S]*?-->|<\/([\w-]+)\s*>|<([\w-]+)((?:\s+[^\s"'>\/=]+(?:\s*=\s*(?:"[^"]*"|'[^']*'|[^\s>]+))?)*)\s*(\/?)>|([^<]+)/g;
    for (const [, close, open, attrs, selfClosing, text] of markup.matchAll(pattern)) {
      if (text != null) current.appendChild(new Text(decode(text)));
      else if (close) {
        for (let n = current; n !== root; n = n.parentNode) if (n.localName === close.toLowerCase()) { current = n.parentNode; break; }
      } else if (open) {
        const el = new Element(open);
        for (const [, name, , dq, sq, bare] of attrs.matchAll(/([^\s"'>\/=]+)(\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+)))?/g)) {
          el.setAttribute(name, decode(dq ?? sq ?? bare ?? ""));
        }
        current.appendChild(el);
        if (!selfClosing && !VOID.has(el.localName)) current = el;
      }
    }
    return [...root.childNodes];
  }

  // A selector list as chains of [combinator, compound] from left to right.
  function parseSelector(selector) {
    const lists = [];
    let depth = 0, start = 0;
    for (let i = 0; i <= selector.length; i++) {
      const c = selector[i];
      if (c === "(" || c === "[") depth++;
      else if (c === ")" || c === "]") depth--;
      else if ((c === "," && depth === 0) || i === selector.length) { lists.push(selector.slice(start, i).trim()); start = i + 1; }
    }
    return lists.map((text) => {
      const chain = [];
      let combinator = " ";
      const tokens = text.match(/(?:[^\s>()\[\]]|\[[^\]]*\]|\([^)]*\))+|>/g) ?? [];
      for (const token of tokens) {
        if (token === ">") { combinator = ">"; continue; }
        chain.push([combinator, token]);
        combinator = " ";
      }
      return chain;
    });
  }
  function matchCompound(el, compound, scope) {
    const parts = compound.match(/:not\([^)]*\)|:scope|\[[^\]]*\]|[#.]?[\w-]+|\*/g) ?? [];
    return parts.every((part) => {
      if (part === "*") return true;
      if (part === ":scope") return el === scope;
      if (part.startsWith(":not(")) return !el.matches(part.slice(5, -1));
      if (part[0] === "#") return el.id === part.slice(1);
      if (part[0] === ".") return el.classList.contains(part.slice(1));
      if (part[0] === "[") {
        const [, name, op, raw] = part.match(/^\[\s*([^\s~|^$*=\]]+)\s*(?:([*^$~]?=)\s*(.*?))?\s*\]$/);
        if (!el.hasAttribute(name)) return false;
        if (!op) return true;
        const want = raw.replace(/^["']|["']$/g, ""), have = el.getAttribute(name);
        return op === "=" ? have === want : op === "*=" ? have.includes(want) : op === "^=" ? have.startsWith(want)
          : op === "$=" ? have.endsWith(want) : have.split(/\s+/).includes(want);
      }
      return el.localName === part.toLowerCase();
    });
  }
  function matchChain(el, chain, scope) {
    const at = (node, i) => {
      if (!(node instanceof Element) || !matchCompound(node, chain[i][1], scope)) return false;
      if (i === 0) return true;
      const [combinator] = chain[i];
      if (combinator === ">") return at(node.parentNode, i - 1);
      for (let n = node.parentNode; n instanceof Element; n = n.parentNode) if (at(n, i - 1)) return true;
      return false;
    };
    return chain.length > 0 && at(el, chain.length - 1);
  }

  const html = new Element("html");
  const body = new Element("body");
  html.appendChild(body);
  activeElement = body;
  const document = {
    documentElement: html, body, listeners: {},
    get activeElement() { return activeElement; },
    createElement: (tag) => new Element(tag),
    createElementNS: (_ns, tag) => new Element(tag),
    createTextNode: (data) => new Text(data),
    getElementById: (id) => html.descendants().find((el) => el.id === id) ?? null,
    querySelector: (selector) => html.querySelector(selector),
    querySelectorAll: (selector) => html.querySelectorAll(selector),
    addEventListener: (...args) => Element.prototype.addEventListener.apply(document, args),
    removeEventListener: (...args) => Element.prototype.removeEventListener.apply(document, args),
  };
  return { document, Node, Element, Text, Event, parse };
}

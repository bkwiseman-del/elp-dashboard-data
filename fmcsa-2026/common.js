// Shared helpers for the Trucksafe FMCSA 2026 chart pages.
const TS = (() => {
  const NS = "http://www.w3.org/2000/svg";
  const reduced = matchMedia("(prefers-reduced-motion: reduce)").matches;
  const fmt = n => Math.round(n).toLocaleString("en-US");
  function s(tag, attrs = {}, text) {
    const e = document.createElementNS(NS, tag);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    if (text != null) e.textContent = text;
    return e;
  }
  function h(tag, attrs = {}, html) {
    const e = document.createElement(tag);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    if (html != null) e.innerHTML = html;
    return e;
  }
  // Tooltip positioned inside the page, never off the edge.
  const tip = h("div", { class: "tip", role: "status" });
  document.addEventListener("DOMContentLoaded", () => document.body.appendChild(tip));
  function showTip(html, x, y) {
    tip.innerHTML = html;
    tip.classList.add("on");
    const W = innerWidth, H = innerHeight, r = tip.getBoundingClientRect();
    let left = x + 14, top = y - r.height - 12;
    if (left + r.width > W - 8) left = x - r.width - 14;
    if (left < 8) left = 8;
    if (top < 8) top = y + 16;
    if (top + r.height > H - 8) top = H - r.height - 8;
    tip.style.transform = `translate(${left}px,${top}px)`;
  }
  const hideTip = () => tip.classList.remove("on");
  // Run fn once the chart scrolls into view on the article page.
  // Inside an embedded iframe the observer measures against the article's
  // own viewport, so this waits until the reader actually reaches the chart.
  // The fallback fires only when the observer never reports at all.
  function onVisible(el, fn) {
    if (reduced || !("IntersectionObserver" in window)) return fn(true);
    let done = false, heard = false;
    const io = new IntersectionObserver(es => {
      heard = true;
      if (!done && es.some(e => e.isIntersecting && e.intersectionRatio >= 0.3)) { done = true; io.disconnect(); fn(false); }
    }, { threshold: [0, 0.3, 0.6] });
    io.observe(el);
    setTimeout(() => { if (!done && !heard) { done = true; io.disconnect(); fn(false); } }, 2500);
  }
  // Fade and lift items into place, one after another, when root scrolls into view.
  function reveal(root, items, stagger = 90, then) {
    if (reduced || !("IntersectionObserver" in window)) { if (then) then(true); return; }
    root.classList.add("pre");
    items.forEach((it, i) => { it.classList.add("rise"); it.style.transitionDelay = (i * stagger) + "ms"; });
    onVisible(root, () => {
      requestAnimationFrame(() => root.classList.remove("pre"));
      setTimeout(() => items.forEach(it => it.style.transitionDelay = ""), items.length * stagger + 700);
      if (then) then(false);
    });
  }
  function countUp(el, to, ms = 1300, prefix = "", suffix = "") {
    if (reduced) { el.textContent = prefix + fmt(to) + suffix; return; }
    let t0 = null;
    const step = t => {
      if (t0 === null) t0 = t;
      const p = Math.min(1, Math.max(0, (t - t0) / ms)), e = 1 - Math.pow(1 - p, 3);
      el.textContent = prefix + fmt(to * e) + suffix;
      if (p < 1) requestAnimationFrame(step);
    };
    requestAnimationFrame(step);
  }
  function seg(container, onChange) {
    container.querySelectorAll("button").forEach(b => b.addEventListener("click", () => {
      container.querySelectorAll("button").forEach(x => x.setAttribute("aria-pressed", x === b));
      onChange(b.dataset.v);
    }));
  }
  return { s, h, fmt, showTip, hideTip, onVisible, reveal, countUp, seg, reduced };
})();

// Pan and zoom of a drawing (decision note 98) by Panzoom (vendored, assets/panzoom-*.min.js,
// the user's choice after a script of our own bred edge cases): every `svg[data-pan-zoom]` in a
// `.map-frame`, its whole size in `data-width` and `data-height`. Panzoom follows the pointer
// (a drag from anywhere in the frame, boxes too; touch and pinch); this glue adds the wheel
// (vertical only), the frame's buttons (`[data-zoom-in]`, `[data-zoom-out]`, `[data-fit]`), the
// keys `+`, `-`, `0` and the arrows while the pointer is over the frame (never while typing in a
// field), a double-click on a `[data-zoom]` group zooming to it, a drag's own click swallowed,
// and the view kept across the pages' live refreshes while the drawing keeps its size.
(function () {
  var kept = {};    // each drawing's view, by its `data-pan-zoom`: scale, x, y and its size
  var live = [];    // the drawings given a Panzoom, destroyed once a refresh removed them
  var pointer = null;
  var STEP = 1.3, MOVED = 4;
  function size(svg) { return svg.dataset.width + "x" + svg.dataset.height; }
  // A drawing's Panzoom, made once for the element (a refresh's new one gets its own), its view
  // the one kept while its size is the same.
  function zoomer(svg) {
    if (svg._panzoom) return svg._panzoom;
    if (typeof Panzoom === "undefined") return null;
    var key = svg.dataset.panZoom, was = kept[key];
    var same = was && was.size === size(svg);
    // As close as twice the drawing's own size, however wide or tall: a graph fitted whole is
    // small, and 12 times that may still be too small to read (Codex's reviews of M5.4j). The
    // fit is set by whichever side is the longer for its frame.
    var natural = Math.max(Number(svg.dataset.width) / Math.max(svg.clientWidth, 1),
                           Number(svg.dataset.height) / Math.max(svg.clientHeight, 1));
    var pz = Panzoom(svg, {
      canvas: true, cursor: "grab", maxScale: Math.max(12, 2 * natural), minScale: 0.2, step: 0.3,
      excludeClass: "map-nav",
      startScale: same ? was.scale : 1, startX: same ? was.x : 0, startY: same ? was.y : 0
    });
    svg._panzoom = pz;
    live.push(svg);
    // The kept place now, not on Panzoom's next tick: a refresh's drawing shows no frame
    // without it (the user, 2026-12-05: the maps blinked at each refresh).
    // Panzoom writes nothing while its values are its start's, so the transform is written here
    // in its own form.
    if (same) pz.pan(was.x, was.y, { animate: false, force: true });
    svg.style.transform = "scale(" + pz.getScale() + ") translate(" + pz.getPan().x + "px, "
      + pz.getPan().y + "px)";
    svg.addEventListener("panzoomchange", function (event) {
      // Only a drawing still on the page keeps the view: a replaced one's late change would
      // overwrite its successor's (Codex's fourth round).
      if (!document.contains(svg)) return;
      // Its state now, not the event's: Panzoom's first change is queued with its start values
      // and arrives after the kept place is restored (Codex's review of the blink fix).
      var at = pz.getPan();
      kept[key] = { scale: pz.getScale(), x: at.x, y: at.y, size: size(svg) };
    });
    return pz;
  }
  // The Panzoom of each drawing a refresh removed, destroyed: its handlers on the document go.
  function dropRemoved() {
    live = live.filter(function (svg) {
      if (document.contains(svg)) return true;
      svg._panzoom.destroy();
      return false;
    });
  }
  function drawings() { return document.querySelectorAll("svg[data-pan-zoom]"); }
  function setUp() { dropRemoved(); drawings().forEach(zoomer); }
  function frameOf(node) { return node && node.closest ? node.closest(".map-frame") : null; }
  function drawingIn(frame) { return frame ? frame.querySelector("svg[data-pan-zoom]") : null; }
  // A drag's own click opens nothing: the pointer that pressed on a drawing, followed from the
  // browser's events as they come (Panzoom reports its moves a frame later), and the one click
  // right after its release swallowed if it moved; never a keyboard's click (Codex's fourth
  // round).
  var gesture = null, swallow = false;
  document.addEventListener("pointerdown", function (event) {
    swallow = false;
    var svg = drawingIn(frameOf(event.target));
    // Never the frame's buttons (Panzoom leaves them out too); a primary pointer's press, or the
    // same pointer's again, starts afresh: a release the page never saw (outside the window)
    // ends nothing else (Codex's fifth round).
    if (!svg || (event.target.closest && event.target.closest(".map-nav"))) return;
    if (gesture && gesture.id !== event.pointerId && !event.isPrimary) return;
    gesture = { id: event.pointerId, x: event.clientX, y: event.clientY, moved: false };
  }, true);
  document.addEventListener("pointermove", function (event) {
    if (gesture && event.pointerId === gesture.id && !gesture.moved
        && Math.hypot(event.clientX - gesture.x, event.clientY - gesture.y) >= MOVED) gesture.moved = true;
  }, true);
  function released(event) {
    if (!gesture || event.pointerId !== gesture.id) return;
    swallow = gesture.moved && event.type === "pointerup";
    gesture = null;
  }
  document.addEventListener("pointerup", released, true);
  document.addEventListener("pointercancel", released, true);
  window.addEventListener("click", function (event) {
    var was = swallow;
    swallow = false;
    if (!was || event.detail === 0) return;
    event.preventDefault();
    event.stopPropagation();
  }, true);
  document.addEventListener("wheel", function (event) {
    var svg = drawingIn(frameOf(event.target)), pz = svg && zoomer(svg);
    // Vertical scrolling zooms; horizontal is left to the page (Codex's third round).
    if (!pz || event.deltaY === 0) return;
    pz.zoomWithWheel(event);
  }, { passive: false });
  // The whole drawing, fitted by its viewBox: never the view kept when it was made (Codex's
  // fourth round: Fit after a refresh restored that).
  function fit(pz) { pz.reset({ animate: false, startScale: 1, startX: 0, startY: 0 }); }
  function zoomBy(svg, pz, factor) {
    var box = svg.parentElement.getBoundingClientRect();
    pz.zoomToPoint(pz.getScale() * factor,
      { clientX: box.left + box.width / 2, clientY: box.top + box.height / 2 }, { animate: false });
  }
  document.addEventListener("click", function (event) {
    var button = event.target.closest && event.target.closest("[data-zoom-in], [data-zoom-out], [data-fit]");
    var svg = button && drawingIn(frameOf(button)), pz = svg && zoomer(svg);
    if (!pz) return;
    if (button.hasAttribute("data-zoom-in")) zoomBy(svg, pz, STEP);
    else if (button.hasAttribute("data-zoom-out")) zoomBy(svg, pz, 1 / STEP);
    else fit(pz);
  });
  // A federation's block at the frame's middle, as large as fits (its x, y, width and height in
  // the drawing's units). Panzoom's transform on the root SVG is scale(s) translate(x, y) about
  // its centre: a point p goes to centre + s (p - centre + t), so t = centre - p puts p there.
  document.addEventListener("dblclick", function (event) {
    var group = event.target.closest && event.target.closest("[data-zoom]");
    var svg = group && drawingIn(frameOf(group)), pz = svg && zoomer(svg);
    if (!pz) return;
    var z = group.dataset.zoom.split(" ").map(Number), pad = 20;
    var w = svg.clientWidth, h = svg.clientHeight;
    var unit = Math.min(w / Number(svg.dataset.width), h / Number(svg.dataset.height));
    var ox = (w - Number(svg.dataset.width) * unit) / 2, oy = (h - Number(svg.dataset.height) * unit) / 2;
    var scale = Math.min(w / ((z[2] + 2 * pad) * unit), h / ((z[3] + 2 * pad) * unit));
    var cx = ox + (z[0] + z[2] / 2) * unit, cy = oy + (z[1] + z[3] / 2) * unit;
    pz.zoom(scale, { animate: false });
    pz.pan(w / 2 - cx, h / 2 - cy, { animate: false, force: true });
  });
  document.addEventListener("pointermove", function (event) { pointer = [event.clientX, event.clientY]; });
  document.addEventListener("keydown", function (event) {
    if (event.ctrlKey || event.metaKey || event.altKey) return;
    var target = event.target;
    if (target && (target.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(target.tagName))) return;
    // Only with the pointer over a frame: never the keys of the page around it (Codex's third
    // round: a focused button took them).
    var under = pointer && document.elementFromPoint(pointer[0], pointer[1]);
    var svg = drawingIn(frameOf(under)), pz = svg && zoomer(svg);
    if (!pz) return;
    var step = svg.parentElement.clientWidth / 10 / pz.getScale(), done = true;
    switch (event.key) {
      case "+": case "=": zoomBy(svg, pz, STEP); break;
      case "-": case "_": zoomBy(svg, pz, 1 / STEP); break;
      case "0": fit(pz); break;
      case "ArrowLeft": pz.pan(step, 0, { relative: true, animate: false }); break;
      case "ArrowRight": pz.pan(-step, 0, { relative: true, animate: false }); break;
      case "ArrowUp": pz.pan(0, step, { relative: true, animate: false }); break;
      case "ArrowDown": pz.pan(0, -step, { relative: true, animate: false }); break;
      default: done = false;
    }
    if (done) event.preventDefault();
  });
  // Each drawing set up as soon as it is in the page, before it is painted (a mutation's
  // callback runs before the next frame); htmx's settle comes a frame or more later.
  new MutationObserver(function (changes) {
    for (var i = 0; i < changes.length; i++) {
      if (changes[i].addedNodes.length) { setUp(); return; }
    }
  }).observe(document.documentElement, { childList: true, subtree: true });
  document.addEventListener("htmx:afterSettle", setUp);
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", setUp);
  else setUp();
})();

(() => {
  const dialogId = "architecture-diagram-dialog";
  let activeSvg;
  let placeholder;
  let originalAttributes;
  let initialViewBox;
  let currentViewBox;
  const zoomStep = 1.5;
  const wheelZoomSpeed = 0.002;
  const controlledSvgs = new WeakSet();

  function parseViewBox(svg) {
    const values = (svg.getAttribute("viewBox") || "")
      .trim()
      .split(/[ ,]+/)
      .map(Number);

    if (values.length === 4 && values.every(Number.isFinite)) {
      return { x: values[0], y: values[1], width: values[2], height: values[3] };
    }

    const bounds = svg.getBBox();
    return { x: bounds.x, y: bounds.y, width: bounds.width, height: bounds.height };
  }

  function applyViewBox(viewBox) {
    currentViewBox = { ...viewBox };
    activeSvg.setAttribute(
      "viewBox",
      `${viewBox.x} ${viewBox.y} ${viewBox.width} ${viewBox.height}`,
    );
  }

  function zoom(factor, anchor) {
    const width = Math.min(
      initialViewBox.width * 10,
      Math.max(initialViewBox.width / 10, currentViewBox.width * factor),
    );
    const height = Math.min(
      initialViewBox.height * 10,
      Math.max(initialViewBox.height / 10, currentViewBox.height * factor),
    );
    const scaleX = width / currentViewBox.width;
    const scaleY = height / currentViewBox.height;

    applyViewBox({
      x: anchor.x - (anchor.x - currentViewBox.x) * scaleX,
      y: anchor.y - (anchor.y - currentViewBox.y) * scaleY,
      width,
      height,
    });
  }

  function setupControls(svg) {
    if (controlledSvgs.has(svg)) return;
    controlledSvgs.add(svg);

    let drag;
    svg.addEventListener("pointerdown", (event) => {
      if (event.button !== 0) return;
      drag = {
        pointerId: event.pointerId,
        x: event.clientX,
        y: event.clientY,
        viewBox: { ...currentViewBox },
      };
      svg.setPointerCapture(event.pointerId);
    });
    svg.addEventListener("pointermove", (event) => {
      if (!drag || drag.pointerId !== event.pointerId) return;
      const bounds = svg.getBoundingClientRect();
      applyViewBox({
        ...drag.viewBox,
        x: drag.viewBox.x - ((event.clientX - drag.x) / bounds.width) * drag.viewBox.width,
        y: drag.viewBox.y - ((event.clientY - drag.y) / bounds.height) * drag.viewBox.height,
      });
    });
    svg.addEventListener("pointerup", () => {
      drag = undefined;
    });
    svg.addEventListener("pointercancel", () => {
      drag = undefined;
    });
  }

  function setupDialogControls(dialog) {
    const pointAt = (event) => {
      const point = activeSvg.createSVGPoint();
      point.x = event.clientX;
      point.y = event.clientY;
      return point.matrixTransform(activeSvg.getScreenCTM().inverse());
    };

    dialog.querySelector("[data-zoom-in]").addEventListener("click", () => {
      zoom(1 / zoomStep, {
        x: currentViewBox.x + currentViewBox.width / 2,
        y: currentViewBox.y + currentViewBox.height / 2,
      });
    });
    dialog.querySelector("[data-zoom-out]").addEventListener("click", () => {
      zoom(zoomStep, {
        x: currentViewBox.x + currentViewBox.width / 2,
        y: currentViewBox.y + currentViewBox.height / 2,
      });
    });
    dialog.querySelector("[data-zoom-reset]").addEventListener("click", () => {
      applyViewBox(initialViewBox);
    });

    dialog.querySelector(".architecture-dialog-viewport").addEventListener(
      "wheel",
      (event) => {
        event.preventDefault();
        zoom(Math.exp(event.deltaY * wheelZoomSpeed), pointAt(event));
      },
      { passive: false },
    );
  }

  function restoreDiagram(dialog) {
    if (!activeSvg) return;
    if (placeholder?.parentNode) {
      placeholder.parentNode.replaceChild(activeSvg, placeholder);
    }
    for (const [name, value] of Object.entries(originalAttributes)) {
      if (value === null) activeSvg.removeAttribute(name);
      else activeSvg.setAttribute(name, value);
    }
    dialog.querySelector(".architecture-dialog-viewport").replaceChildren();
    activeSvg = undefined;
    placeholder = undefined;
    originalAttributes = undefined;
    initialViewBox = undefined;
    currentViewBox = undefined;
  }

  function ensureDialog() {
    let dialog = document.getElementById(dialogId);
    if (dialog) return dialog;

    dialog = document.createElement("dialog");
    dialog.id = dialogId;
    dialog.setAttribute("aria-label", "Diagrama da arquitetura");
    dialog.innerHTML = `
      <div class="architecture-dialog-content">
        <div class="architecture-dialog-toolbar">
          <strong>Arquitetura ShopBrasil</strong>
          <button type="button" data-zoom-out aria-label="Diminuir zoom">−</button>
          <button type="button" data-zoom-in aria-label="Aumentar zoom">+</button>
          <button type="button" data-zoom-reset aria-label="Redefinir zoom" title="Redefinir zoom">↺</button>
          <button type="button" data-close aria-label="Fechar" title="Fechar">×</button>
        </div>
        <div class="architecture-dialog-viewport"></div>
      </div>
    `;
    document.body.append(dialog);
    dialog.querySelector("[data-close]").addEventListener("click", () => dialog.close());
    setupDialogControls(dialog);
    dialog.addEventListener("click", (event) => {
      if (event.target === dialog) dialog.close();
    });
    dialog.addEventListener("close", () => restoreDiagram(dialog));
    return dialog;
  }

  function openViewer(svg) {
    if (activeSvg) return;
    const dialog = ensureDialog();
    activeSvg = svg;
    originalAttributes = Object.fromEntries(
      ["viewBox", "width", "height", "style", "preserveAspectRatio"].map((name) => [
        name,
        svg.getAttribute(name),
      ]),
    );
    initialViewBox = parseViewBox(svg);
    currentViewBox = { ...initialViewBox };
    placeholder = document.createComment("diagrama movido temporariamente para o popup");
    svg.parentNode.insertBefore(placeholder, svg);
    dialog.querySelector(".architecture-dialog-viewport").replaceChildren(svg);
    svg.setAttribute("width", "100%");
    svg.setAttribute("height", "100%");
    svg.style.maxWidth = "none";
    svg.style.maxHeight = "none";
    applyViewBox(initialViewBox);
    setupControls(svg);
    dialog.showModal();
  }

  function makeDiagramsInteractive() {
    document.querySelectorAll(".mermaid").forEach((diagram) => {
      const svg = diagram.querySelector("svg");
      if (!svg || diagram.dataset.viewerInteractive) return;
      diagram.dataset.viewerInteractive = "true";
      diagram.classList.add("architecture-clickable");
      diagram.setAttribute("role", "button");
      diagram.setAttribute("tabindex", "0");
      diagram.setAttribute(
        "aria-label",
        "Abrir diagrama da arquitetura em visualização ampliada",
      );
      diagram.setAttribute("aria-haspopup", "dialog");
      diagram.addEventListener("click", () => openViewer(svg));
      diagram.addEventListener("keydown", (event) => {
        if (event.key !== "Enter" && event.key !== " ") return;
        event.preventDefault();
        openViewer(svg);
      });
    });
  }

  const observer = new MutationObserver(makeDiagramsInteractive);
  observer.observe(document.documentElement, { childList: true, subtree: true });
  document.addEventListener("DOMContentLoaded", makeDiagramsInteractive);
  makeDiagramsInteractive();
})();

(() => {
  const mermaidUrl = "https://unpkg.com/mermaid@10.9.3/dist/mermaid.esm.min.mjs";
  let mermaidPromise;
  let rendering = false;

  function prepareDiagram(diagram) {
    const code = diagram.querySelector("code");
    if (!code) {
      diagram.dataset.mermaidStarted = "true";
      return diagram;
    }

    const container = document.createElement("div");
    container.className = diagram.className;
    container.dataset.mermaidStarted = "true";
    code.textContent.split(/(<br\s*\/?>)/gi).forEach((part) => {
      if (/^<br\s*\/?>$/i.test(part)) {
        container.append(document.createElement("br"));
      } else {
        container.append(document.createTextNode(part));
      }
    });
    diagram.replaceWith(container);
    return container;
  }

  async function renderPendingDiagrams() {
    if (rendering) return;

    const sourceDiagrams = Array.from(document.querySelectorAll(".mermaid"))
      .filter((diagram) => !diagram.dataset.mermaidStarted);
    if (!sourceDiagrams.length) return;

    rendering = true;
    const diagrams = sourceDiagrams.map(prepareDiagram);

    try {
      mermaidPromise ||= import(mermaidUrl).then((module) => {
        module.default.initialize({
          startOnLoad: false,
          securityLevel: "loose",
        });
        return module.default;
      });
      const mermaid = await mermaidPromise;
      await mermaid.run({ nodes: diagrams });
    } catch (error) {
      console.error("Não foi possível renderizar os diagramas Mermaid.", error);
    } finally {
      rendering = false;
      if (document.querySelector(".mermaid:not([data-mermaid-started])")) {
        void renderPendingDiagrams();
      }
    }
  }

  const observer = new MutationObserver(() => {
    void renderPendingDiagrams();
  });
  observer.observe(document.documentElement, { childList: true, subtree: true });
  document.addEventListener("DOMContentLoaded", () => {
    void renderPendingDiagrams();
  });
  void renderPendingDiagrams();
})();

"""Testes para a geração automática do sumário do relatório."""

import pytest
from scripts.generate_report_pdf import markdown_to_html, render_mermaid_flowchart


def test_markdown_to_html_builds_second_page_contents_from_headings() -> None:
    """Detecta títulos Markdown e cria links com páginas no sumário."""
    pytest.importorskip("markdown")
    source = """<div class="cover">Capa</div>

---

# 1. Contexto

## 1.1. Objetivos

### Detalhe não listado
"""

    html, headings = markdown_to_html(
        source,
        "file:///C:/reports/",
        {"1-contexto": 3, "11-objetivos": 4},
    )

    assert [(heading.title, heading.level) for heading in headings] == [
        ("1. Contexto", 1),
        ("1.1. Objetivos", 2),
    ]
    assert html.index('<section class="toc"') < html.index('<h1 id="1-contexto"')
    assert 'href="#11-objetivos"' in html
    assert '<span class="toc-page">4</span>' in html
    assert "@bottom-right" in html
    assert "counter(page)" in html


def test_markdown_to_html_renders_mermaid_flowchart_as_svg() -> None:
    """Converte o diagrama Mermaid da arquitetura em SVG embutido no HTML."""
    pytest.importorskip("markdown")
    source = """# Arquitetura

```mermaid
flowchart LR
    API["FakeStore API"] -->|"HTTP"| DAG["Airflow DAG"]
    DAG --> DB["PostgreSQL"]
    API --> DB
```

| Componente | Finalidade |
|---|---|
| Redis | Broker |
"""

    html, _ = markdown_to_html(source, "file:///C:/reports/", {})

    assert '<svg class="mermaid-diagram"' in html
    assert "FakeStore API" in html
    assert "PostgreSQL" in html
    assert "marker-end=" in html
    assert " L" in html
    assert '<pre><code class="language-mermaid">' not in html
    assert "<table>" in html


def test_render_mermaid_flowchart_rejects_unsupported_syntax() -> None:
    """Falha explicitamente em vez de exportar silenciosamente um Mermaid cru."""
    with pytest.raises(ValueError, match="flowchart LR"):
        render_mermaid_flowchart("flowchart TD\n  A --> B", "arrow")

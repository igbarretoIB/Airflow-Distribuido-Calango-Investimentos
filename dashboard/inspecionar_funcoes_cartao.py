import ast
from pathlib import Path

arquivo = Path("dashboard/app_recuperado_funcoes.py")
arvore = ast.parse(arquivo.read_text(encoding="utf-8"))

for no in arvore.body:
    if isinstance(no, ast.FunctionDef) and no.name in {"cartao", "cartao_servico"}:
        print(f"\n{'=' * 20} {no.name} {'=' * 20}")
        print(ast.unparse(no))

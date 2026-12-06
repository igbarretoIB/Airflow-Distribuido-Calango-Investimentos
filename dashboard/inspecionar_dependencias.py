import ast
from pathlib import Path

arquivo = Path("dashboard/app_recuperado_funcoes.py")
arvore = ast.parse(arquivo.read_text(encoding="utf-8"))

definidos = set()
utilizados = set()

for no in ast.walk(arvore):
    if isinstance(no, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        definidos.add(no.name)
        if isinstance(no, (ast.FunctionDef, ast.AsyncFunctionDef)):
            definidos.update(arg.arg for arg in no.args.args)
            definidos.update(arg.arg for arg in no.args.kwonlyargs)
    elif isinstance(no, ast.Name):
        if isinstance(no.ctx, ast.Store):
            definidos.add(no.id)
        elif isinstance(no.ctx, ast.Load):
            utilizados.add(no.id)

print("NOMES GLOBAIS REFERENCIADOS:")
print("\n".join(sorted(utilizados - definidos)))

from pathlib import Path
import marshal
import types
import depyf

pyc = Path("dashboard/__pycache__/app.cpython-311.pyc")
code = marshal.loads(pyc.read_bytes()[16:])
funcoes = []

for item in code.co_consts:
    if isinstance(item, types.CodeType):
        try:
            fonte = depyf.decompile(item)
            funcoes.append(fonte.rstrip())
        except Exception:
            print("Pendente de recupera??o:", item.co_name)

destino = Path("dashboard/app_recuperado_funcoes.py")
cabecalho = '"""Fun??es recuperadas do bytecode original do dashboard."""\n\n'
destino.write_text(cabecalho + "\n\n\n".join(funcoes) + "\n", encoding="utf-8")

print("Fun??es recuperadas:", len(funcoes))
print("Arquivo:", destino)
print("Tamanho:", destino.stat().st_size, "bytes")

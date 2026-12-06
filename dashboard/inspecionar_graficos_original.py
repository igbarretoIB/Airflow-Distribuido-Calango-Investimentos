from pathlib import Path
import marshal
import types
import dis

code = marshal.loads(
    Path("dashboard/__pycache__/app.cpython-311.pyc").read_bytes()[16:]
)

alvos = {"grafico_vazio", "grafico_tendencia", "grafico_workers"}

for item in code.co_consts:
    if isinstance(item, types.CodeType) and item.co_name in alvos:
        print(f"\n{'=' * 20} {item.co_name} {'=' * 20}")
        print("VARI?VEIS:", item.co_varnames)
        print("CONSTANTES:", item.co_consts)
        dis.dis(item)

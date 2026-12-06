from pathlib import Path
import marshal
import types
import dis

code = marshal.loads(
    Path("dashboard/__pycache__/app.cpython-311.pyc").read_bytes()[16:]
)

for item in code.co_consts:
    if isinstance(item, types.CodeType) and item.co_name == "atualizar_dashboard":
        print("VARI?VEIS:", item.co_varnames)
        print("CONSTANTES:", item.co_consts)
        dis.dis(item)

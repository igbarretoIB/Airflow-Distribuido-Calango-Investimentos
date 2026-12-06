from pathlib import Path
import marshal
import types
import dis

code = marshal.loads(
    Path("dashboard/__pycache__/app.cpython-311.pyc").read_bytes()[16:]
)

for item in code.co_consts:
    if isinstance(item, types.CodeType) and item.co_name in {"cartao", "cartao_servico"}:
        print(f"\n========== {item.co_name} ==========")
        print("Vari?veis:", item.co_varnames)
        print("Constantes:", item.co_consts)
        dis.dis(item)

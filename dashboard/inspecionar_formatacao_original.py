from pathlib import Path
import marshal
import types
import dis

code = marshal.loads(
    Path("dashboard/__pycache__/app.cpython-311.pyc").read_bytes()[16:]
)

alvos = {"formatar_data", "formatar_duracao", "obter_status"}

for item in code.co_consts:
    if isinstance(item, types.CodeType) and item.co_name in alvos:
        print(f"\n========== {item.co_name} ==========")
        print("Assinatura:", item.co_varnames[:item.co_argcount])
        dis.dis(item)

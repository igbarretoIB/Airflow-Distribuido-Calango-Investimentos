from pathlib import Path
import marshal
import types
import dis

code = marshal.loads(
    Path("dashboard/__pycache__/app.cpython-311.pyc").read_bytes()[16:]
)

for item in code.co_consts:
    if isinstance(item, types.CodeType) and item.co_name == "montar_workers_filas":
        print("NOME:", item.co_name)
        print("VARI?VEIS LOCAIS:", item.co_varnames)
        print("NOMES REFERENCIADOS:", item.co_names)
        print("CONSTANTES:", item.co_consts)
        print("\nINSTRU??ES:")
        dis.dis(item)

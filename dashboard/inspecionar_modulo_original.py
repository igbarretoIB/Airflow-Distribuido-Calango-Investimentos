from pathlib import Path
import marshal
import dis

code = marshal.loads(
    Path("dashboard/__pycache__/app.cpython-311.pyc").read_bytes()[16:]
)

print("CONSTANTES DO M?DULO:")
for i, valor in enumerate(code.co_consts):
    print(i, repr(valor))

print("\nINSTRU??ES DO M?DULO:")
dis.dis(code)

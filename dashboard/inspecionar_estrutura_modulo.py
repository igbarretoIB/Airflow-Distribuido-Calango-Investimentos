from pathlib import Path
import marshal
import types

code = marshal.loads(
    Path("dashboard/__pycache__/app.cpython-311.pyc").read_bytes()[16:]
)

print("=== NOMES GLOBAIS DO M?DULO ===")
for nome in code.co_names:
    print(nome)

print("\n=== CONSTANTES DO M?DULO ===")
for i, valor in enumerate(code.co_consts):
    if not isinstance(valor, types.CodeType):
        print(i, repr(valor))

print("\n=== FUN??ES DEFINIDAS NO M?DULO ===")
for item in code.co_consts:
    if isinstance(item, types.CodeType):
        print(item.co_name, "linha:", item.co_firstlineno)

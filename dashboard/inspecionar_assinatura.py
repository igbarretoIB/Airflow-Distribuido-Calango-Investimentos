from pathlib import Path
import marshal
import types

code = marshal.loads(
    Path("dashboard/__pycache__/app.cpython-311.pyc").read_bytes()[16:]
)

for item in code.co_consts:
    if isinstance(item, types.CodeType) and item.co_name == "criar_tabela":
        print("Assinatura:")
        print("Posicionais:", item.co_varnames[:item.co_argcount])
        print("Quantidade de argumentos:", item.co_argcount)
        print("Argumentos com padr?o:", item.co_kwonlyargcount)
        print("Linha inicial:", item.co_firstlineno)

print("\nConstantes globais do m?dulo:")
print("Encontradas no bytecode:", code.co_consts[:15])

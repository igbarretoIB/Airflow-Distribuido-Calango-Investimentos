from pathlib import Path
import marshal
import dis
import types

code = marshal.loads(
    Path("dashboard/__pycache__/app.cpython-311.pyc").read_bytes()[16:]
)

for instrucao in dis.get_instructions(code):
    if instrucao.starts_line is not None and 150 <= instrucao.starts_line <= 160:
        print(
            instrucao.offset,
            instrucao.opname,
            repr(instrucao.argval),
            "linha:",
            instrucao.starts_line
        )

for item in code.co_consts:
    if isinstance(item, types.CodeType) and item.co_name == "criar_tabela":
        print("\nC?digo da fun??o:")
        print("Posicionais:", item.co_varnames[:item.co_argcount])
        print("Flags:", item.co_flags)

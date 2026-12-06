import marshal
import dis
from pathlib import Path

code = marshal.loads(
    Path("dashboard/__pycache__/app.cpython-311.pyc").read_bytes()[16:]
)

for instrucao in dis.get_instructions(code):
    print(
        f"{instrucao.offset:5} "
        f"{instrucao.opname:25} "
        f"{instrucao.argrepr}"
    )

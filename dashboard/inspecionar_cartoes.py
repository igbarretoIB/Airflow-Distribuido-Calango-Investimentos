from pathlib import Path
import marshal
import dis
import types

code = marshal.loads(
    Path("dashboard/__pycache__/app.cpython-311.pyc").read_bytes()[16:]
)

alvos = {"cartao", "cartao_servico"}

for instrucao in dis.get_instructions(code):
    if instrucao.opname == "MAKE_FUNCTION":
        offset = instrucao.offset
        anteriores = [
            i for i in dis.get_instructions(code)
            if offset - 30 <= i.offset < offset
        ]
        if any(
            i.opname == "LOAD_CONST"
            and isinstance(i.argval, types.CodeType)
            and i.argval.co_name in alvos
            for i in anteriores
        ):
            print("\nDefini??o pr?xima de:", offset)
            for i in anteriores:
                print(i.offset, i.opname, repr(i.argval))

for item in code.co_consts:
    if isinstance(item, types.CodeType) and item.co_name in alvos:
        print("\nFun??o:", item.co_name)
        print("Argumentos:", item.co_varnames[:item.co_argcount])
        print("Quantidade:", item.co_argcount)

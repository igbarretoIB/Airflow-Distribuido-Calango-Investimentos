from pathlib import Path
import marshal
import types
import depyf

pyc = Path("dashboard/__pycache__/app.cpython-311.pyc")
code = marshal.loads(pyc.read_bytes()[16:])

for item in code.co_consts:
    if isinstance(item, types.CodeType):
        try:
            source = depyf.decompile(item)
            print("OK:", item.co_name, len(source))
        except Exception as error:
            print("FAILED:", item.co_name, type(error).__name__)

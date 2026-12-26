"""Update an existing, verified C deployment and its separate desktop script."""
import contextlib
import msvcrt
import subprocess
from install import Path, node, home, before, after, sha, module, here, json, swap, change, sys

if node!='C':
    raise RuntimeError('C only')
previous=json.loads((home/'manifest.json').read_text('utf8'))[node]
targets=json.loads((here/'manifest.json').read_text('utf8'))[node]
desktop=Path(sys.argv[1]).resolve(strict=True)
if desktop.name!='backfill_order_tables.py':
    raise RuntimeError('wrong entry')
if not (desktop.parents[1]/'collector-center.exe').is_file():
    raise RuntimeError('wrong project')
test=home/'c-review'
test.mkdir(exist_ok=True)
inserts=[]
for name in ('backfill_order_tables.py','executor.py'):
    path,old,new=targets[name]
    source=(before/name).read_bytes()
    candidate=change(name,source)
    if sha(source)!=old or sha(candidate)!=new:
        raise ValueError('mismatch')
    (test/name).write_bytes(candidate)
    inserts.append((Path(path),previous[name][2],candidate))
    if name==desktop.name:
        inserts.append((desktop,old,candidate))
(test/'_rpa_clock_v1.py').write_bytes(module.read_bytes())
for _ in range(2):
    subprocess.run([sys.executable,'-B',str(test/desktop.name),'--help'],check=True,capture_output=True,timeout=20)
check="""import sys, types, runpy
from pathlib import Path
folder=Path(sys.argv[1])
package=types.ModuleType('collector_center')
package.__path__=[str(folder)]
sys.modules[package.__name__]=package
from collector_center import _rpa_clock_v1 as lib
assert lib.LIMIT==5400
"""
subprocess.run([sys.executable,'-B','-c',check,str(test)],check=True,timeout=20)
with contextlib.ExitStack() as stack:
    for root in {desktop.parents[1],inserts[0][0].parents[1]}:
        lock=root/'data/backfill_order_tables.runlock'
        if not lock.parent.exists():
            continue
        f=stack.enter_context(lock.open('a+b'))
        if not f.tell():
            f.write(b'0')
            f.flush()
        f.seek(0)
        msvcrt.locking(f.fileno(),msvcrt.LK_NBLCK,1)
    undo=[]
    try:
        for path,expected,content in inserts:
            lib=path.with_name('_rpa_clock_v1.py')
            if not lib.exists():
                swap(lib,module.read_bytes())
            if lib.read_bytes()!=module.read_bytes():
                raise ValueError('library drift')
            raw=path.read_bytes()
            if raw==content:continue
            if sha(raw)!=expected:
                raise ValueError('source drift')
            if path==desktop and not (before/'desktop_orders.py').exists():
                (before/'desktop_orders.py').write_bytes(raw)
            swap(path,content)
            undo.append((path,raw,content))
            if path.read_bytes()!=content:raise ValueError('file verification failed')
        subprocess.run([sys.executable,'-B',str(desktop),'--help'],check=True,capture_output=True,timeout=20)
    except Exception:
        for p,raw,content in reversed(undo):
            if p.read_bytes()==content:swap(p,raw)
        raise
    for path,_,content in inserts:
        (after/path.name).write_bytes(content)
    swap(home/'manifest.json',(here/'manifest.json').read_bytes())
    print('C-verified',len(inserts),'live orders CLI ok')

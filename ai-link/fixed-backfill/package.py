"""Package only reviewed source. Exclude local credentials, state, logs and business data."""
from pathlib import Path
from zipfile import ZipFile,ZIP_DEFLATED
import hashlib,json
ROOT=Path(__file__).resolve().parent
def catalog(key):
    peer='rpa_'+key.upper()
    files={n:ROOT.parents[1]/'dashboard'/n for n in ('cd_direct.py','cd_wire.py')}
    files.update({'upgrade.py':ROOT/'upgrade.py', 'cd_adapter.py':ROOT/key/'cd_adapter.py',
                  key+'_catalog.py':ROOT/key/(key+'_catalog.py')})
    if key=='c':
        files['cd_guard.py']=ROOT/key/'cd_guard.py'
    else:
        files['shopee_ad_backfill.py']=ROOT/key/'shopee_ad_backfill.py'
    folder=ROOT.parents[1]/'outputs'/'cd-v2-1221'
    folder.mkdir(parents=True,exist_ok=True)
    out=folder/(peer+'.zip')
    data={name:path.read_bytes() for name,path in files.items()}
    manifest={'peer':peer,'files':{n:hashlib.sha256(v).hexdigest() for n,v in data.items()}}
    with ZipFile(out,'w',compression=ZIP_DEFLATED,compresslevel=9) as archive:
        for name,body in data.items():
            compile(body,name,'exec')
            archive.writestr(name,body)
        archive.writestr('manifest.json',json.dumps(manifest))
    with ZipFile(out,'r') as archive:
        if archive.testzip() or any(archive.read(n)!=v for n,v in data.items()):
            raise ValueError('package validation failed')
    print(out,hashlib.sha256(out.read_bytes()).hexdigest(),out.stat().st_size)
    return out

if __name__=='__main__':
    import argparse
    cli=argparse.ArgumentParser()
    cli.add_argument('--peer',choices=['c','d','cd'],default='cd')
    for key in cli.parse_args().peer:
        catalog(key)

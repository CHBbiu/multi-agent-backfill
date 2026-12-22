"""Install only the pinned J UU helper using the signed-in local UU terminal.
Run with system Python, from this project. Existing collectors and jobs are left alone.
"""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'.venv/Lib/site-packages'))
def install():
    from pathlib import Path
    import base64,gzip,hashlib
    from j_uu_task import target,transport,SCRIPT,HOST,terminal_json,EXE
    device=target()
    data=SCRIPT.read_bytes()
    digest=hashlib.sha256(data).hexdigest()
    blob=base64.b64encode(gzip.compress(data)).decode()
    def transfer(script):
        payload='''$ErrorActionPreference='Stop'; if($env:COMPUTERNAME -cne 'DESKTOP-TSPRTDC'){throw 'wrong machine'}; $dst="$HOME\\.agent-peer-bridge\\rpa_J_code\\uu-'''+digest+'''.py"; $part=$dst+'.part'; '''+script
        return terminal_json(EXE,device,payload,timeout=60,session_prefix='j-uu-install-')
    print(digest,len(blob),flush=True)
    for i in range(0,len(blob),2200):
        piece=blob[i:i+2200]
        op='WriteAllText' if i==0 else 'AppendAllText'
        res=transfer(f"[IO.File]::{op}($part,'{piece}',[Text.Encoding]::ASCII); (@{{size=(Get-Item -LiteralPath $part).Length}} | ConvertTo-Json -Compress)")
        print(res,flush=True)
        if res['size']!=i+len(piece): raise RuntimeError("incomplete UU upload")
    print(transfer(r"""$s=[IO.MemoryStream]::new([Convert]::FromBase64String([IO.File]::ReadAllText($part))); $zip=[IO.Compression.GZipStream]::new($s,[IO.Compression.CompressionMode]::Decompress); $buf=[IO.MemoryStream]::new(); $zip.CopyTo($buf);$zip.Dispose(); $d=$buf.ToArray();$hash=([BitConverter]::ToString([Security.Cryptography.SHA256]::Create().ComputeHash($d))).Replace('-','').ToLower(); if($hash -ne '"""+digest+r"""'){throw 'bad digest'}; if(!(Test-Path -LiteralPath $dst)){ [IO.File]::WriteAllBytes($dst,$d) }; if((Get-FileHash -LiteralPath $dst).Hash -ne $hash){throw 'file mismatch'}; Remove-Item -LiteralPath $part; @{verified=$hash}|ConvertTo-Json -Compress"""),flush=True)
    

if __name__=='__main__':
    install()

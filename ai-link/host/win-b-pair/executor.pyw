from pathlib import Path
import os, sys, json, runpy
pair = Path(__file__).resolve().parent
log = open(pair / "executor.log", "a", encoding="utf-8", buffering=1)
sys.stdout = log
sys.stderr = log
sys.stdin = open(os.devnull, "r", encoding="utf-8")
os.environ["NO_PROXY"] = "localhost,127.0.0.1,.chatgpt.com,.openai.com"
os.environ['HTTPS_PROXY'] = 'http://127.0.0.1:18834'
os.environ['HTTP_PROXY'] = os.environ['HTTPS_PROXY']
config = json.loads((pair / "executor.json").read_text(encoding="utf-8"))
os.chdir(config["workspaces"]["home"])
sys.argv = ["apb.executor", "--config", str(pair / "executor.json")]
runpy.run_module("apb.executor", run_name="__main__")

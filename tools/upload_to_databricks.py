"""Envoie les fichiers de ./landing (et les CSV de référence) vers le Volume Unity Catalog raw_landing.

Pourquoi ce script ? Databricks Free Edition ne peut pas lire le Kafka local : la couche rapide (locale) dépose des
fichiers Parquet, ce script les transfère vers /Volumes/<catalogue>/bronze/raw_landing, puis Auto Loader les ingère.
Idempotent : un fichier déjà envoyé (même taille) n'est pas renvoyé.

Usage (PowerShell, depuis la racine du projet) :
    python tools/upload_to_databricks.py
"""
import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_env(path):
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


def skip(p: Path):
    return any(part.startswith((".", "_")) for part in p.parts) or p.suffix == ".crc"


def main():
    load_env(ROOT / "tools" / "databricks.env")
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalog", default=os.getenv("DATABRICKS_CATALOG"))
    ap.add_argument("--landing", default=str(ROOT / "landing"))
    ap.add_argument("--ref", default=str(ROOT / "data" / "ref"))
    a = ap.parse_args()
    if not a.catalog or "XX" in a.catalog:
        sys.exit("Renseignez DATABRICKS_CATALOG dans tools/databricks.env (ex : tp_decisionnel_dbx_groupe_03)")
    if not os.getenv("DATABRICKS_HOST") or not os.getenv("DATABRICKS_TOKEN"):
        sys.exit("Renseignez DATABRICKS_HOST et DATABRICKS_TOKEN dans tools/databricks.env")

    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    base = f"/Volumes/{a.catalog}/bronze/raw_landing"
    landing, ref = Path(a.landing), Path(a.ref)
    state_file = landing / ".uploaded.json"
    done = json.loads(state_file.read_text()) if state_file.exists() else {}

    todo = []
    for p in sorted(landing.rglob("*")):
        if p.is_file() and not skip(p.relative_to(landing)):
            todo.append((p, p.relative_to(landing).as_posix()))
    for p in sorted(ref.glob("*.csv")):
        todo.append((p, f"ref/{p.name}"))

    sent = 0
    for path, rel in todo:
        size = path.stat().st_size
        if done.get(rel) == size:
            continue
        with open(path, "rb") as f:
            w.files.upload(f"{base}/{rel}", f, overwrite=True)
        done[rel] = size
        sent += 1
        print("envoyé :", rel)
        if sent % 20 == 0:
            state_file.write_text(json.dumps(done))
    state_file.write_text(json.dumps(done))
    print(f"Terminé : {sent} fichier(s) envoyé(s), {len(todo) - sent} déjà à jour -> {base}")


if __name__ == "__main__":
    main()

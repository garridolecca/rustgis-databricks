"""Build databricks-sql-<version>.rgplugin (a zip of what RustGIS needs) and print its sha256."""
import hashlib
import json
import os
import sys
import zipfile

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
FILES = ["plugin.json", "main.py", "tiles.py", "lakebase.py", "requirements.txt", "README.md", "CHANGELOG.md", "LICENSE"]


def main():
    version = json.load(open(os.path.join(ROOT, "plugin.json"), encoding="utf-8"))["version"]
    out = os.path.join(ROOT, sys.argv[1] if len(sys.argv) > 1 else f"databricks-sql-{version}.rgplugin")
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for f in FILES:
            z.write(os.path.join(ROOT, f), f)
        for name in json.load(open(os.path.join(ROOT, "plugin.json"), encoding="utf-8")).get("skills", []):
            z.write(os.path.join(ROOT, "skills", name, "SKILL.md"), f"skills/{name}/SKILL.md")
    digest = hashlib.sha256(open(out, "rb").read()).hexdigest()
    print(json.dumps({"path": out, "version": version, "sha256": digest}))


if __name__ == "__main__":
    main()

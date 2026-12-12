#!/usr/bin/env python3
"""fnm-lite FPK 打包脚本。用法：python3 tools/build_fpk.py [版本]

包结构：
  FPK 顶层   app.tgz  cmd/  config/  ICON.PNG  ICON_256.PNG  manifest  wizard/
  app.tgz    mitm/  ui/

manifest.checksum = app.tgz 的 md5（应用中心校验包体）。
不打包 __pycache__ / *.pyc。
"""
import hashlib
import os
import re
import sys
import tarfile
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.dirname(HERE)
APP = os.path.join(SRC, "src", "fnm-lite")
APPDIR = os.path.join(APP, "app")
FPK_ITEMS = ["app.tgz", "cmd", "config", "ICON.PNG", "ICON_256.PNG", "manifest", "wizard"]


def excluded(name):
    b = os.path.basename(name)
    return b == "__pycache__" or b.endswith(".pyc")


def add_tree(tf, path, arc):
    if excluded(path):
        return
    ti = tf.gettarinfo(path, arcname=arc)
    if ti.isdir():
        ti.name = ti.name.rstrip("/")
        tf.addfile(ti)
        for c in sorted(os.listdir(path)):
            add_tree(tf, os.path.join(path, c), arc + "/" + c)
    else:
        with open(path, "rb") as f:
            tf.addfile(ti, f)


def main():
    ver = sys.argv[1] if len(sys.argv) > 1 else "1.0.0"
    out = os.path.join(SRC, "dist")
    os.makedirs(out, exist_ok=True)
    fpk = os.path.join(out, "fnm-lite-%s.fpk" % ver)
    app_tgz = os.path.join(tempfile.mkdtemp(prefix="fnmlite-"), "app.tgz")
    man_tmp = os.path.join(tempfile.mkdtemp(prefix="fnmlite-"), "manifest")

    # app.tgz: mitm/（内含 mitm.py + 脚本 + ui/）
    with tarfile.open(app_tgz, "w:gz", format=tarfile.GNU_FORMAT) as tf:
        add_tree(tf, os.path.join(APPDIR, "mitm"), "mitm")
    ck = hashlib.md5(open(app_tgz, "rb").read()).hexdigest()
    print("app.tgz %d B  md5=%s" % (os.path.getsize(app_tgz), ck))

    # manifest: 版本 + checksum
    man = open(os.path.join(APP, "manifest"), encoding="utf-8").read()
    man = re.sub(r"(?m)^version\s*=.*$", "version               = %s" % ver, man)
    man = re.sub(r"(?m)^checksum\s*=.*\n?", "", man)
    if not man.endswith("\n"):
        man += "\n"
    man += "checksum              = %s\n" % ck
    open(man_tmp, "w", encoding="utf-8").write(man)

    # fpk
    if os.path.exists(fpk):
        os.unlink(fpk)
    with tarfile.open(fpk, "w:gz", format=tarfile.GNU_FORMAT) as tf:
        for item in FPK_ITEMS:
            p = app_tgz if item == "app.tgz" else (
                man_tmp if item == "manifest" else os.path.join(APP, item))
            add_tree(tf, p, item)
    sha = hashlib.sha256(open(fpk, "rb").read()).hexdigest()
    open(fpk + ".sha256", "w").write("%s  fnm-lite-%s.fpk\n" % (sha, ver))
    print("OUT %s  %d B" % (fpk, os.path.getsize(fpk)))
    print("SHA256 %s" % sha)


if __name__ == "__main__":
    main()

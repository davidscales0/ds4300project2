import subprocess

STEPS = ["sqlfile.py", "mongofile.py", "medallion.py",
         "spark.py", "gold.py", "athena.py"]

for step in STEPS:
    subprocess.run(["python", f"scripts/{step}"], check=True)

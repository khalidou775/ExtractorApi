from pathlib import Path
from datetime import datetime, timezone

def writeFile():
    fichier = Path("..") / f"data/sortie-{datetime.now(timezone.utc).strftime("%Y-%m-%d")}.txt"
    fichier.parent.mkdir(parents=True, exist_ok=True)  # crée "data" si absent

    with fichier.open("a", encoding="utf-8") as fout:
        fout.write(f"Nouvelle ligne {datetime.now(timezone.utc).strftime("%H:%M:%S")} \n")


if __name__ == '__main__':
    writeFile()
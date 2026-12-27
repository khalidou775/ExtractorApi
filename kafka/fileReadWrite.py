
from pathlib import Path
from datetime import datetime, timezone
import sys

fichier_ajoute = ""
if len(sys.argv) >= 2:
    param1 = sys.argv[1]

def writeFile(text : str="")->None:
    fichier = Path("sortie") / f"sortie-{datetime.now(timezone.utc).strftime("%Y-%m-%d")}.txt"
    fichier.parent.mkdir(parents=True, exist_ok=True)  # crée "sortie" si absent
    if text == "": text = f"{datetime.now(timezone.utc).strftime("%H:%M:%S")}"
    with fichier.open("a", encoding="utf-8") as fout:
        fout.write(f"Nouvelle ligne {text} \n")
        print(f"Nouvelle ligne {text}")


if __name__ == '__main__':
    print(f"param 1 == {fichier_ajoute}")
    writeFile(fichier_ajoute)
"""Etape 98 : choisir les stations avec une regle, en comptant ce que chaque filtre enleve.
Regle : France metropolitaine (+ Corse) + reseau Meteo-France (mf) + mesure la temperature + active entre 1991 et 2022.
Un seul appel a /ref/stations (le referentiel n'est pas plafonne). Rien n'est telecharge d'autre.
"""
import csv, json, sys, urllib.request
from collections import Counter
from pathlib import Path
import yaml

BASE = "https://climato.chom.engineering"
DEBUT, FIN = "1991-01-01", "2022-12-31"
ICI = Path(__file__).resolve().parent
SORTIE = ICI.parent / "data" / "_meta" / "stations_retenues.csv"

def lire(url):
    with urllib.request.urlopen(url, timeout=15) as r:
        return [f["properties"] for f in json.load(r)["features"]]

# Par defaut, l'API ne rend que les stations actives depuis 365 jours :
# on compare avec actif_depuis=1991-01-01 pour retrouver les stations fermees entre-temps.
defaut = lire(f"{BASE}/ref/stations")
toutes = lire(f"{BASE}/ref/stations?actif_depuis={DEBUT}")
print(f"0a. Referentiel par defaut (actives sur 365 j)  : {len(defaut):>6}")
print(f"0b. Referentiel actif depuis {DEBUT}          : {len(toutes):>6}")

fr = [s for s in toutes if s.get("pays") == "FR"]
if not fr:
    sys.exit(f"Aucune station pays=FR. Valeurs trouvees : {Counter(s.get('pays') for s in toutes).most_common(5)}")
print(f"1.  France (pays = FR)                          : {len(fr):>6}")
print(f"    reseaux en France : {dict(Counter(s.get('reseau') for s in fr).most_common())}")

mf = [s for s in fr if s.get("reseau") == "mf"]
print(f"2.  + reseau Meteo-France (mf)                  : {len(mf):>6}")

temp = [s for s in mf if "air_temperature" in (s.get("parametres_mesures") or [])]
print(f"3.  + mesure la temperature (air_temperature)   : {len(temp):>6}")

def dans_periode(s):
    fin_ok = (s.get("derniere_activite") or "")[:10] >= DEBUT   # encore active apres le 01/01/1991
    debut_ok = (s.get("dh_ouverture") or "0000")[:10] <= FIN    # ouverte avant le 31/12/2022
    return fin_ok and debut_ok
retenues = [s for s in temp if dans_periode(s)]
print(f"4.  + active entre {DEBUT} et {FIN}       : {len(retenues):>6}")
print(f"    dont ouvertes aujourd'hui : {sum(1 for s in retenues if s.get('ouverte'))}, fermees : {sum(1 for s in retenues if not s.get('ouverte'))}")

# D33 bis : metropole + Corse seulement (les seuils de la methode A sont penses pour la metropole).
# Outre-mer = departements 97x et 98x (971 a 976 : DROM ; 975, 984 a 988 : COM).
retenues = [s for s in retenues if not (s.get("departement") or "").startswith(("97", "98"))]
print(f"5.  + metropole et Corse (hors outre-mer)        : {len(retenues):>6}")
print(f"    dont ouvertes aujourd'hui : {sum(1 for s in retenues if s.get('ouverte'))}, fermees : {sum(1 for s in retenues if not s.get('ouverte'))}")

# Nos 10 stations actuelles sont-elles dans la liste ?
nos = [str(x) for x in yaml.safe_load(open(ICI / "config.yaml"))["stations"]]
index = {s.get("ic_id"): s for s in toutes}
print("\nNos 10 stations actuelles :")
for i in nos:
    s = index.get(i)
    etat = "ABSENTE du referentiel" if s is None else ("retenue" if s in retenues else f"ECARTEE (reseau={s.get('reseau')}, pays={s.get('pays')})")
    print(f"  {i} {(s or {}).get('libelle', ''):<28} {etat}")

SORTIE.parent.mkdir(parents=True, exist_ok=True)
cols = ["ic_id", "mfid", "libelle", "departement", "altitude", "ouverte", "dh_ouverture", "derniere_activite"]
with open(SORTIE, "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
    w.writeheader()
    w.writerows(sorted(retenues, key=lambda s: s.get("ic_id") or ""))
print(f"\nListe ecrite : {SORTIE} ({len(retenues)} stations)")
